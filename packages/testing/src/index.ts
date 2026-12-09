import { execFileSync } from "node:child_process";
import { createServer } from "node:net";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { createTestRabbitMq, type TestRabbitMq } from "./rabbitmq.js";

export * from "./rabbitmq.js";

export type TestPostgres = Readonly<{
  connectionString: string;
  interruptConnections: () => Promise<void>;
  restoreConnections: () => Promise<void>;
  restart: () => Promise<void>;
  stop: () => Promise<void>;
}>;

const MAINTENANCE_DATABASE = "postgres";
const POSTGRES_PORT = 5432;
const READINESS_POLL_INTERVAL_MS = 200;
const READINESS_TIMEOUT_MS = 60_000;
const PORT_BIND_ATTEMPTS = 3;
const PORT_CONFLICT_PATTERN = /address already in use|port is already allocated/i;

const findFreePort = (): Promise<number> => new Promise((resolve, reject) => {
  const probe = createServer();
  probe.once("error", reject);
  probe.listen(0, "127.0.0.1", () => {
    const address = probe.address();
    probe.close(() => {
      if (address === null || typeof address === "string") {
        reject(new Error("Could not allocate a free port"));
        return;
      }

      resolve(address.port);
    });
  });
});

const waitUntilAcceptingConnections = async (container: StartedPostgreSqlContainer): Promise<void> => {
  const deadline = Date.now() + READINESS_TIMEOUT_MS;

  while (Date.now() < deadline) {
    const probe = await container.exec([
      "psql",
      "-h",
      "127.0.0.1",
      "-U",
      container.getUsername(),
      "-d",
      container.getDatabase(),
      "-c",
      "SELECT 1",
    ]);

    if (probe.exitCode === 0) {
      return;
    }

    await new Promise<void>((resolve) => setTimeout(resolve, READINESS_POLL_INTERVAL_MS));
  }

  throw new Error("PostgreSQL did not accept connections after the restart");
};

const runAsAdministrator = async (container: StartedPostgreSqlContainer, statement: string): Promise<void> => {
  const result = await container.exec([
    "psql",
    "-v",
    "ON_ERROR_STOP=1",
    "-U",
    container.getUsername(),
    "-d",
    MAINTENANCE_DATABASE,
    "-c",
    statement,
  ]);

  if (result.exitCode !== 0) {
    throw new Error(result.output);
  }
};

const isPortConflict = (error: unknown): boolean =>
  error instanceof Error && PORT_CONFLICT_PATTERN.test(error.message);

const startPostgresContainer = async (attempt = 1): Promise<StartedPostgreSqlContainer> => {
  const hostPort = await findFreePort();

  try {
    return await new PostgreSqlContainer("postgres:17-alpine")
      .withExposedPorts({ container: POSTGRES_PORT, host: hostPort })
      .start();
  } catch (error: unknown) {
    if (attempt >= PORT_BIND_ATTEMPTS || !isPortConflict(error)) {
      throw error;
    }

    return startPostgresContainer(attempt + 1);
  }
};

export const createTestPostgres = async (): Promise<TestPostgres> => {
  const container = await startPostgresContainer();
  const databaseName = container.getDatabase();

  return {
    connectionString: container.getConnectionUri(),
    interruptConnections: async () => {
      await runAsAdministrator(container, `ALTER DATABASE "${databaseName}" ALLOW_CONNECTIONS false`);
      await runAsAdministrator(
        container,
        `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '${databaseName}'`,
      );
    },
    restoreConnections: async () => {
      await runAsAdministrator(container, `ALTER DATABASE "${databaseName}" ALLOW_CONNECTIONS true`);
    },
    restart: async () => {
      await container.restart();
      await waitUntilAcceptingConnections(container);
    },
    stop: async () => {
      await container.stop();
    },
  };
};

export type TestBackends = Readonly<{
  postgres: TestPostgres;
  rabbitMq: TestRabbitMq;
}>;

export const createTestBackends = async (): Promise<TestBackends> => {
  const [postgres, rabbitMq] = await Promise.allSettled([createTestPostgres(), createTestRabbitMq()]);

  if (postgres.status === "fulfilled" && rabbitMq.status === "fulfilled") {
    return { postgres: postgres.value, rabbitMq: rabbitMq.value };
  }

  await Promise.allSettled([
    postgres.status === "fulfilled" ? postgres.value.stop() : undefined,
    rabbitMq.status === "fulfilled" ? rabbitMq.value.stop() : undefined,
  ]);
  const failures = [postgres, rabbitMq]
    .filter((result): result is PromiseRejectedResult => result.status === "rejected")
    .map(({ reason }) => reason);

  throw new AggregateError(failures, "Test backends did not start");
};

export const isDockerAvailable = (): boolean => {
  try {
    execFileSync("docker", ["info"], { stdio: "ignore", windowsHide: true });
    return true;
  } catch {
    return false;
  }
};
