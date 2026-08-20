import { execFileSync } from "node:child_process";
import { PostgreSqlContainer } from "@testcontainers/postgresql";

export * from "./rabbitmq.js";

export type TestPostgres = Readonly<{
  connectionString: string;
  stop: () => Promise<void>;
}>;

export const createTestPostgres = async (): Promise<TestPostgres> => {
  const container = await new PostgreSqlContainer("postgres:17-alpine").start();

  return {
    connectionString: container.getConnectionUri(),
    stop: async () => {
      await container.stop();
    },
  };
};

export const isDockerAvailable = (): boolean => {
  try {
    execFileSync("docker", ["info"], { stdio: "ignore", windowsHide: true });
    return true;
  } catch {
    return false;
  }
};
