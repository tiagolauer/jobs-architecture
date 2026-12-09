import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { createServer } from "node:net";
import { fileURLToPath } from "node:url";
import {
  createTestBackends,
  type TestBackends,
  type TestPostgres,
  type TestRabbitMq,
} from "../../packages/testing/src/index.js";

export const ADMIN_TOKEN = "e2e-admin-token-0123456789abcdef0123";

const POLL_INTERVAL_MS = 100;
const POLL_TIMEOUT_MS = 60_000;
const SERVER_ENTRY = fileURLToPath(new URL("../../apps/control-plane/dist/server.js", import.meta.url));

export type ApiResponse<Body> = Readonly<{ status: number; body: Body }>;

export type ApiRequest = <Body>(
  method: string,
  path: string,
  token?: string,
  payload?: unknown,
  headers?: Readonly<Record<string, string>>,
) => Promise<ApiResponse<Body>>;

type ServerEnvironment = Readonly<Record<string, string>>;

export type ControlPlaneProcess = Readonly<{
  postgres: TestPostgres;
  rabbitMq: TestRabbitMq;
  request: ApiRequest;
  terminate: () => Promise<number | null>;
  restart: (environment: ServerEnvironment) => Promise<void>;
  stop: () => Promise<void>;
}>;

type ServerProcess = Readonly<{
  request: ApiRequest;
  terminate: () => Promise<number | null>;
  kill: () => Promise<void>;
}>;

export const waitFor = async <T>(action: () => Promise<T | undefined>, description: string): Promise<T> => {
  const deadline = Date.now() + POLL_TIMEOUT_MS;

  while (Date.now() < deadline) {
    const result = await action();

    if (result !== undefined) {
      return result;
    }

    await new Promise<void>((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }

  throw new Error(`Timed out waiting for ${description}`);
};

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

const requestAgainst = (baseUrl: string): ApiRequest => async <Body>(
  method: string,
  path: string,
  token?: string,
  payload?: unknown,
  headers: Readonly<Record<string, string>> = {},
): Promise<ApiResponse<Body>> => {
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: {
      ...(token === undefined ? {} : { authorization: `Bearer ${token}` }),
      ...(payload === undefined ? {} : { "content-type": "application/json" }),
      ...headers,
    },
    body: payload === undefined ? undefined : JSON.stringify(payload),
  });
  const text = await response.text();
  const isJson = response.headers.get("content-type")?.includes("application/json") ?? false;

  return { status: response.status, body: (isJson ? JSON.parse(text) : text) as Body };
};

const startServer = async (
  { postgres, rabbitMq }: TestBackends,
  environment: ServerEnvironment,
): Promise<ServerProcess> => {
  const port = await findFreePort();
  const serverOutput: string[] = [];
  const server = spawn(process.execPath, [SERVER_ENTRY], {
    env: {
      ...process.env,
      DATABASE_URL: postgres.connectionString,
      RABBITMQ_URL: rabbitMq.connectionString,
      PORT: String(port),
      ADMIN_TOKEN,
      LOG_LEVEL: "warn",
      ...environment,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  server.stdout.on("data", (chunk: Buffer) => serverOutput.push(chunk.toString()));
  server.stderr.on("data", (chunk: Buffer) => serverOutput.push(chunk.toString()));
  const exited = new Promise<number | null>((resolve) => {
    server.once("exit", (code) => resolve(code));
  });
  const request = requestAgainst(`http://127.0.0.1:${port}`);
  const kill = async (): Promise<void> => {
    if (server.exitCode === null) {
      server.kill("SIGKILL");
      await exited;
    }
  };

  try {
    await waitFor(async () => {
      if (server.exitCode !== null) {
        throw new Error(`Server exited with ${server.exitCode}: ${serverOutput.join("")}`);
      }

      const ready = await request<unknown>("GET", "/health/ready").catch(() => undefined);

      return ready?.status === 200 ? ready : undefined;
    }, "server readiness");
  } catch (error) {
    await kill();
    throw error;
  }

  return {
    request,
    terminate: async () => {
      server.kill("SIGTERM");

      return exited;
    },
    kill,
  };
};

export const startControlPlaneProcess = async (environment: ServerEnvironment): Promise<ControlPlaneProcess> => {
  if (!existsSync(SERVER_ENTRY)) {
    throw new Error("apps/control-plane/dist/server.js is missing. Run pnpm build before this test.");
  }

  const backends = await createTestBackends();
  const stopBackends = async (): Promise<void> => {
    await backends.rabbitMq.stop();
    await backends.postgres.stop();
  };
  let current = await startServer(backends, environment).catch(async (error: unknown) => {
    await stopBackends();
    throw error;
  });

  return {
    postgres: backends.postgres,
    rabbitMq: backends.rabbitMq,
    request: <Body>(...args: Parameters<ApiRequest>) => current.request<Body>(...args),
    terminate: () => current.terminate(),
    restart: async (nextEnvironment) => {
      await current.terminate();
      current = await startServer(backends, nextEnvironment);
    },
    stop: async () => {
      await current.kill();
      await stopBackends();
    },
  };
};
