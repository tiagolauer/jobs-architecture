import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { createServer } from "node:net";
import { fileURLToPath } from "node:url";
import {
  createTestBackends,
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

export type ControlPlaneProcess = Readonly<{
  postgres: TestPostgres;
  rabbitMq: TestRabbitMq;
  request: ApiRequest;
  terminate: () => Promise<number | null>;
  stop: () => Promise<void>;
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

export const startControlPlaneProcess = async (
  environment: Readonly<Record<string, string>>,
): Promise<ControlPlaneProcess> => {
  if (!existsSync(SERVER_ENTRY)) {
    throw new Error("apps/control-plane/dist/server.js is missing. Run pnpm build before this test.");
  }

  const { postgres, rabbitMq } = await createTestBackends();
  const port = await findFreePort();
  const baseUrl = `http://127.0.0.1:${port}`;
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
  const request: ApiRequest = async <Body>(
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
  const stop = async (): Promise<void> => {
    if (server.exitCode === null) {
      server.kill("SIGKILL");
      await exited;
    }
    await rabbitMq.stop();
    await postgres.stop();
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
    await stop();
    throw error;
  }

  return {
    postgres,
    rabbitMq,
    request,
    terminate: async () => {
      server.kill("SIGTERM");

      return exited;
    },
    stop,
  };
};
