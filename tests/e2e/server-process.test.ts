import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { createServer } from "node:net";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { createTestPostgres, createTestRabbitMq, isDockerAvailable } from "../../packages/testing/src/index.js";
import { createWorker, RabbitMqWorkerTransport } from "../../packages/worker/src/index.js";

const TEST_TIMEOUT_MS = 240_000;
const POLL_INTERVAL_MS = 100;
const POLL_TIMEOUT_MS = 60_000;
const HANDLER_DURATION_MS = 300;
const SUBMITTED_JOBS = 3;
const DISPATCH_REDELIVERY_SECONDS = 2;
const UNBOUND_QUEUE = "late";
const ADMIN_TOKEN = "e2e-admin-token-0123456789abcdef0123";
const SERVER_ENTRY = fileURLToPath(new URL("../../apps/control-plane/dist/server.js", import.meta.url));
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type ApiResponse<Body> = Readonly<{ status: number; body: Body }>;

const waitFor = async <T>(action: () => Promise<T | undefined>, description: string): Promise<T> => {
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

describeDocker("control plane process (requires Docker and a built server)", () => {
  it("authenticates, redelivers a dropped request, enforces queue concurrency, cancels queued work and stops on SIGTERM", async () => {
    if (!existsSync(SERVER_ENTRY)) {
      throw new Error("apps/control-plane/dist/server.js is missing. Run pnpm build before this test.");
    }

    const [postgres, rabbitMq] = await Promise.all([createTestPostgres(), createTestRabbitMq()]);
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
        DISPATCH_REDELIVERY_SECONDS: String(DISPATCH_REDELIVERY_SECONDS),
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    server.stdout.on("data", (chunk: Buffer) => serverOutput.push(chunk.toString()));
    server.stderr.on("data", (chunk: Buffer) => serverOutput.push(chunk.toString()));
    const exited = new Promise<number | null>((resolve) => {
      server.once("exit", (code) => resolve(code));
    });
    const request = async <Body>(
      method: string,
      path: string,
      token?: string,
      payload?: unknown,
    ): Promise<ApiResponse<Body>> => {
      const response = await fetch(`${baseUrl}${path}`, {
        method,
        headers: {
          ...(token === undefined ? {} : { authorization: `Bearer ${token}` }),
          ...(payload === undefined ? {} : { "content-type": "application/json" }),
        },
        body: payload === undefined ? undefined : JSON.stringify(payload),
      });
      const text = await response.text();
      const isJson = response.headers.get("content-type")?.includes("application/json") ?? false;

      return { status: response.status, body: (isJson ? JSON.parse(text) : text) as Body };
    };
    let running = 0;
    let maxRunning = 0;
    let worker: ReturnType<typeof createWorker> | undefined;

    try {
      await waitFor(async () => {
        const exitCode = server.exitCode;

        if (exitCode !== null) {
          throw new Error(`Server exited with ${exitCode}: ${serverOutput.join("")}`);
        }

        const ready = await request<unknown>("GET", "/health/ready").catch(() => undefined);

        return ready?.status === 200 ? ready : undefined;
      }, "server readiness");

      const anonymous = await request<unknown>("GET", "/api/v1/projects");
      const project = await request<{ id: string; apiKey: string }>("POST", "/api/v1/projects", ADMIN_TOKEN, {
        slug: "server-process",
      });
      const apiKey = project.body.apiKey;
      const projectPath = `/api/v1/projects/${project.body.id}`;
      const queue = await request<{ id: string }>("POST", `${projectPath}/queues`, apiKey, {
        name: "default",
        concurrency: 1,
        maxAttempts: 1,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      });
      const unboundQueue = await request<{ id: string }>("POST", `${projectPath}/queues`, apiKey, {
        name: UNBOUND_QUEUE,
        concurrency: 1,
        maxAttempts: 1,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      });
      expect(anonymous.status).toBe(401);
      expect(project.status).toBe(201);
      expect(queue.status).toBe(201);
      expect(unboundQueue.status).toBe(201);

      const dropped = await request<{ id: string; status: string }>("POST", `${projectPath}/jobs`, apiKey, {
        type: "demo.slow",
        queue: UNBOUND_QUEUE,
        payload: { index: -1 },
      });
      expect(dropped.body.status).toBe("queued");
      await waitFor(async () => {
        const metrics = await request<string>("GET", "/metrics");

        return metrics.body.includes("runner_outbox_pending_events 0") ? metrics : undefined;
      }, "the first request to be published before any worker bound its queue");

      worker = createWorker({
        projectId: project.body.id,
        name: "server-process-worker",
        queues: ["default", UNBOUND_QUEUE],
        transport: new RabbitMqWorkerTransport({ url: rabbitMq.connectionString }),
        heartbeatIntervalMs: 500,
        gracePeriodMs: 5_000,
      });
      worker.handle("demo.slow", async (payload) => {
        running += 1;
        maxRunning = Math.max(maxRunning, running);
        await new Promise<void>((resolve) => setTimeout(resolve, HANDLER_DURATION_MS));
        running -= 1;

        return payload;
      });
      await worker.start();
      await waitFor(async () => {
        const job = await request<{ status: string }>("GET", `${projectPath}/jobs/${dropped.body.id}`, apiKey);

        return job.body.status === "succeeded" ? job : undefined;
      }, "the dropped request to be delivered again and succeed");

      const submissions = await Promise.all(Array.from({ length: SUBMITTED_JOBS }, (_, index) =>
        request<{ id: string; status: string }>("POST", `${projectPath}/jobs`, apiKey, {
          type: "demo.slow",
          queue: "default",
          payload: { index },
        })));
      expect(submissions.map(({ status }) => status)).toEqual([201, 201, 201]);
      expect(submissions.filter(({ body }) => body.status === "queued")).toHaveLength(1);
      expect(submissions.filter(({ body }) => body.status === "pending")).toHaveLength(SUBMITTED_JOBS - 1);

      await waitFor(async () => {
        const jobs = await request<{ items: readonly { status: string }[] }>(
          "GET",
          `${projectPath}/jobs?status=succeeded`,
          apiKey,
        );

        return jobs.body.items.length === SUBMITTED_JOBS + 1 ? jobs : undefined;
      }, "all jobs to succeed");
      expect(maxRunning).toBe(1);

      const workers = await request<{ items: readonly { name: string; status: string }[] }>(
        "GET",
        `${projectPath}/workers?status=online`,
        apiKey,
      );
      const otherProject = await request<{ id: string }>("POST", "/api/v1/projects", ADMIN_TOKEN, { slug: "other" });
      const crossProject = await request<unknown>("GET", `/api/v1/projects/${otherProject.body.id}/jobs`, apiKey);
      const metrics = await request<string>("GET", "/metrics");

      expect(workers.body.items).toEqual([
        expect.objectContaining({ name: "server-process-worker", status: "online" }),
      ]);
      expect(crossProject.status).toBe(403);
      expect(metrics.status).toBe(200);
      expect(metrics.body).toContain("runner_workers_online 1");
      expect(metrics.body).toContain("runner_outbox_pending_events 0");
      expect(metrics.body).toContain('route="/api/v1/projects/:projectId/jobs",status_code="201"');

      await worker.shutdown();
      worker = undefined;

      const stuck = await request<{ id: string; status: string }>("POST", `${projectPath}/jobs`, apiKey, {
        type: "demo.held",
        queue: "default",
        payload: null,
      });
      const waiting = await request<{ id: string; status: string }>("POST", `${projectPath}/jobs`, apiKey, {
        type: "demo.slow",
        queue: "default",
        payload: { index: SUBMITTED_JOBS },
      });
      const cancellation = await request<{ id: string; status: string }>(
        "POST",
        `${projectPath}/jobs/${stuck.body.id}/cancel`,
        apiKey,
      );
      expect(stuck.body.status).toBe("queued");
      expect(waiting.body.status).toBe("pending");
      expect(cancellation.status).toBe(200);
      expect(cancellation.body).toEqual({ id: stuck.body.id, status: "cancelled" });

      await waitFor(async () => {
        const job = await request<{ status: string }>("GET", `${projectPath}/jobs/${waiting.body.id}`, apiKey);

        return job.body.status === "queued" ? job : undefined;
      }, "the freed slot to admit the waiting job");

      let heldHandlerCalls = 0;
      worker = createWorker({
        projectId: project.body.id,
        name: "server-process-worker",
        queues: ["default"],
        transport: new RabbitMqWorkerTransport({ url: rabbitMq.connectionString }),
        heartbeatIntervalMs: 500,
        gracePeriodMs: 5_000,
      });
      worker.handle("demo.slow", async (payload) => payload);
      worker.handle("demo.held", async () => {
        heldHandlerCalls += 1;

        return null;
      });
      await worker.start();

      await waitFor(async () => {
        const job = await request<{ status: string }>("GET", `${projectPath}/jobs/${waiting.body.id}`, apiKey);

        return job.body.status === "succeeded" ? job : undefined;
      }, "the waiting job to succeed");
      await worker.shutdown();
      worker = undefined;
      const cancelledJob = await request<{ status: string }>("GET", `${projectPath}/jobs/${stuck.body.id}`, apiKey);
      const cancelledExecutions = await request<readonly { status: string; workerId: string | null }[]>(
        "GET",
        `${projectPath}/jobs/${stuck.body.id}/executions`,
        apiKey,
      );
      expect(heldHandlerCalls).toBe(0);
      expect(cancelledJob.body.status).toBe("cancelled");
      expect(cancelledExecutions.body).toEqual([expect.objectContaining({ status: "cancelled", workerId: null })]);

      server.kill("SIGTERM");
      const exitCode = await exited;

      if (process.platform !== "win32") {
        expect(exitCode).toBe(0);
      }
    } finally {
      await worker?.shutdown();
      if (server.exitCode === null) {
        server.kill("SIGKILL");
        await exited;
      }
      await rabbitMq.stop();
      await postgres.stop();
    }
  }, TEST_TIMEOUT_MS);
});
