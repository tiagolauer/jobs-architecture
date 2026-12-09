import { randomUUID } from "node:crypto";
import type { InjectOptions, LightMyRequestResponse } from "fastify";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestBackends, isDockerAvailable, type TestBackends } from "../../packages/testing/src/index.js";
import { HandlerRegistry, RabbitMqWorkerTransport, WorkerRuntime } from "../../packages/worker/src/index.js";
import { handlers } from "../../examples/basic-worker/src/index.js";
import { createControlPlane, type ControlPlane } from "../../apps/control-plane/src/composition/control-plane.js";
import type { Database } from "../../apps/control-plane/src/shared/database/types.js";

const TEST_TIMEOUT = 120_000;
const POLL_INTERVAL_MS = 50;
const POLL_TIMEOUT_MS = 10_000;
const SERVICE_POLL_INTERVAL_MS = 50;
const ADMIN_TOKEN = "e2e-admin-token-0123456789abcdef0123";

type JobResponse = Readonly<{
  id: string;
  status: string;
}>;

type ExecutionResponse = Readonly<{
  id: string;
  jobId: string;
  workerId: string | null;
  status: string;
  result: unknown;
  finishedAt: string | null;
}>;

type WorkerRow = Readonly<{
  id: string;
  project_id: string;
  name: string;
  queues: readonly string[];
  capabilities: readonly string[];
}>;

type Inject = (request: InjectOptions) => Promise<LightMyRequestResponse>;

type DistributedFixture = Readonly<{
  inject: Inject;
  database: Database;
  rabbitMqUrl: string;
}>;

const waitFor = async <T>(action: () => Promise<T | undefined>, description: string): Promise<T> => {
  const deadline = Date.now() + POLL_TIMEOUT_MS;

  while (Date.now() < deadline) {
    const value = await action();

    if (value !== undefined) {
      return value;
    }

    await new Promise<void>((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }

  throw new Error(`Timed out waiting for ${description}`);
};

const waitForWorker = async (database: Database, workerId: string): Promise<WorkerRow> =>
  waitFor(async () => {
    const { rows } = await database.query<WorkerRow>(
      "SELECT id, project_id, name, queues, capabilities FROM workers_workers WHERE id = $1",
      [workerId],
    );

    return rows[0];
  }, "worker registration");

const waitForExecution = async (
  inject: Inject,
  projectId: string,
  jobId: string,
  jobStatus: "succeeded" | "dead" | "cancelled",
  executionStatus: "succeeded" | "failed" | "cancelled" = jobStatus === "succeeded"
    ? "succeeded"
    : jobStatus === "dead" ? "failed" : "cancelled",
): Promise<Readonly<{ job: JobResponse; execution: ExecutionResponse }>> =>
  waitFor(async () => {
    const jobResponse = await inject({ method: "GET", url: `/api/v1/projects/${projectId}/jobs/${jobId}` });
    const executionsResponse = await inject({
      method: "GET",
      url: `/api/v1/projects/${projectId}/jobs/${jobId}/executions`,
    });
    const job = jobResponse.json<JobResponse>();
    const executions = executionsResponse.json<readonly ExecutionResponse[]>();
    const execution = executions[0];

    return job.status === jobStatus && execution?.status === executionStatus ? { job, execution } : undefined;
  }, `${executionStatus} execution`);

const createProjectQueueAndWorker = async (
  fixture: DistributedFixture,
  slug: string,
  configureRegistry?: (registry: HandlerRegistry) => void,
): Promise<Readonly<{ projectId: string; workerId: string; worker: WorkerRuntime }>> => {
  const projectResponse = await fixture.inject({ method: "POST", url: "/api/v1/projects", payload: { slug } });
  expect(projectResponse.statusCode).toBe(201);
  const project = projectResponse.json<{ id: string }>();

  const queueResponse = await fixture.inject({
    method: "POST",
    url: `/api/v1/projects/${project.id}/queues`,
    payload: {
      name: "default",
      concurrency: 10,
      maxAttempts: 1,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    },
  });
  expect(queueResponse.statusCode).toBe(201);

  const workerId = `wrk_${randomUUID()}`;
  const registry = new HandlerRegistry();
  registry.register("demo.echo", handlers.echo);
  registry.register("demo.fail", handlers.fail);
  configureRegistry?.(registry);
  const worker = new WorkerRuntime({
    workerId,
    projectId: project.id,
    name: "e2e-worker",
    queues: ["default"],
    registry,
    transport: new RabbitMqWorkerTransport({ url: fixture.rabbitMqUrl }),
  });
  await worker.start();

  const registeredWorker = await waitForWorker(fixture.database, workerId);
  expect(registeredWorker).toMatchObject({
    id: workerId,
    project_id: project.id,
    name: "e2e-worker",
    queues: ["default"],
    capabilities: registry.capabilities,
  });

  return { projectId: project.id, workerId, worker };
};

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("Distributed execution E2E (requires Docker: PostgreSQL + RabbitMQ)", () => {
  let fixture: DistributedFixture | undefined;
  let controlPlane: ControlPlane | undefined;
  let backends: TestBackends | undefined;

  beforeAll(async () => {
    backends = await createTestBackends();
    const { postgres, rabbitMq } = backends;
    controlPlane = await createControlPlane({
      databaseUrl: postgres.connectionString,
      rabbitMqUrl: rabbitMq.connectionString,
      adminToken: ADMIN_TOKEN,
      metricsToken: undefined,
      workerKeySecret: undefined,
      previousWorkerKeySecret: undefined,
      retentionDays: 7,
      jobRetentionDays: 0,
      dispatchRedeliverySeconds: 60,
      logLevel: "silent",
    }, { pollIntervalMs: SERVICE_POLL_INTERVAL_MS });
    const { app, database } = controlPlane;
    await app.ready();
    controlPlane.start();
    fixture = {
      inject: (request) => app.inject({
        ...request,
        headers: { authorization: `Bearer ${ADMIN_TOKEN}`, ...request.headers },
      }),
      database,
      rabbitMqUrl: rabbitMq.connectionString,
    };
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await controlPlane?.close();
    await backends?.rabbitMq.stop();
    await backends?.postgres.stop();
  }, TEST_TIMEOUT);

  it("runs demo.echo through RabbitMQ and persists a succeeded job and execution", async () => {
    if (!fixture) {
      throw new Error("Distributed fixture was not initialized");
    }

    const { projectId, workerId, worker } = await createProjectQueueAndWorker(fixture, "distributed-success");

    try {
      const submitted = await fixture.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        headers: { "idempotency-key": "distributed-success" },
        payload: { type: "demo.echo", queue: "default", payload: { message: "hello" } },
      });
      const job = submitted.json<JobResponse>();

      expect(submitted.statusCode).toBe(201);
      const completed = await waitForExecution(fixture.inject, projectId, job.id, "succeeded");

      expect(completed.job).toMatchObject({ id: job.id, status: "succeeded" });
      expect(completed.execution).toMatchObject({
        jobId: job.id,
        workerId,
        status: "succeeded",
        result: { message: "hello" },
      });
      expect(
        (await fixture.inject({
          method: "GET",
          url: `/api/v1/projects/${projectId}/jobs/${job.id}/executions`,
        })).json<readonly ExecutionResponse[]>(),
      ).toHaveLength(1);
    } finally {
      await worker.shutdown();
    }
  }, TEST_TIMEOUT);

  it("records demo.fail as a failed job and execution", async () => {
    if (!fixture) {
      throw new Error("Distributed fixture was not initialized");
    }

    const { projectId, worker } = await createProjectQueueAndWorker(fixture, "distributed-failure");

    try {
      const submitted = await fixture.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        headers: { "idempotency-key": "distributed-failure" },
        payload: { type: "demo.fail", queue: "default", payload: null },
      });
      const job = submitted.json<JobResponse>();

      expect(submitted.statusCode).toBe(201);
      const completed = await waitForExecution(fixture.inject, projectId, job.id, "dead");

      expect(completed.job).toMatchObject({ id: job.id, status: "dead" });
      expect(completed.execution).toMatchObject({ jobId: job.id, status: "failed" });
    } finally {
      await worker.shutdown();
    }
  }, TEST_TIMEOUT);

  it("never runs the handler of a request that was cancelled while it waited in the broker", async () => {
    if (!fixture) {
      throw new Error("Distributed fixture was not initialized");
    }

    let heldHandlerCalls = 0;
    const registerHeld = (registry: HandlerRegistry): void => registry.register("demo.held", async () => {
      heldHandlerCalls += 1;
      return null;
    });
    const { projectId, worker } = await createProjectQueueAndWorker(fixture, "distributed-stale-request", registerHeld);
    await worker.shutdown();
    const replacementRegistry = new HandlerRegistry();
    replacementRegistry.register("demo.echo", handlers.echo);
    registerHeld(replacementRegistry);
    const replacement = new WorkerRuntime({
      workerId: `wrk_${randomUUID()}`,
      projectId,
      name: "e2e-worker",
      queues: ["default"],
      registry: replacementRegistry,
      transport: new RabbitMqWorkerTransport({ url: fixture.rabbitMqUrl }),
    });

    try {
      const stale = (await fixture.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        payload: { type: "demo.held", queue: "default", payload: null },
      })).json<JobResponse>();
      expect(stale.status).toBe("queued");
      await waitFor(async () => {
        const { rows } = await fixture.database.query<{ pending: string }>(
          "SELECT COUNT(*) AS pending FROM events_outbox WHERE project_id = $1 AND published_at IS NULL",
          [projectId],
        );

        return rows[0]?.pending === "0" ? true : undefined;
      }, "the request to reach the broker");

      const cancellation = await fixture.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs/${stale.id}/cancel`,
      });
      expect(cancellation.json()).toEqual({ id: stale.id, status: "cancelled" });

      const next = (await fixture.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        payload: { type: "demo.echo", queue: "default", payload: { value: "after the stale request" } },
      })).json<JobResponse>();
      await replacement.start();
      await waitForExecution(fixture.inject, projectId, next.id, "succeeded");
      await replacement.shutdown();

      const staleJob = (await fixture.inject({
        method: "GET",
        url: `/api/v1/projects/${projectId}/jobs/${stale.id}`,
      })).json<JobResponse>();
      const staleExecutions = (await fixture.inject({
        method: "GET",
        url: `/api/v1/projects/${projectId}/jobs/${stale.id}/executions`,
      })).json<readonly ExecutionResponse[]>();

      expect(heldHandlerCalls).toBe(0);
      expect(staleJob.status).toBe("cancelled");
      expect(staleExecutions).toEqual([
        expect.objectContaining({ status: "cancelled", workerId: null, startedAt: null }),
      ]);
    } finally {
      await replacement.shutdown();
    }
  }, TEST_TIMEOUT);

  it("cancels a cooperative running execution end to end", async () => {
    if (!fixture) {
      throw new Error("Distributed fixture was not initialized");
    }

    let resolveHandlerStarted: (() => void) | undefined;
    const handlerStarted = new Promise<void>((resolve) => {
      resolveHandlerStarted = resolve;
    });
    const { projectId, worker } = await createProjectQueueAndWorker(
      fixture,
      "distributed-cancellation",
      (registry) => registry.register("demo.cancel", async (_, context) => {
        resolveHandlerStarted?.();
        await new Promise<void>((resolve) => {
          if (context.signal.aborted) {
            resolve();
            return;
          }
          context.signal.addEventListener("abort", () => resolve(), { once: true });
        });
        context.throwIfCancelled();
        return null;
      }),
    );

    try {
      const submitted = await fixture.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        headers: { "idempotency-key": "distributed-cancellation" },
        payload: { type: "demo.cancel", queue: "default", payload: null },
      });
      const job = submitted.json<JobResponse>();
      expect(submitted.statusCode).toBe(201);
      await handlerStarted;
      await waitFor(async () => {
        const response = await fixture.inject({
          method: "GET",
          url: `/api/v1/projects/${projectId}/jobs/${job.id}`,
        });
        const currentJob = response.json<JobResponse>();
        return currentJob.status === "running" ? currentJob : undefined;
      }, "running job before cancellation");

      const cancellation = await fixture.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs/${job.id}/cancel`,
      });
      expect(cancellation.statusCode).toBe(200);
      expect(cancellation.json()).toEqual({ id: job.id, status: "cancelling" });

      const completed = await waitForExecution(fixture.inject, projectId, job.id, "cancelled", "cancelled");
      const executions = (await fixture.inject({
        method: "GET",
        url: `/api/v1/projects/${projectId}/jobs/${job.id}/executions`,
      })).json<readonly ExecutionResponse[]>();

      expect(completed.job).toMatchObject({ id: job.id, status: "cancelled" });
      expect(completed.execution).toMatchObject({
        jobId: job.id,
        status: "cancelled",
        finishedAt: expect.any(String),
      });
      expect(executions).toHaveLength(1);
    } finally {
      await worker.shutdown();
    }
  }, TEST_TIMEOUT);
});
