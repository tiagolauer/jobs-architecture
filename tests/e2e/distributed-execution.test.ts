import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, createTestRabbitMq, isDockerAvailable } from "../../packages/testing/src/index.js";
import {
  executionCancelledPayloadSchema,
  executionCancelledSchema,
  executionFailedPayloadSchema,
  executionFailedSchema,
  executionStartedPayloadSchema,
  executionStartedSchema,
  executionSucceededPayloadSchema,
  executionSucceededSchema,
  workerRegisteredPayloadSchema,
  workerRegisteredSchema,
} from "../../packages/protocol/src/index.js";
import { HandlerRegistry, RabbitMqWorkerTransport, WorkerRuntime } from "../../packages/worker/src/index.js";
import { handlers } from "../../examples/basic-worker/src/index.js";
import { buildApp } from "../../apps/control-plane/src/app.js";
import { createExecutionCoordinator } from "../../apps/control-plane/src/executions/application/execution-coordinator.js";
import { handleExecutionFailed } from "../../apps/control-plane/src/executions/application/handle-execution-failed.js";
import { handleExecutionCancelled } from "../../apps/control-plane/src/executions/application/handle-execution-cancelled.js";
import { handleExecutionStarted } from "../../apps/control-plane/src/executions/application/handle-execution-started.js";
import { publishExecutionStartDecision } from "../../apps/control-plane/src/executions/application/publish-execution-start-decision.js";
import { classifyConsumerError } from "../../apps/control-plane/src/consumer-error-classification.js";
import { handleExecutionSucceeded } from "../../apps/control-plane/src/executions/application/handle-execution-succeeded.js";
import { executionCompletionMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-reliability-migration.js";
import { executionCancellationMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-cancellation-migration.js";
import { executionCancellationValidationMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-cancellation-validation-migration.js";
import { executionTimeoutMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-timeout-migration.js";
import { executionTimeoutValidationMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-timeout-validation-migration.js";
import { executionAttemptsMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-attempts-migration.js";
import { executionStartedAtMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-started-at-migration.js";
import { executionsMigration } from "../../apps/control-plane/src/executions/infrastructure/executions-migration.js";
import { PostgresExecutionRepository } from "../../apps/control-plane/src/executions/infrastructure/postgres-execution-repository.js";
import { idempotencyMigration } from "../../apps/control-plane/src/jobs/infrastructure/idempotency-migration.js";
import { jobsMigration } from "../../apps/control-plane/src/jobs/infrastructure/jobs-migration.js";
import { jobRetryLifecycleMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobCancellationMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobEventsMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-events-migration.js";
import { jobEventTerminalConflictMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-event-terminal-conflict-migration.js";
import { jobEventTerminalConflictValidationMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-event-terminal-conflict-validation-migration.js";
import { PostgresJobEventRepository } from "../../apps/control-plane/src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../apps/control-plane/src/jobs/infrastructure/postgres-job-repository.js";
import { createProjectLookup } from "../../apps/control-plane/src/projects/application/project-lookup.js";
import { projectsMigration } from "../../apps/control-plane/src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../apps/control-plane/src/projects/infrastructure/postgres-project-repository.js";
import { queuesMigration } from "../../apps/control-plane/src/queues/infrastructure/queues-migration.js";
import { PostgresQueueRepository } from "../../apps/control-plane/src/queues/infrastructure/postgres-queue-repository.js";
import { createQueueLookup } from "../../apps/control-plane/src/queues/application/queue-lookup.js";
import { createDatabase } from "../../apps/control-plane/src/shared/database/factory.js";
import { migrate } from "../../apps/control-plane/src/shared/database/migrate.js";
import type { Database } from "../../apps/control-plane/src/shared/database/types.js";
import { RabbitMqMessageBus } from "../../apps/control-plane/src/shared/messaging/rabbitmq-message-bus.js";
import { messagingInboxMigration } from "../../apps/control-plane/src/shared/inbox/messaging-inbox-migration.js";
import { processInboxMessage } from "../../apps/control-plane/src/shared/inbox/process-inbox-message.js";
import { OutboxPublisher } from "../../apps/control-plane/src/shared/outbox/application/outbox-publisher.js";
import { eventsOutboxMigration } from "../../apps/control-plane/src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../../apps/control-plane/src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../apps/control-plane/src/shared/outbox/infrastructure/postgres-outbox-service.js";
import { scheduledJobsDueIndexMigration } from "../../apps/control-plane/src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { handleWorkerRegistered } from "../../apps/control-plane/src/workers/application/handle-worker-registered.js";
import { workersMigration } from "../../apps/control-plane/src/workers/infrastructure/workers-migration.js";
import { workerHeartbeatMigration } from "../../apps/control-plane/src/workers/infrastructure/worker-heartbeat-migration.js";
import { PostgresWorkerRepository } from "../../apps/control-plane/src/workers/infrastructure/postgres-worker-repository.js";

const TEST_TIMEOUT = 120_000;
const POLL_INTERVAL_MS = 50;
const POLL_TIMEOUT_MS = 10_000;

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

type DistributedFixture = Readonly<{
  app: ReturnType<typeof buildApp>;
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
  app: ReturnType<typeof buildApp>,
  projectId: string,
  jobId: string,
  jobStatus: "succeeded" | "dead" | "cancelled",
  executionStatus: "succeeded" | "failed" | "cancelled" = jobStatus === "succeeded"
    ? "succeeded"
    : jobStatus === "dead" ? "failed" : "cancelled",
): Promise<Readonly<{ job: JobResponse; execution: ExecutionResponse }>> =>
  waitFor(async () => {
    const jobResponse = await app.inject({ method: "GET", url: `/api/v1/projects/${projectId}/jobs/${jobId}` });
    const executionsResponse = await app.inject({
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
  const projectResponse = await fixture.app.inject({ method: "POST", url: "/api/v1/projects", payload: { slug } });
  expect(projectResponse.statusCode).toBe(201);
  const project = projectResponse.json<{ id: string }>();

  const queueResponse = await fixture.app.inject({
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
  let database: Database | undefined;
  let messageBus: RabbitMqMessageBus | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let rabbitMq: Awaited<ReturnType<typeof createTestRabbitMq>> | undefined;
  let outboxPublisher: OutboxPublisher | undefined;
  const unsubscribers: Array<() => Promise<void>> = [];

  beforeAll(async () => {
    postgres = await createTestPostgres();
    rabbitMq = await createTestRabbitMq();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [
      projectsMigration,
      queuesMigration,
      jobsMigration,
      scheduledJobsDueIndexMigration,
      jobRetryLifecycleMigration,
      jobCancellationMigration,
      jobCancellationValidationMigration,
      idempotencyMigration,
      executionsMigration,
      executionStartedAtMigration,
      executionCompletionMigration,
      executionFailureMigration,
      executionReliabilityMigration,
      executionCancellationMigration,
      executionCancellationValidationMigration,
      executionAttemptsMigration,
      workersMigration,
      workerHeartbeatMigration,
      eventsOutboxMigration,
      messagingInboxMigration,
      jobEventsMigration,
      jobEventTerminalConflictMigration,
      jobEventTerminalConflictValidationMigration,
      executionTimeoutMigration,
      executionTimeoutValidationMigration,
    ]);

    const projectRepository = new PostgresProjectRepository(database);
    const queueRepository = new PostgresQueueRepository(database);
    const queueLookup = createQueueLookup(queueRepository);
    const jobRepository = new PostgresJobRepository(database);
    const executionRepository = new PostgresExecutionRepository(database);
    const jobEventRepository = new PostgresJobEventRepository(database);
    const outboxRepository = new PostgresOutboxRepository(database);
    const outboxService = new PostgresOutboxService(database);
    const workerRepository = new PostgresWorkerRepository(database);
    const projectLookup = createProjectLookup(projectRepository);
    messageBus = await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString });
    outboxPublisher = new OutboxPublisher(outboxRepository, messageBus, { pollIntervalMs: 10 });
    outboxPublisher.start();
    unsubscribers.push(
      await messageBus.subscribe({
        queueName: "control-plane.worker-registrations",
        routingKey: "project.*.worker.registered",
        parsePayload: (payload) => workerRegisteredPayloadSchema.parse(payload),
        onMessage: async (message, acknowledgement) => {
          const parsedMessage = workerRegisteredSchema.parse(message);
          await processInboxMessage({
            database,
            messageId: parsedMessage.messageId,
            messageType: parsedMessage.messageType,
            handler: (transaction) => handleWorkerRegistered({
              projectLookup,
              workerRepository,
              message: parsedMessage,
              database: transaction,
            }),
          });
          acknowledgement.ack();
        },
      }),
      await messageBus.subscribe({
        queueName: "control-plane.execution-started",
        routingKey: "project.*.execution.started",
        classifyError: classifyConsumerError,
        parsePayload: (payload) => executionStartedPayloadSchema.parse(payload),
        onMessage: async (message, acknowledgement) => {
          const parsedMessage = executionStartedSchema.parse(message);
          await processInboxMessage({
            database,
            messageId: parsedMessage.messageId,
            messageType: parsedMessage.messageType,
            handler: async (transaction) => {
              await handleExecutionStarted({
                executionRepository,
                jobRepository,
                jobEventRepository,
                message: parsedMessage,
                database: transaction,
              });
            },
          });
          await publishExecutionStartDecision({
            executionRepository,
            jobRepository,
            messageBus,
            message: parsedMessage,
          });
          acknowledgement.ack();
        },
      }),
      await messageBus.subscribe({
        queueName: "control-plane.execution-succeeded",
        routingKey: "project.*.execution.succeeded",
        classifyError: classifyConsumerError,
        parsePayload: (payload) => executionSucceededPayloadSchema.parse(payload),
        onMessage: async (message, acknowledgement) => {
          const parsedMessage = executionSucceededSchema.parse(message);
          await processInboxMessage({
            database,
            messageId: parsedMessage.messageId,
            messageType: parsedMessage.messageType,
            handler: (transaction) => handleExecutionSucceeded({
              executionRepository,
              jobRepository,
              jobEventRepository,
              message: parsedMessage,
              database: transaction,
            }),
          });
          acknowledgement.ack();
        },
      }),
      await messageBus.subscribe({
        queueName: "control-plane.execution-failed",
        routingKey: "project.*.execution.failed",
        classifyError: classifyConsumerError,
        parsePayload: (payload) => executionFailedPayloadSchema.parse(payload),
        onMessage: async (message, acknowledgement) => {
          const parsedMessage = executionFailedSchema.parse(message);
          await processInboxMessage({
            database,
            messageId: parsedMessage.messageId,
            messageType: parsedMessage.messageType,
            handler: (transaction) => handleExecutionFailed({
              executionRepository,
              jobRepository,
              jobEventRepository,
              queueLookup,
              message: parsedMessage,
              database: transaction,
            }),
          });
          acknowledgement.ack();
        },
      }),
      await messageBus.subscribe({
        queueName: "control-plane.execution-cancelled",
        routingKey: "project.*.execution.cancelled",
        classifyError: classifyConsumerError,
        parsePayload: (payload) => executionCancelledPayloadSchema.parse(payload),
        onMessage: async (message, acknowledgement) => {
          const parsedMessage = executionCancelledSchema.parse(message);
          await processInboxMessage({
            database,
            messageId: parsedMessage.messageId,
            messageType: parsedMessage.messageType,
            handler: (transaction) => handleExecutionCancelled({
              executionRepository,
              jobRepository,
              jobEventRepository,
              message: parsedMessage,
              database: transaction,
            }),
          });
          acknowledgement.ack();
        },
      }),
    );

    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      executionCoordinator: createExecutionCoordinator({
        queueRepository,
        jobRepository,
        executionRepository,
        jobEventRepository,
        outboxRepository,
        outboxService,
      }),
    });
    await app.ready();
    fixture = { app, database, rabbitMqUrl: rabbitMq.connectionString };
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await fixture?.app.close();
    await outboxPublisher?.stop();
    await Promise.all(unsubscribers.map(async (unsubscribe) => unsubscribe()));
    await messageBus?.close();
    await database?.end();
    await rabbitMq?.stop();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("runs demo.echo through RabbitMQ and persists a succeeded job and execution", async () => {
    if (!fixture) {
      throw new Error("Distributed fixture was not initialized");
    }

    const { projectId, workerId, worker } = await createProjectQueueAndWorker(fixture, "distributed-success");

    try {
      const submitted = await fixture.app.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        headers: { "idempotency-key": "distributed-success" },
        payload: { type: "demo.echo", queue: "default", payload: { message: "hello" } },
      });
      const job = submitted.json<JobResponse>();

      expect(submitted.statusCode).toBe(201);
      const completed = await waitForExecution(fixture.app, projectId, job.id, "succeeded");

      expect(completed.job).toMatchObject({ id: job.id, status: "succeeded" });
      expect(completed.execution).toMatchObject({
        jobId: job.id,
        workerId,
        status: "succeeded",
        result: { message: "hello" },
      });
      expect(
        (await fixture.app.inject({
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
      const submitted = await fixture.app.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        headers: { "idempotency-key": "distributed-failure" },
        payload: { type: "demo.fail", queue: "default", payload: null },
      });
      const job = submitted.json<JobResponse>();

      expect(submitted.statusCode).toBe(201);
      const completed = await waitForExecution(fixture.app, projectId, job.id, "dead");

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
      const stale = (await fixture.app.inject({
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

      const cancellation = await fixture.app.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs/${stale.id}/cancel`,
      });
      expect(cancellation.json()).toEqual({ id: stale.id, status: "cancelled" });

      const next = (await fixture.app.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        payload: { type: "demo.echo", queue: "default", payload: { value: "after the stale request" } },
      })).json<JobResponse>();
      await replacement.start();
      await waitForExecution(fixture.app, projectId, next.id, "succeeded");
      await replacement.shutdown();

      const staleJob = (await fixture.app.inject({
        method: "GET",
        url: `/api/v1/projects/${projectId}/jobs/${stale.id}`,
      })).json<JobResponse>();
      const staleExecutions = (await fixture.app.inject({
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
      const submitted = await fixture.app.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs`,
        headers: { "idempotency-key": "distributed-cancellation" },
        payload: { type: "demo.cancel", queue: "default", payload: null },
      });
      const job = submitted.json<JobResponse>();
      expect(submitted.statusCode).toBe(201);
      await handlerStarted;
      await waitFor(async () => {
        const response = await fixture.app.inject({
          method: "GET",
          url: `/api/v1/projects/${projectId}/jobs/${job.id}`,
        });
        const currentJob = response.json<JobResponse>();
        return currentJob.status === "running" ? currentJob : undefined;
      }, "running job before cancellation");

      const cancellation = await fixture.app.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/jobs/${job.id}/cancel`,
      });
      expect(cancellation.statusCode).toBe(200);
      expect(cancellation.json()).toEqual({ id: job.id, status: "cancelling" });

      const completed = await waitForExecution(fixture.app, projectId, job.id, "cancelled", "cancelled");
      const executions = (await fixture.app.inject({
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
