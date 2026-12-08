import { randomUUID } from "node:crypto";
import {
  executionCancelledPayloadSchema,
  executionCancelledSchema,
  executionFailedPayloadSchema,
  executionFailedSchema,
  executionStartedPayloadSchema,
  executionStartedSchema,
  executionSucceededPayloadSchema,
  executionSucceededSchema,
  workerHeartbeatPayloadSchema,
  workerHeartbeatSchema,
  workerRegisteredPayloadSchema,
  workerRegisteredSchema,
  type ExecutionRequested,
  type JsonValue,
} from "../../packages/protocol/src/index.js";
import {
  createWorker,
  RabbitMqWorkerTransport,
  type JobHandler,
  type Worker,
} from "../../packages/worker/src/index.js";
import {
  createTestPostgres,
  createTestRabbitMq,
  type TestPostgres,
  type TestRabbitMq,
} from "../../packages/testing/src/index.js";
import { buildApp } from "../../apps/control-plane/src/app.js";
import { createExecutionCoordinator } from "../../apps/control-plane/src/executions/application/execution-coordinator.js";
import { handleExecutionFailed } from "../../apps/control-plane/src/executions/application/handle-execution-failed.js";
import { handleExecutionCancelled } from "../../apps/control-plane/src/executions/application/handle-execution-cancelled.js";
import { handleExecutionStarted } from "../../apps/control-plane/src/executions/application/handle-execution-started.js";
import { publishExecutionStartDecision } from "../../apps/control-plane/src/executions/application/publish-execution-start-decision.js";
import { classifyConsumerError } from "../../apps/control-plane/src/consumer-error-classification.js";
import { handleExecutionSucceeded } from "../../apps/control-plane/src/executions/application/handle-execution-succeeded.js";
import { LeaseReaper } from "../../apps/control-plane/src/executions/application/lease-reaper.js";
import { RetryCoordinator } from "../../apps/control-plane/src/executions/application/retry-coordinator.js";
import type { Execution } from "../../apps/control-plane/src/executions/domain/execution.js";
import { executionAttemptsMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-attempts-migration.js";
import { executionCompletionMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-reliability-migration.js";
import { executionCancellationMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-cancellation-migration.js";
import { executionCancellationValidationMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-cancellation-validation-migration.js";
import { executionTimeoutMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-timeout-migration.js";
import { executionTimeoutValidationMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-timeout-validation-migration.js";
import { executionStartedAtMigration } from "../../apps/control-plane/src/executions/infrastructure/execution-started-at-migration.js";
import { executionsMigration } from "../../apps/control-plane/src/executions/infrastructure/executions-migration.js";
import { PostgresExecutionRepository } from "../../apps/control-plane/src/executions/infrastructure/postgres-execution-repository.js";
import type { Job } from "../../apps/control-plane/src/jobs/domain/job.js";
import { jobEventsMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-events-migration.js";
import { jobEventTerminalConflictMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-event-terminal-conflict-migration.js";
import { jobEventTerminalConflictValidationMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-event-terminal-conflict-validation-migration.js";
import { PostgresJobEventRepository } from "../../apps/control-plane/src/jobs/infrastructure/postgres-job-event-repository.js";
import { idempotencyMigration } from "../../apps/control-plane/src/jobs/infrastructure/idempotency-migration.js";
import { jobRetryLifecycleMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobCancellationMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobsMigration } from "../../apps/control-plane/src/jobs/infrastructure/jobs-migration.js";
import { PostgresJobRepository } from "../../apps/control-plane/src/jobs/infrastructure/postgres-job-repository.js";
import { createProjectLookup } from "../../apps/control-plane/src/projects/application/project-lookup.js";
import { projectsMigration } from "../../apps/control-plane/src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../apps/control-plane/src/projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../../apps/control-plane/src/queues/application/queue-lookup.js";
import { queuesMigration } from "../../apps/control-plane/src/queues/infrastructure/queues-migration.js";
import { PostgresQueueRepository } from "../../apps/control-plane/src/queues/infrastructure/postgres-queue-repository.js";
import { createDatabase } from "../../apps/control-plane/src/shared/database/factory.js";
import { migrate } from "../../apps/control-plane/src/shared/database/migrate.js";
import type { Database } from "../../apps/control-plane/src/shared/database/types.js";
import { messagingInboxMigration } from "../../apps/control-plane/src/shared/inbox/messaging-inbox-migration.js";
import { processInboxMessage } from "../../apps/control-plane/src/shared/inbox/process-inbox-message.js";
import {
  executionRoutingKey,
  RabbitMqMessageBus,
} from "../../apps/control-plane/src/shared/messaging/rabbitmq-message-bus.js";
import { OutboxPublisher } from "../../apps/control-plane/src/shared/outbox/application/outbox-publisher.js";
import { EVENTS_OUTBOX_TABLE, eventsOutboxMigration } from "../../apps/control-plane/src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../../apps/control-plane/src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../apps/control-plane/src/shared/outbox/infrastructure/postgres-outbox-service.js";
import { scheduledJobsDueIndexMigration } from "../../apps/control-plane/src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { handleWorkerHeartbeat } from "../../apps/control-plane/src/workers/application/handle-worker-heartbeat.js";
import { handleWorkerRegistered } from "../../apps/control-plane/src/workers/application/handle-worker-registered.js";
import { workerHeartbeatMigration } from "../../apps/control-plane/src/workers/infrastructure/worker-heartbeat-migration.js";
import { workersMigration } from "../../apps/control-plane/src/workers/infrastructure/workers-migration.js";
import { PostgresWorkerRepository } from "../../apps/control-plane/src/workers/infrastructure/postgres-worker-repository.js";

export const TEST_TIMEOUT_MS = 180_000;
const POLL_INTERVAL_MS = 25;
const POLL_TIMEOUT_MS = 20_000;
const SERVICE_POLL_INTERVAL_MS = 25;
const TEST_LEASE_DURATION_MS = 300;

const migrations = [
  projectsMigration,
  queuesMigration,
  jobsMigration,
  scheduledJobsDueIndexMigration,
  idempotencyMigration,
  jobRetryLifecycleMigration,
  jobCancellationMigration,
  jobCancellationValidationMigration,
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
] as const;

export type ControlPlaneOptions = Readonly<{
  startOutboxPublisher?: boolean;
  startRetryCoordinator?: boolean;
  startLeaseReaper?: boolean;
  leaseDurationMs?: number;
}>;

export type ControlPlaneHarness = Readonly<{
  app: ReturnType<typeof buildApp>;
  database: Database;
  messageBus: RabbitMqMessageBus;
  jobRepository: PostgresJobRepository;
  executionRepository: PostgresExecutionRepository;
  outboxRepository: PostgresOutboxRepository;
  outboxPublisher: OutboxPublisher;
  retryCoordinator: RetryCoordinator;
  leaseReaper: LeaseReaper;
  stop: () => Promise<void>;
}>;

export type FailureEnvironment = Readonly<{
  postgres: TestPostgres;
  rabbitMq: TestRabbitMq;
  startControlPlane: (options?: ControlPlaneOptions) => Promise<ControlPlaneHarness>;
  stop: () => Promise<void>;
}>;

type ProjectResponse = Readonly<{ id: string }>;
type JobResponse = Readonly<{ id: string; status: string }>;
type OutboxRow = Readonly<{
  published_at: Date | null;
  publish_attempts: number;
  payload: JsonValue;
}>;

export const waitFor = async <T>(
  action: () => Promise<T | undefined>,
  description: string,
  timeoutMs = POLL_TIMEOUT_MS,
): Promise<T> => {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    const result = await action();
    if (result !== undefined) {
      return result;
    }
    await new Promise<void>((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }

  throw new Error(`Timed out waiting for ${description}`);
};

const startControlPlane = async (
  connectionString: string,
  rabbitMqUrl: string,
  options: ControlPlaneOptions = {},
): Promise<ControlPlaneHarness> => {
  const database = createDatabase({ connectionString });
  await migrate(database, migrations);
  const projectRepository = new PostgresProjectRepository(database);
  const queueRepository = new PostgresQueueRepository(database);
  const queueLookup = createQueueLookup(queueRepository);
  const jobRepository = new PostgresJobRepository(database);
  const jobEventRepository = new PostgresJobEventRepository(database);
  const executionRepository = new PostgresExecutionRepository(database);
  const workerRepository = new PostgresWorkerRepository(database);
  const outboxRepository = new PostgresOutboxRepository(database);
  const outboxService = new PostgresOutboxService(database);
  const projectLookup = createProjectLookup(projectRepository);
  const messageBus = await RabbitMqMessageBus.connect({
    url: rabbitMqUrl,
    confirmTimeoutMs: 1_000,
    reconnectDelayMs: 50,
  });
  const unsubscribers = [
    await messageBus.subscribe({
      queueName: "control-plane.worker-registrations",
      routingKey: "project.*.worker.registered",
      parsePayload: (payload) => workerRegisteredPayloadSchema.parse(payload),
      onMessage: async (message, acknowledgement) => {
        const parsed = workerRegisteredSchema.parse(message);
        await processInboxMessage({
          database,
          messageId: parsed.messageId,
          messageType: parsed.messageType,
          handler: (transaction) => handleWorkerRegistered({
            projectLookup,
            workerRepository,
            message: parsed,
            database: transaction,
          }),
        });
        acknowledgement.ack();
      },
    }),
    await messageBus.subscribe({
      queueName: "control-plane.worker-heartbeats",
      routingKey: "project.*.worker.heartbeat",
      parsePayload: (payload) => workerHeartbeatPayloadSchema.parse(payload),
      onMessage: async (message, acknowledgement) => {
        const parsed = workerHeartbeatSchema.parse(message);
        await processInboxMessage({
          database,
          messageId: parsed.messageId,
          messageType: parsed.messageType,
          handler: (transaction) => handleWorkerHeartbeat({
            workerRepository,
            executionRepository,
            message: parsed,
            database: transaction,
            leaseDurationMs: options.leaseDurationMs ?? TEST_LEASE_DURATION_MS,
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
        const parsed = executionStartedSchema.parse(message);
        await processInboxMessage({
          database,
          messageId: parsed.messageId,
          messageType: parsed.messageType,
          handler: async (transaction) => {
            await handleExecutionStarted({
              executionRepository,
              jobRepository,
              jobEventRepository,
              message: parsed,
              database: transaction,
              leaseDurationMs: options.leaseDurationMs ?? TEST_LEASE_DURATION_MS,
            });
          },
        });
        await publishExecutionStartDecision({ executionRepository, jobRepository, messageBus, message: parsed });
        acknowledgement.ack();
      },
    }),
    await messageBus.subscribe({
      queueName: "control-plane.execution-succeeded",
      routingKey: "project.*.execution.succeeded",
      classifyError: classifyConsumerError,
      parsePayload: (payload) => executionSucceededPayloadSchema.parse(payload),
      onMessage: async (message, acknowledgement) => {
        const parsed = executionSucceededSchema.parse(message);
        await processInboxMessage({
          database,
          messageId: parsed.messageId,
          messageType: parsed.messageType,
          handler: (transaction) => handleExecutionSucceeded({
            executionRepository,
            jobRepository,
            jobEventRepository,
            message: parsed,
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
        const parsed = executionFailedSchema.parse(message);
        await processInboxMessage({
          database,
          messageId: parsed.messageId,
          messageType: parsed.messageType,
          handler: (transaction) => handleExecutionFailed({
            executionRepository,
            jobRepository,
            jobEventRepository,
            queueLookup,
            message: parsed,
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
        const parsed = executionCancelledSchema.parse(message);
        await processInboxMessage({
          database,
          messageId: parsed.messageId,
          messageType: parsed.messageType,
          handler: (transaction) => handleExecutionCancelled({
            executionRepository,
            jobRepository,
            jobEventRepository,
            message: parsed,
            database: transaction,
          }),
        });
        acknowledgement.ack();
      },
    }),
  ];
  const outboxPublisher = new OutboxPublisher(outboxRepository, messageBus);
  const retryCoordinator = new RetryCoordinator({
    jobRepository,
    queueLookup,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
    pollIntervalMs: SERVICE_POLL_INTERVAL_MS,
  });
  const leaseReaper = new LeaseReaper({
    jobRepository,
    jobEventRepository,
    queueLookup,
    executionRepository,
    outboxService,
    pollIntervalMs: SERVICE_POLL_INTERVAL_MS,
  });
  const app = buildApp({
    projectRepository,
    queueRepository,
    jobRepository,
    executionRepository,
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

  if (options.startOutboxPublisher ?? true) {
    outboxPublisher.start();
  }
  if (options.startRetryCoordinator) {
    retryCoordinator.start();
  }
  if (options.startLeaseReaper) {
    leaseReaper.start();
  }

  let stopped = false;
  return {
    app,
    database,
    messageBus,
    jobRepository,
    executionRepository,
    outboxRepository,
    outboxPublisher,
    retryCoordinator,
    leaseReaper,
    stop: async () => {
      if (stopped) {
        return;
      }
      stopped = true;
      await leaseReaper.stop();
      await retryCoordinator.stop();
      await outboxPublisher.stop();
      await Promise.allSettled(unsubscribers.map(async (unsubscribe) => unsubscribe()));
      await messageBus.close();
      await app.close();
      await database.end();
    },
  };
};

export const createFailureEnvironment = async (): Promise<FailureEnvironment> => {
  const [postgres, rabbitMq] = await Promise.all([createTestPostgres(), createTestRabbitMq()]);

  return {
    postgres,
    rabbitMq,
    startControlPlane: (options) => startControlPlane(
      postgres.connectionString,
      rabbitMq.connectionString,
      options,
    ),
    stop: async () => {
      await rabbitMq.stop();
      await postgres.stop();
    },
  };
};

export const createProjectAndQueue = async (
  controlPlane: ControlPlaneHarness,
  slug: string,
  maxAttempts = 3,
): Promise<string> => {
  const projectResponse = await controlPlane.app.inject({
    method: "POST",
    url: "/api/v1/projects",
    payload: { slug },
  });
  if (projectResponse.statusCode !== 201) {
    throw new Error(`Project creation failed: ${projectResponse.body}`);
  }
  const projectId = projectResponse.json<ProjectResponse>().id;
  const queueResponse = await controlPlane.app.inject({
    method: "POST",
    url: `/api/v1/projects/${projectId}/queues`,
    payload: {
      name: "default",
      concurrency: 10,
      maxAttempts,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    },
  });
  if (queueResponse.statusCode !== 201) {
    throw new Error(`Queue creation failed: ${queueResponse.body}`);
  }
  return projectId;
};

export const submitJob = async (
  controlPlane: ControlPlaneHarness,
  projectId: string,
  payload: JsonValue,
  timeoutMs?: number,
): Promise<string> => {
  const response = await controlPlane.app.inject({
    method: "POST",
    url: `/api/v1/projects/${projectId}/jobs`,
    headers: { "idempotency-key": randomUUID() },
    payload: {
      type: "failure.run",
      queue: "default",
      payload,
      ...(timeoutMs === undefined ? {} : { options: { timeoutMs } }),
    },
  });
  if (response.statusCode !== 201) {
    throw new Error(`Job submission failed: ${response.body}`);
  }
  return response.json<JobResponse>().id;
};

export const startWorker = async (input: Readonly<{
  environment: FailureEnvironment;
  projectId: string;
  name: string;
  handler: JobHandler;
  heartbeatIntervalMs?: number;
  gracePeriodMs?: number;
}>): Promise<Worker> => {
  const worker = createWorker({
    projectId: input.projectId,
    name: input.name,
    queues: ["default"],
    transport: new RabbitMqWorkerTransport({
      url: input.environment.rabbitMq.connectionString,
      confirmTimeoutMs: 1_000,
    }),
    heartbeatIntervalMs: input.heartbeatIntervalMs ?? 50,
    gracePeriodMs: input.gracePeriodMs ?? 1_000,
    reportRetryDelaysMs: [50, 100, 200],
  });
  worker.handle("failure.run", input.handler);
  await worker.start();
  return worker;
};

export const waitForWorkerRegistration = (
  controlPlane: ControlPlaneHarness,
  projectId: string,
): Promise<string> => waitFor(async () => {
  const { rows } = await controlPlane.database.query<Readonly<{ id: string }>>(
    "SELECT id FROM workers_workers WHERE project_id = $1 ORDER BY registered_at DESC LIMIT 1",
    [projectId],
  );
  return rows[0]?.id;
}, "worker registration");

export const waitForJobStatus = (
  controlPlane: ControlPlaneHarness,
  projectId: string,
  jobId: string,
  status: Job["status"],
): Promise<Job> => waitFor(async () => {
  const job = await controlPlane.jobRepository.findById(projectId, jobId);
  return job?.status === status ? job : undefined;
}, `job ${jobId} status ${status}`);

export const waitForExecutions = (
  controlPlane: ControlPlaneHarness,
  jobId: string,
  predicate: (executions: readonly Execution[]) => boolean,
  description: string,
): Promise<readonly Execution[]> => waitFor(async () => {
  const executions = await controlPlane.executionRepository.listByJob(jobId);
  return predicate(executions) ? executions : undefined;
}, description);

export const waitForOutboxRow = (
  controlPlane: ControlPlaneHarness,
  executionId: string,
  predicate: (row: OutboxRow) => boolean,
): Promise<OutboxRow> => waitFor(async () => {
  const { rows } = await controlPlane.database.query<OutboxRow>(
    `SELECT published_at, publish_attempts, payload
    FROM ${EVENTS_OUTBOX_TABLE}
    WHERE aggregate_id = $1`,
    [executionId],
  );
  const row = rows[0];
  return row && predicate(row) ? row : undefined;
}, `outbox event for ${executionId}`);

export const publishExecutionRequest = async (
  controlPlane: ControlPlaneHarness,
  projectId: string,
  message: ExecutionRequested,
): Promise<void> => controlPlane.messageBus.publish(
  executionRoutingKey(projectId, message.payload.queue),
  message,
);
