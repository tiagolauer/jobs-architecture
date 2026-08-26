import { buildApp } from "./app.js";
import { createDatabase } from "./shared/database/factory.js";
import { migrate } from "./shared/database/migrate.js";
import { PostgresProjectRepository } from "./projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "./projects/infrastructure/projects-migration.js";
import { PostgresQueueRepository } from "./queues/infrastructure/postgres-queue-repository.js";
import { queuesMigration } from "./queues/infrastructure/queues-migration.js";
import { queueStatusMigration } from "./queues/infrastructure/queue-status-migration.js";
import { jobsMigration } from "./jobs/infrastructure/jobs-migration.js";
import { scheduledJobsDueIndexMigration } from "./scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { pendingJobsActiveIndexMigration } from "./scheduling/infrastructure/pending-jobs-active-index-migration.js";
import { pendingJobsQueueClaimIndexMigration } from "./scheduling/infrastructure/pending-jobs-queue-claim-index-migration.js";
import { PostgresJobRepository } from "./jobs/infrastructure/postgres-job-repository.js";
import { createExecutionCoordinator } from "./executions/application/execution-coordinator.js";
import { idempotencyMigration } from "./jobs/infrastructure/idempotency-migration.js";
import { executionsMigration } from "./executions/infrastructure/executions-migration.js";
import { executionStartedAtMigration } from "./executions/infrastructure/execution-started-at-migration.js";
import { executionCompletionMigration } from "./executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "./executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "./executions/infrastructure/execution-reliability-migration.js";
import { executionCancellationMigration } from "./executions/infrastructure/execution-cancellation-migration.js";
import { executionCancellationValidationMigration } from "./executions/infrastructure/execution-cancellation-validation-migration.js";
import { executionTimeoutMigration } from "./executions/infrastructure/execution-timeout-migration.js";
import { executionTimeoutValidationMigration } from "./executions/infrastructure/execution-timeout-validation-migration.js";
import { PostgresExecutionRepository } from "./executions/infrastructure/postgres-execution-repository.js";
import { RabbitMqMessageBus } from "./shared/messaging/rabbitmq-message-bus.js";
import { workersMigration } from "./workers/infrastructure/workers-migration.js";
import { PostgresWorkerRepository } from "./workers/infrastructure/postgres-worker-repository.js";
import { eventsOutboxMigration } from "./shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "./shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "./shared/outbox/infrastructure/postgres-outbox-service.js";
import { OutboxPublisher } from "./shared/outbox/application/outbox-publisher.js";
import { createProjectLookup } from "./projects/application/project-lookup.js";
import { handleWorkerRegistered } from "./workers/application/handle-worker-registered.js";
import {
  executionStartedPayloadSchema,
  executionStartedSchema,
  executionFailedPayloadSchema,
  executionFailedSchema,
  executionSucceededPayloadSchema,
  executionSucceededSchema,
  executionCancelledPayloadSchema,
  executionCancelledSchema,
  workerRegisteredPayloadSchema,
  workerRegisteredSchema,
} from "@jobs-architecture/protocol";
import { handleExecutionStarted } from "./executions/application/handle-execution-started.js";
import { handleExecutionSucceeded } from "./executions/application/handle-execution-succeeded.js";
import { handleExecutionFailed } from "./executions/application/handle-execution-failed.js";
import { handleExecutionCancelled } from "./executions/application/handle-execution-cancelled.js";
import { messagingInboxMigration } from "./shared/inbox/messaging-inbox-migration.js";
import { processInboxMessage } from "./shared/inbox/process-inbox-message.js";
import { jobRetryLifecycleMigration } from "./jobs/infrastructure/job-retry-lifecycle-migration.js";
import { createQueueLookup } from "./queues/application/queue-lookup.js";
import { executionAttemptsMigration } from "./executions/infrastructure/execution-attempts-migration.js";
import { RetryCoordinator } from "./executions/application/retry-coordinator.js";
import { workerHeartbeatMigration } from "./workers/infrastructure/worker-heartbeat-migration.js";
import { handleWorkerHeartbeat } from "./workers/application/handle-worker-heartbeat.js";
import { workerHeartbeatPayloadSchema, workerHeartbeatSchema } from "@jobs-architecture/protocol";
import { LeaseReaper } from "./executions/application/lease-reaper.js";
import { jobEventsMigration } from "./jobs/infrastructure/job-events-migration.js";
import { jobEventTerminalConflictMigration } from "./jobs/infrastructure/job-event-terminal-conflict-migration.js";
import { jobEventTerminalConflictValidationMigration } from "./jobs/infrastructure/job-event-terminal-conflict-validation-migration.js";
import { PostgresJobEventRepository } from "./jobs/infrastructure/postgres-job-event-repository.js";
import { SchedulerCoordinator } from "./scheduling/application/scheduler-coordinator.js";
import { jobCancellationMigration } from "./jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "./jobs/infrastructure/job-cancellation-validation-migration.js";

const connectionString = process.env.DATABASE_URL;
const rabbitMqUrl = process.env.RABBITMQ_URL;

if (!connectionString) {
  throw new Error("DATABASE_URL is required");
}

if (!rabbitMqUrl) {
  throw new Error("RABBITMQ_URL is required");
}

const database = createDatabase({ connectionString });
await migrate(database, [
  projectsMigration,
  queuesMigration,
  queueStatusMigration,
  jobsMigration,
  scheduledJobsDueIndexMigration,
  pendingJobsActiveIndexMigration,
  pendingJobsQueueClaimIndexMigration,
  idempotencyMigration,
  executionsMigration,
  executionStartedAtMigration,
  executionCompletionMigration,
  executionFailureMigration,
  executionReliabilityMigration,
  workersMigration,
  workerHeartbeatMigration,
  eventsOutboxMigration,
  messagingInboxMigration,
  jobRetryLifecycleMigration,
  jobCancellationMigration,
  jobCancellationValidationMigration,
  executionCancellationMigration,
  executionCancellationValidationMigration,
  executionAttemptsMigration,
  jobEventsMigration,
  jobEventTerminalConflictMigration,
  jobEventTerminalConflictValidationMigration,
  executionTimeoutMigration,
  executionTimeoutValidationMigration,
]);
const jobRepository = new PostgresJobRepository(database);
const jobEventRepository = new PostgresJobEventRepository(database);
const queueRepository = new PostgresQueueRepository(database);
const queueLookup = createQueueLookup(queueRepository);
const executionRepository = new PostgresExecutionRepository(database);
const outboxRepository = new PostgresOutboxRepository(database);
const outboxService = new PostgresOutboxService(database);
const projectRepository = new PostgresProjectRepository(database);
const workerRepository = new PostgresWorkerRepository(database);
const projectLookup = createProjectLookup(projectRepository);
const messageBus = await RabbitMqMessageBus.connect({ url: rabbitMqUrl });
const outboxPublisher = new OutboxPublisher(outboxRepository, messageBus);
const schedulerCoordinator = new SchedulerCoordinator({
  jobRepository,
  queueLookup,
  executionRepository,
  jobEventRepository,
  outboxRepository,
  outboxService,
});
const retryCoordinator = new RetryCoordinator({
  jobRepository,
  queueLookup,
  executionRepository,
  jobEventRepository,
  outboxRepository,
  outboxService,
});
const leaseReaper = new LeaseReaper({
  executionRepository,
  jobRepository,
  jobEventRepository,
  queueLookup,
  outboxService,
});
const unsubscribeWorkerRegistrations = await messageBus.subscribe({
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
});
const unsubscribeWorkerHeartbeats = await messageBus.subscribe({
  queueName: "control-plane.worker-heartbeats",
  routingKey: "project.*.worker.heartbeat",
  parsePayload: (payload) => workerHeartbeatPayloadSchema.parse(payload),
  onMessage: async (message, acknowledgement) => {
    const parsedMessage = workerHeartbeatSchema.parse(message);
    await processInboxMessage({
      database,
      messageId: parsedMessage.messageId,
      messageType: parsedMessage.messageType,
      handler: (transaction) => handleWorkerHeartbeat({
        workerRepository,
        executionRepository,
        message: parsedMessage,
        database: transaction,
      }),
    });
    acknowledgement.ack();
  },
});
const unsubscribeExecutionStarted = await messageBus.subscribe({
  queueName: "control-plane.execution-started",
  routingKey: "project.*.execution.started",
  parsePayload: (payload) => executionStartedPayloadSchema.parse(payload),
  onMessage: async (message, acknowledgement) => {
    const parsedMessage = executionStartedSchema.parse(message);
    await processInboxMessage({
      database,
      messageId: parsedMessage.messageId,
      messageType: parsedMessage.messageType,
      handler: (transaction) => handleExecutionStarted({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message: parsedMessage,
        database: transaction,
      }),
    });
    acknowledgement.ack();
  },
});
const unsubscribeExecutionSucceeded = await messageBus.subscribe({
  queueName: "control-plane.execution-succeeded",
  routingKey: "project.*.execution.succeeded",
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
});
const unsubscribeExecutionFailed = await messageBus.subscribe({
  queueName: "control-plane.execution-failed",
  routingKey: "project.*.execution.failed",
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
});
const unsubscribeExecutionCancelled = await messageBus.subscribe({
  queueName: "control-plane.execution-cancelled",
  routingKey: "project.*.execution.cancelled",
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
});

const app = buildApp({
  projectRepository,
  queueRepository,
  jobRepository,
  executionRepository,
  outboxRepository,
  outboxService,
  workerRepository,
  messageBus,
  executionCoordinator: createExecutionCoordinator({
    queueRepository,
    jobRepository,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  }),
});
const port = Number(process.env.PORT ?? 3000);

app.addHook("onClose", async () => {
  await leaseReaper.stop();
  await retryCoordinator.stop();
  await schedulerCoordinator.stop();
  await outboxPublisher.stop();
  await unsubscribeExecutionCancelled();
  await unsubscribeExecutionFailed();
  await unsubscribeExecutionSucceeded();
  await unsubscribeExecutionStarted();
  await unsubscribeWorkerHeartbeats();
  await unsubscribeWorkerRegistrations();
  await messageBus.close();
  await database.end();
});

await app.listen({ host: "0.0.0.0", port });
outboxPublisher.start();
schedulerCoordinator.start();
retryCoordinator.start();
leaseReaper.start();
