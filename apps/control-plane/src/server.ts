import { buildApp } from "./app.js";
import { createDatabase } from "./shared/database/factory.js";
import { migrate } from "./shared/database/migrate.js";
import { controlPlaneMigrations } from "./migrations.js";
import { loadEnvironment } from "./shared/config/environment.js";
import { PostgresPlatformStateReader } from "./observability/infrastructure/postgres-platform-state-reader.js";
import { PrometheusMetrics } from "./observability/infrastructure/prometheus-metrics.js";
import { createProjectApiKeyLookup } from "./projects/application/find-project-by-api-key.js";
import { PostgresProjectApiKeyRepository } from "./projects/infrastructure/postgres-project-api-key-repository.js";
import { deleteProcessedInboxMessagesBefore } from "./shared/inbox/inbox-retention.js";
import { installGracefulShutdown } from "./shared/lifecycle/graceful-shutdown.js";
import { RetentionSweeper, type RetentionTarget } from "./shared/retention/application/retention-sweeper.js";
import { PostgresProjectRepository } from "./projects/infrastructure/postgres-project-repository.js";
import { PostgresQueueRepository } from "./queues/infrastructure/postgres-queue-repository.js";
import { PostgresJobRepository } from "./jobs/infrastructure/postgres-job-repository.js";
import { createExecutionCoordinator } from "./executions/application/execution-coordinator.js";
import { PostgresExecutionRepository } from "./executions/infrastructure/postgres-execution-repository.js";
import { RabbitMqMessageBus } from "./shared/messaging/rabbitmq-message-bus.js";
import { PostgresWorkerRepository } from "./workers/infrastructure/postgres-worker-repository.js";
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
import { publishExecutionStartDecision } from "./executions/application/publish-execution-start-decision.js";
import { classifyConsumerError } from "./consumer-error-classification.js";
import { handleExecutionSucceeded } from "./executions/application/handle-execution-succeeded.js";
import { handleExecutionFailed } from "./executions/application/handle-execution-failed.js";
import { handleExecutionCancelled } from "./executions/application/handle-execution-cancelled.js";
import { processInboxMessage } from "./shared/inbox/process-inbox-message.js";
import { createQueueLookup } from "./queues/application/queue-lookup.js";
import { RetryCoordinator } from "./executions/application/retry-coordinator.js";
import { handleWorkerHeartbeat } from "./workers/application/handle-worker-heartbeat.js";
import { workerHeartbeatPayloadSchema, workerHeartbeatSchema } from "@jobs-architecture/protocol";
import { LeaseReaper } from "./executions/application/lease-reaper.js";
import { DispatchRedelivery } from "./executions/application/dispatch-redelivery.js";
import { PostgresJobEventRepository } from "./jobs/infrastructure/postgres-job-event-repository.js";
import { SchedulerCoordinator } from "./scheduling/application/scheduler-coordinator.js";
import { handleDeadLetter } from "./dead-letters/application/handle-dead-letter.js";
import { createWorkerMessageAuthenticator } from "./workers/application/authenticate-worker-message.js";
import { PostgresWorkerKeyRepository } from "./workers/infrastructure/postgres-worker-key-repository.js";
import type { ExecutionOutcome } from "./executions/domain/execution-outcome.js";
import type { DatabaseSession } from "./shared/database/types.js";
import { ScheduleCoordinator } from "./schedules/application/schedule-coordinator.js";
import { PostgresScheduleRepository } from "./schedules/infrastructure/postgres-schedule-repository.js";
import { PostgresDeadLetterRepository } from "./dead-letters/infrastructure/postgres-dead-letter-repository.js";

const MILLISECONDS_PER_DAY = 86_400_000;
const MILLISECONDS_PER_SECOND = 1_000;
const loadedEnvironment = loadEnvironment(process.env);

if (!loadedEnvironment.ok) {
  throw new Error(`Invalid environment: ${loadedEnvironment.errors.join("; ")}`);
}

const { environment } = loadedEnvironment;
const database = createDatabase({ connectionString: environment.databaseUrl });
await migrate(database, controlPlaneMigrations);
const jobRepository = new PostgresJobRepository(database);
const jobEventRepository = new PostgresJobEventRepository(database);
const queueRepository = new PostgresQueueRepository(database);
const queueLookup = createQueueLookup(queueRepository);
const executionRepository = new PostgresExecutionRepository(database);
const outboxRepository = new PostgresOutboxRepository(database);
const outboxService = new PostgresOutboxService(database);
const projectRepository = new PostgresProjectRepository(database);
const workerRepository = new PostgresWorkerRepository(database);
const projectApiKeyRepository = new PostgresProjectApiKeyRepository(database);
const deadLetterRepository = new PostgresDeadLetterRepository(database);
const scheduleRepository = new PostgresScheduleRepository(database);
const workerKeyRepository = new PostgresWorkerKeyRepository(database);
const projectLookup = createProjectLookup(projectRepository);
const messageBus = await RabbitMqMessageBus.connect({ url: environment.rabbitMqUrl });
const dispatchRedeliveryIntervalMs = environment.dispatchRedeliverySeconds * MILLISECONDS_PER_SECOND;
const outboxPublisher = new OutboxPublisher(
  outboxRepository,
  messageBus,
  dispatchRedeliveryIntervalMs > 0 ? { executionRequestTtlMs: dispatchRedeliveryIntervalMs } : {},
);
const schedulerCoordinator = new SchedulerCoordinator({
  jobRepository,
  queueLookup,
  executionRepository,
  jobEventRepository,
  outboxRepository,
  outboxService,
});
const scheduleCoordinator = new ScheduleCoordinator({ scheduleRepository, jobRepository, queueLookup });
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
const dispatchRedelivery = dispatchRedeliveryIntervalMs > 0
  ? new DispatchRedelivery({
    executionRepository,
    jobRepository,
    jobEventRepository,
    queueLookup,
    outboxRepository,
    outboxService,
    redeliveryIntervalMs: dispatchRedeliveryIntervalMs,
  })
  : undefined;
const operationalRetentionMs = environment.retentionDays * MILLISECONDS_PER_DAY;
const operationalRetentionTargets: readonly RetentionTarget[] = environment.retentionDays > 0
  ? [
    {
      name: "outbox",
      retentionMs: operationalRetentionMs,
      deleteExpired: (cutoff, limit) => outboxRepository.deletePublishedBefore(cutoff, limit),
    },
    {
      name: "inbox",
      retentionMs: operationalRetentionMs,
      deleteExpired: (cutoff, limit) => deleteProcessedInboxMessagesBefore(database, cutoff, limit),
    },
    {
      name: "job_events",
      retentionMs: operationalRetentionMs,
      deleteExpired: (cutoff, limit) => jobEventRepository.deleteForFinishedJobsBefore(cutoff, limit),
    },
    {
      name: "dead_letters",
      retentionMs: operationalRetentionMs,
      deleteExpired: (cutoff, limit) => deadLetterRepository.deleteReceivedBefore(cutoff, limit),
    },
  ]
  : [];
const jobRetentionTargets: readonly RetentionTarget[] = environment.jobRetentionDays > 0
  ? [
    {
      name: "jobs",
      retentionMs: environment.jobRetentionDays * MILLISECONDS_PER_DAY,
      deleteExpired: (cutoff, limit) => jobRepository.deleteFinishedBefore(cutoff, limit),
    },
  ]
  : [];
const retentionTargets = [...operationalRetentionTargets, ...jobRetentionTargets];
const retentionSweeper = retentionTargets.length > 0 ? new RetentionSweeper({ targets: retentionTargets }) : undefined;
const metrics = new PrometheusMetrics({ stateReader: new PostgresPlatformStateReader(database) });
const reportTerminalExecution = async (
  message: Readonly<{ messageId: string; messageType: string }>,
  handle: (transaction: DatabaseSession) => Promise<ExecutionOutcome | undefined>,
): Promise<void> => {
  const outcomes: ExecutionOutcome[] = [];

  await processInboxMessage({
    database,
    messageId: message.messageId,
    messageType: message.messageType,
    handler: async (transaction) => {
      const outcome = await handle(transaction);

      if (outcome) {
        outcomes.push(outcome);
      }
    },
  });
  outcomes.forEach((outcome) => metrics.observeExecutionFinished(outcome));
};
const authenticateWorkerMessage = createWorkerMessageAuthenticator({
  signingSecret: environment.workerKeySecret,
  workerKeyRepository,
  belongsToAnotherProject: async (executionId, projectId) => {
    const execution = await executionRepository.findById(executionId);
    const job = execution ? await jobRepository.findByJobId(execution.jobId) : undefined;

    return job !== undefined && job.projectId !== projectId;
  },
});
const unsubscribeWorkerRegistrations = await messageBus.subscribe({
  queueName: "control-plane.worker-registrations",
  authenticate: authenticateWorkerMessage.workerIdentity,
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
  authenticate: authenticateWorkerMessage.workerIdentity,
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
  authenticate: authenticateWorkerMessage.executionReport,
  routingKey: "project.*.execution.started",
  classifyError: classifyConsumerError,
  parsePayload: (payload) => executionStartedPayloadSchema.parse(payload),
  onMessage: async (message, acknowledgement) => {
    const parsedMessage = executionStartedSchema.parse(message);
    const receivedAt = performance.now();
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
    const decision = await publishExecutionStartDecision({
      executionRepository,
      jobRepository,
      messageBus,
      message: parsedMessage,
    });
    metrics.observeStartDecision({
      decision,
      durationSeconds: (performance.now() - receivedAt) / MILLISECONDS_PER_SECOND,
    });
    acknowledgement.ack();
  },
});
const unsubscribeExecutionSucceeded = await messageBus.subscribe({
  queueName: "control-plane.execution-succeeded",
  authenticate: authenticateWorkerMessage.executionReport,
  routingKey: "project.*.execution.succeeded",
  classifyError: classifyConsumerError,
  parsePayload: (payload) => executionSucceededPayloadSchema.parse(payload),
  onMessage: async (message, acknowledgement) => {
    const parsedMessage = executionSucceededSchema.parse(message);
    await reportTerminalExecution(parsedMessage, (transaction) => handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: parsedMessage,
      database: transaction,
    }));
    acknowledgement.ack();
  },
});
const unsubscribeExecutionFailed = await messageBus.subscribe({
  queueName: "control-plane.execution-failed",
  authenticate: authenticateWorkerMessage.executionReport,
  routingKey: "project.*.execution.failed",
  classifyError: classifyConsumerError,
  parsePayload: (payload) => executionFailedPayloadSchema.parse(payload),
  onMessage: async (message, acknowledgement) => {
    const parsedMessage = executionFailedSchema.parse(message);
    await reportTerminalExecution(parsedMessage, (transaction) => handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: parsedMessage,
      database: transaction,
    }));
    acknowledgement.ack();
  },
});
const unsubscribeExecutionCancelled = await messageBus.subscribe({
  queueName: "control-plane.execution-cancelled",
  authenticate: authenticateWorkerMessage.executionReport,
  routingKey: "project.*.execution.cancelled",
  classifyError: classifyConsumerError,
  parsePayload: (payload) => executionCancelledPayloadSchema.parse(payload),
  onMessage: async (message, acknowledgement) => {
    const parsedMessage = executionCancelledSchema.parse(message);
    await reportTerminalExecution(parsedMessage, (transaction) => handleExecutionCancelled({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: parsedMessage,
      database: transaction,
    }));
    acknowledgement.ack();
  },
});
const stopDeadLetterIntake = await messageBus.consumeDeadLetters((delivery) => handleDeadLetter({
  deadLetterRepository,
  outboxService,
  executionRepository,
  jobRepository,
  jobEventRepository,
  queueLookup,
  delivery,
}));

const app = buildApp({
  projectRepository,
  queueRepository,
  jobRepository,
  executionRepository,
  outboxRepository,
  outboxService,
  workerRepository,
  messageBus,
  projectApiKeyRepository,
  deadLetterRepository,
  scheduleRepository,
  workerKeys: { signingSecret: environment.workerKeySecret, workerKeyRepository },
  auth: {
    adminToken: environment.adminToken,
    findProjectIdByApiKey: createProjectApiKeyLookup(projectApiKeyRepository),
  },
  observability: {
    metrics,
    metricsToken: environment.metricsToken,
    readinessChecks: [
      {
        name: "postgres",
        check: async () => {
          await database.query("SELECT 1");
        },
      },
      {
        name: "rabbitmq",
        check: async () => {
          if (!messageBus.isConnected()) {
            throw new Error("RabbitMQ connection is not established");
          }
        },
      },
    ],
  },
  logger: { level: environment.logLevel },
  executionCoordinator: createExecutionCoordinator({
    queueRepository,
    jobRepository,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  }),
});

app.addHook("onClose", async () => {
  await retentionSweeper?.stop();
  await dispatchRedelivery?.stop();
  await leaseReaper.stop();
  await retryCoordinator.stop();
  await scheduleCoordinator.stop();
  await schedulerCoordinator.stop();
  await outboxPublisher.stop();
  await stopDeadLetterIntake();
  await unsubscribeExecutionCancelled();
  await unsubscribeExecutionFailed();
  await unsubscribeExecutionSucceeded();
  await unsubscribeExecutionStarted();
  await unsubscribeWorkerHeartbeats();
  await unsubscribeWorkerRegistrations();
  await messageBus.close();
  await database.end();
});

process.on("warning", (warning) => {
  app.log.warn({ err: warning }, "Background task reported a warning");
});

installGracefulShutdown({
  close: () => app.close(),
  exit: (code) => process.exit(code),
  logger: {
    info: (message) => app.log.info(message),
    error: (error, message) => app.log.error(error, message),
  },
  timeoutMs: environment.shutdownTimeoutMs,
});

await app.listen({ host: "0.0.0.0", port: environment.port });
outboxPublisher.start();
schedulerCoordinator.start();
scheduleCoordinator.start();
retryCoordinator.start();
leaseReaper.start();
dispatchRedelivery?.start();
retentionSweeper?.start();
