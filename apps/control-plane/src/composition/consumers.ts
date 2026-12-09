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
} from "@jobs-architecture/protocol";
import { classifyConsumerError } from "../consumer-error-classification.js";
import { handleDeadLetter } from "../dead-letters/application/handle-dead-letter.js";
import { handleExecutionCancelled } from "../executions/application/handle-execution-cancelled.js";
import { handleExecutionFailed } from "../executions/application/handle-execution-failed.js";
import {
  handleExecutionStarted,
  type WorkerCompatibilityCheck,
} from "../executions/application/handle-execution-started.js";
import { handleExecutionSucceeded } from "../executions/application/handle-execution-succeeded.js";
import { publishExecutionStartDecision } from "../executions/application/publish-execution-start-decision.js";
import type { ExecutionOutcome } from "../executions/domain/execution-outcome.js";
import type { PrometheusMetrics } from "../observability/infrastructure/prometheus-metrics.js";
import type { Database, DatabaseSession } from "../shared/database/types.js";
import { processInboxMessage } from "../shared/inbox/process-inbox-message.js";
import type { RabbitMqMessageBus } from "../shared/messaging/rabbitmq-message-bus.js";
import { createWorkerMessageAuthenticator } from "../workers/application/authenticate-worker-message.js";
import { handleWorkerHeartbeat } from "../workers/application/handle-worker-heartbeat.js";
import { handleWorkerRegistered } from "../workers/application/handle-worker-registered.js";
import { speaksCurrentProtocol } from "../workers/domain/worker.js";
import type { ControlPlaneRepositories } from "./repositories.js";

export type Unsubscribe = () => Promise<void>;

export type ConsumerDependencies = Readonly<{
  database: Database;
  messageBus: RabbitMqMessageBus;
  repositories: ControlPlaneRepositories;
  metrics: PrometheusMetrics;
  workerKeySecret: string | undefined;
  previousWorkerKeySecret: string | undefined;
  leaseDurationMs: number | undefined;
}>;

type InboxMessage = Readonly<{ messageId: string; messageType: string }>;

const MILLISECONDS_PER_SECOND = 1_000;

export const subscribeConsumers = async ({
  database,
  messageBus,
  repositories,
  metrics,
  workerKeySecret,
  previousWorkerKeySecret,
  leaseDurationMs,
}: ConsumerDependencies): Promise<readonly Unsubscribe[]> => {
  const {
    projectLookup,
    queueLookup,
    jobRepository,
    jobEventRepository,
    executionRepository,
    workerRepository,
    workerKeyRepository,
    deadLetterRepository,
    outboxService,
  } = repositories;
  const processOnce = (message: InboxMessage, handler: (transaction: DatabaseSession) => Promise<unknown>) =>
    processInboxMessage({ database, messageId: message.messageId, messageType: message.messageType, handler });
  const reportTerminalExecution = async (
    message: InboxMessage,
    handle: (transaction: DatabaseSession) => Promise<ExecutionOutcome | undefined>,
  ): Promise<void> => {
    const outcomes: ExecutionOutcome[] = [];

    await processOnce(message, async (transaction) => {
      const outcome = await handle(transaction);

      if (outcome) {
        outcomes.push(outcome);
      }
    });
    outcomes.forEach((outcome) => metrics.observeExecutionFinished(outcome));
  };
  const authenticateWorkerMessage = createWorkerMessageAuthenticator({
    signingSecret: workerKeySecret,
    previousSigningSecret: previousWorkerKeySecret,
    workerKeyRepository,
    belongsToAnotherProject: async (executionId, projectId) => {
      const execution = await executionRepository.findById(executionId);
      const job = execution ? await jobRepository.findByJobId(execution.jobId) : undefined;

      return job !== undefined && job.projectId !== projectId;
    },
  });

  const isWorkerCompatible: WorkerCompatibilityCheck = async (projectId, workerId, database) => {
    const worker = await workerRepository.findById(projectId, workerId, database);

    return worker === undefined || speaksCurrentProtocol(worker);
  };

  return [
    await messageBus.subscribe({
      queueName: "control-plane.worker-registrations",
      routingKey: "project.*.worker.registered",
      authenticate: authenticateWorkerMessage.workerIdentity,
      parsePayload: (payload) => workerRegisteredPayloadSchema.parse(payload),
      onMessage: async (message, acknowledgement) => {
        const parsedMessage = workerRegisteredSchema.parse(message);
        await processOnce(parsedMessage, (transaction) => handleWorkerRegistered({
          projectLookup,
          workerRepository,
          message: parsedMessage,
          database: transaction,
        }));
        acknowledgement.ack();
      },
    }),
    await messageBus.subscribe({
      queueName: "control-plane.worker-heartbeats",
      routingKey: "project.*.worker.heartbeat",
      authenticate: authenticateWorkerMessage.workerIdentity,
      parsePayload: (payload) => workerHeartbeatPayloadSchema.parse(payload),
      onMessage: async (message, acknowledgement) => {
        const parsedMessage = workerHeartbeatSchema.parse(message);
        await processOnce(parsedMessage, (transaction) => handleWorkerHeartbeat({
          workerRepository,
          executionRepository,
          message: parsedMessage,
          database: transaction,
          leaseDurationMs,
        }));
        acknowledgement.ack();
      },
    }),
    await messageBus.subscribe({
      queueName: "control-plane.execution-started",
      routingKey: "project.*.execution.started",
      authenticate: authenticateWorkerMessage.executionReport,
      classifyError: classifyConsumerError,
      parsePayload: (payload) => executionStartedPayloadSchema.parse(payload),
      onMessage: async (message, acknowledgement) => {
        const parsedMessage = executionStartedSchema.parse(message);
        const receivedAt = performance.now();
        await processOnce(parsedMessage, (transaction) => handleExecutionStarted({
          executionRepository,
          jobRepository,
          jobEventRepository,
          message: parsedMessage,
          database: transaction,
          leaseDurationMs,
          isWorkerCompatible,
        }));
        const decision = await publishExecutionStartDecision({
          executionRepository,
          jobRepository,
          messageBus,
          message: parsedMessage,
          isWorkerCompatible,
        });
        metrics.observeStartDecision({
          decision,
          durationSeconds: (performance.now() - receivedAt) / MILLISECONDS_PER_SECOND,
        });
        acknowledgement.ack();
      },
    }),
    await messageBus.subscribe({
      queueName: "control-plane.execution-succeeded",
      routingKey: "project.*.execution.succeeded",
      authenticate: authenticateWorkerMessage.executionReport,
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
    }),
    await messageBus.subscribe({
      queueName: "control-plane.execution-failed",
      routingKey: "project.*.execution.failed",
      authenticate: authenticateWorkerMessage.executionReport,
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
    }),
    await messageBus.subscribe({
      queueName: "control-plane.execution-cancelled",
      routingKey: "project.*.execution.cancelled",
      authenticate: authenticateWorkerMessage.executionReport,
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
    }),
    await messageBus.consumeDeadLetters(async (delivery) => {
      const outcome = await handleDeadLetter({
        deadLetterRepository,
        outboxService,
        executionRepository,
        jobRepository,
        jobEventRepository,
        queueLookup,
        delivery,
      });

      if (outcome) {
        metrics.observeExecutionFinished(outcome);
      }
    }),
  ];
};
