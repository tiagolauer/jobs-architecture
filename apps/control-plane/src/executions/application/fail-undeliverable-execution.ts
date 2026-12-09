import { DeadLetterReason } from "@jobs-architecture/protocol";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { DeadLetterDelivery } from "../../shared/messaging/dead-letter-delivery.js";
import type { ExecutionError } from "../domain/execution.js";
import {
  describeExecutionOutcome,
  ExecutionFinishSource,
  type ExecutionOutcome,
} from "../domain/execution-outcome.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import { applyJobRetryDecision } from "./apply-job-retry-decision.js";
import type { ExecutionRepository } from "./execution-repository.js";

export const UNDELIVERABLE_EXECUTION_ERROR_TYPE = "UndeliverableExecutionError";

const EXECUTION_REQUESTED_MESSAGE_TYPE = "execution.requested";

export type UndeliverableExecutionRequest = Readonly<{
  executionId: string;
  attempt: number | undefined;
}>;

export type FailUndeliverableExecutionInput = UndeliverableExecutionRequest & Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  jobEventRepository: JobEventRepository;
  queueLookup: QueueLookup;
  database?: DatabaseSession;
  now?: () => Date;
}>;

const readPayload = (content: Buffer): object | undefined => {
  let decoded: unknown;

  try {
    decoded = JSON.parse(content.toString());
  } catch (error) {
    if (error instanceof SyntaxError) {
      return undefined;
    }

    throw error;
  }

  if (typeof decoded !== "object" || decoded === null || !("payload" in decoded)) {
    return undefined;
  }

  return typeof decoded.payload === "object" && decoded.payload !== null ? decoded.payload : undefined;
};

export const readUndeliverableExecutionRequest = (
  delivery: DeadLetterDelivery,
): UndeliverableExecutionRequest | undefined => {
  if (
    delivery.messageType !== EXECUTION_REQUESTED_MESSAGE_TYPE ||
    delivery.reason !== DeadLetterReason.INVALID_MESSAGE
  ) {
    return undefined;
  }

  const payload = readPayload(delivery.content);

  if (!payload || !("executionId" in payload) || typeof payload.executionId !== "string") {
    return undefined;
  }

  return {
    executionId: payload.executionId,
    attempt: "attempt" in payload && typeof payload.attempt === "number" ? payload.attempt : undefined,
  };
};

export const failUndeliverableExecution = async ({
  executionRepository,
  jobRepository,
  jobEventRepository,
  queueLookup,
  executionId,
  attempt,
  database,
  now = () => new Date(),
}: FailUndeliverableExecutionInput): Promise<ExecutionOutcome | undefined> => {
  const execution = await executionRepository.findById(executionId, database, { forUpdate: true });

  if (
    !execution ||
    execution.status !== ExecutionStatus.DISPATCHED ||
    (attempt !== undefined && attempt !== execution.attempt)
  ) {
    return undefined;
  }

  const job = await jobRepository.findByJobId(execution.jobId, database);

  if (!job || job.status !== JobStatus.QUEUED) {
    return undefined;
  }

  const failedAt = now();
  const error: ExecutionError = {
    type: UNDELIVERABLE_EXECUTION_ERROR_TYPE,
    message: "A worker could not read the execution request and dead-lettered it",
    retryable: false,
  };

  await executionRepository.save({
    ...execution,
    status: transitionExecution(execution.status, ExecutionStatus.FAILED),
    finishedAt: failedAt.toISOString(),
    error,
  }, database);
  await jobEventRepository.create(createJobEvent({
    projectId: job.projectId,
    jobId: job.id,
    executionId: execution.id,
    type: JobEventType.EXECUTION_FAILED,
    metadata: { attempt: execution.attempt, error },
    occurredAt: failedAt.toISOString(),
  }), database);

  const deadEvent = await applyJobRetryDecision({
    job,
    attempt: execution.attempt,
    executionId: execution.id,
    retryable: false,
    jobRepository,
    queueLookup,
    database,
    now: failedAt,
  });
  await jobEventRepository.create(deadEvent, database);

  return describeExecutionOutcome(
    execution,
    job,
    ExecutionStatus.FAILED,
    failedAt.toISOString(),
    ExecutionFinishSource.UNDELIVERABLE,
  );
};
