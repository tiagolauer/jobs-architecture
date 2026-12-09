import type { ExecutionFailed } from "@jobs-architecture/protocol";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import { ExecutionNotFoundError } from "../domain/errors.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { describeExecutionOutcome, type ExecutionOutcome } from "../domain/execution-outcome.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import type { ExecutionRepository } from "./execution-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { RandomSource } from "../../jobs/domain/retry-policy.js";
import { classifyTerminalExecutionEvent } from "../domain/terminal-execution-event.js";
import { applyJobRetryDecision } from "./apply-job-retry-decision.js";
import { recordTerminalExecutionConflict } from "./record-terminal-execution-conflict.js";

export type HandleExecutionFailedInput = Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  jobEventRepository: JobEventRepository;
  queueLookup: QueueLookup;
  message: ExecutionFailed;
  database?: DatabaseSession;
  now?: () => Date;
  random?: RandomSource;
}>;

export const handleExecutionFailed = async ({
  executionRepository,
  jobRepository,
  jobEventRepository,
  queueLookup,
  message,
  database,
  now = () => new Date(),
  random,
}: HandleExecutionFailedInput): Promise<ExecutionOutcome | undefined> => {
  const requestedStatus = message.payload.error.type === "ExecutionTimeoutError"
    ? ExecutionStatus.TIMED_OUT
    : ExecutionStatus.FAILED;
  const execution = await executionRepository.findById(
    message.payload.executionId,
    database,
    { forUpdate: true },
  );

  if (!execution) {
    throw new ExecutionNotFoundError(message.payload.executionId);
  }

  const disposition = classifyTerminalExecutionEvent({
    execution,
    requestedStatus,
    currentPayload: execution.error,
    incomingPayload: message.payload.error,
  });

  if (disposition === "duplicate") {
    return undefined;
  }

  const job = await jobRepository.findByJobId(execution.jobId, database);

  if (!job) {
    throw new Error(`Job not found: ${execution.jobId}`);
  }

  if (disposition === "conflict") {
    await recordTerminalExecutionConflict({
      jobEventRepository,
      projectId: job.projectId,
      jobId: job.id,
      executionId: execution.id,
      currentStatus: execution.status,
      requestedStatus,
      messageId: message.messageId,
      originalOccurredAt: message.occurredAt,
      processedAt: now(),
      database,
    });
    return undefined;
  }

  await executionRepository.save({
    ...execution,
    status: transitionExecution(execution.status, requestedStatus),
    finishedAt: message.payload.completedAt,
    error: message.payload.error,
  }, database);
  await jobEventRepository.create(createJobEvent({
    projectId: job.projectId,
    jobId: job.id,
    executionId: execution.id,
    type: JobEventType.EXECUTION_FAILED,
    metadata: { attempt: execution.attempt, error: message.payload.error },
    occurredAt: message.payload.completedAt,
  }), database);

  const retryEvent = await applyJobRetryDecision({
    job,
    attempt: execution.attempt,
    executionId: execution.id,
    retryable: message.payload.error.retryable,
    jobRepository,
    queueLookup,
    database,
    now: now(),
    random,
  });
  await jobEventRepository.create(retryEvent, database);

  return describeExecutionOutcome(execution, job, requestedStatus, message.payload.completedAt);
};
