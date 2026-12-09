import type { ExecutionCancelled } from "@jobs-architecture/protocol";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import { ExecutionNotFoundError } from "../domain/errors.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { describeExecutionOutcome, type ExecutionOutcome } from "../domain/execution-outcome.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import { classifyTerminalExecutionEvent } from "../domain/terminal-execution-event.js";
import type { ExecutionRepository } from "./execution-repository.js";
import { recordTerminalExecutionConflict } from "./record-terminal-execution-conflict.js";

export type HandleExecutionCancelledInput = Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  jobEventRepository: JobEventRepository;
  message: ExecutionCancelled;
  database?: DatabaseSession;
  now?: () => Date;
}>;

export const handleExecutionCancelled = async ({
  executionRepository,
  jobRepository,
  jobEventRepository,
  message,
  database,
  now = () => new Date(),
}: HandleExecutionCancelledInput): Promise<ExecutionOutcome | undefined> => {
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
    requestedStatus: ExecutionStatus.CANCELLED,
    currentPayload: null,
    incomingPayload: null,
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
      requestedStatus: ExecutionStatus.CANCELLED,
      messageId: message.messageId,
      originalOccurredAt: message.occurredAt,
      processedAt: now(),
      database,
    });
    return undefined;
  }

  await executionRepository.save({
    ...execution,
    status: transitionExecution(execution.status, ExecutionStatus.CANCELLED),
    finishedAt: message.payload.completedAt,
  }, database);

  if (job.status !== JobStatus.CANCELLED) {
    await jobRepository.save({
      ...job,
      status: transitionJob(job.status, JobStatus.CANCELLED),
    }, database);
  }

  return describeExecutionOutcome(execution, job, ExecutionStatus.CANCELLED, message.payload.completedAt);
};
