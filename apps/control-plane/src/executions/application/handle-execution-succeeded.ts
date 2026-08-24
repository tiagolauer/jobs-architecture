import type { ExecutionSucceeded } from "@jobs-architecture/protocol";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import type { ExecutionRepository } from "./execution-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import { classifyTerminalExecutionEvent } from "../domain/terminal-execution-event.js";

export type HandleExecutionSucceededInput = Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  jobEventRepository: JobEventRepository;
  message: ExecutionSucceeded;
  database?: DatabaseSession;
}>;

export const handleExecutionSucceeded = async ({
  executionRepository,
  jobRepository,
  jobEventRepository,
  message,
  database,
}: HandleExecutionSucceededInput): Promise<void> => {
  const execution = await executionRepository.findById(
    message.payload.executionId,
    database,
    { forUpdate: true },
  );

  if (!execution) {
    throw new Error(`Execution not found: ${message.payload.executionId}`);
  }

  const disposition = classifyTerminalExecutionEvent({
    execution,
    requestedStatus: ExecutionStatus.SUCCEEDED,
    currentPayload: execution.result,
    incomingPayload: message.payload.result,
  });

  if (disposition === "duplicate") {
    return;
  }

  const job = await jobRepository.findByJobId(execution.jobId, database);

  if (!job) {
    throw new Error(`Job not found: ${execution.jobId}`);
  }

  if (disposition === "conflict") {
    await jobEventRepository.create(createJobEvent({
      projectId: job.projectId,
      jobId: job.id,
      executionId: execution.id,
      type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
      metadata: {
        currentStatus: execution.status,
        requestedStatus: ExecutionStatus.SUCCEEDED,
        messageId: message.messageId,
      },
      occurredAt: message.occurredAt,
    }), database);
    return;
  }

  await executionRepository.save({
    ...execution,
    status: transitionExecution(execution.status, ExecutionStatus.SUCCEEDED),
    finishedAt: message.payload.completedAt,
    result: message.payload.result,
  }, database);
  await jobEventRepository.create(createJobEvent({
    projectId: job.projectId,
    jobId: job.id,
    executionId: execution.id,
    type: JobEventType.EXECUTION_SUCCEEDED,
    metadata: { attempt: execution.attempt },
    occurredAt: message.payload.completedAt,
  }), database);

  if (job.status !== JobStatus.SUCCEEDED) {
    await jobRepository.save({
      ...job,
      status: transitionJob(job.status, JobStatus.SUCCEEDED),
    }, database);
  }
};
