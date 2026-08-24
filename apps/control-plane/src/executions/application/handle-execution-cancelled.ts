import type { ExecutionCancelled } from "@jobs-architecture/protocol";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import { classifyTerminalExecutionEvent } from "../domain/terminal-execution-event.js";
import type { ExecutionRepository } from "./execution-repository.js";

export type HandleExecutionCancelledInput = Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  jobEventRepository: JobEventRepository;
  message: ExecutionCancelled;
  database?: DatabaseSession;
}>;

export const handleExecutionCancelled = async ({
  executionRepository,
  jobRepository,
  jobEventRepository,
  message,
  database,
}: HandleExecutionCancelledInput): Promise<void> => {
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
    requestedStatus: ExecutionStatus.CANCELLED,
    currentPayload: null,
    incomingPayload: null,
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
        requestedStatus: ExecutionStatus.CANCELLED,
        messageId: message.messageId,
      },
      occurredAt: message.occurredAt,
    }), database);
    return;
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
};
