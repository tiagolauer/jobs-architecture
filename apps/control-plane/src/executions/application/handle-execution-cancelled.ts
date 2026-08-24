import type { ExecutionCancelled } from "@jobs-architecture/protocol";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import { isDuplicateTerminalExecutionEvent } from "../domain/terminal-execution-event.js";
import type { ExecutionRepository } from "./execution-repository.js";

export type HandleExecutionCancelledInput = Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  message: ExecutionCancelled;
  database?: DatabaseSession;
}>;

export const handleExecutionCancelled = async ({
  executionRepository,
  jobRepository,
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

  if (isDuplicateTerminalExecutionEvent({
    execution,
    requestedStatus: ExecutionStatus.CANCELLED,
    currentPayload: null,
    incomingPayload: null,
  })) {
    return;
  }

  const job = await jobRepository.findByJobId(execution.jobId, database);

  if (!job) {
    throw new Error(`Job not found: ${execution.jobId}`);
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
