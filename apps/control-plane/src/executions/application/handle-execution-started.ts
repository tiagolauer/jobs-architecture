import type { ExecutionStarted } from "@jobs-architecture/protocol";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import type { ExecutionRepository } from "./execution-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import { createExecutionCancelRequestEvent } from "./execution-cancel-request.js";
import { calculateLeaseExpiration, DEFAULT_LEASE_DURATION_MS } from "../domain/execution-lease.js";

export type HandleExecutionStartedInput = Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  jobEventRepository: JobEventRepository;
  outboxRepository: OutboxRepository;
  message: ExecutionStarted;
  database?: DatabaseSession;
  now?: () => Date;
  leaseDurationMs?: number;
}>;

export const handleExecutionStarted = async ({
  executionRepository,
  jobRepository,
  jobEventRepository,
  outboxRepository,
  message,
  database,
  now = () => new Date(),
  leaseDurationMs = DEFAULT_LEASE_DURATION_MS,
}: HandleExecutionStartedInput): Promise<void> => {
  const execution = await executionRepository.findById(
    message.payload.executionId,
    database,
    { forUpdate: true },
  );

  if (!execution) {
    throw new Error(`Execution not found: ${message.payload.executionId}`);
  }

  if (execution.jobId !== message.payload.jobId) {
    throw new Error(`Execution job mismatch: ${message.payload.executionId}`);
  }

  const job = await jobRepository.findByJobId(execution.jobId, database);

  if (!job) {
    throw new Error(`Job not found: ${execution.jobId}`);
  }

  if (execution.status === ExecutionStatus.CANCELLED) {
    await outboxRepository.create(createExecutionCancelRequestEvent({
      projectId: job.projectId,
      jobId: job.id,
      executionId: execution.id,
      workerId: message.payload.workerId,
      occurredAt: now(),
    }), database);

    return;
  }

  if (execution.status === ExecutionStatus.RUNNING && execution.workerId !== message.payload.workerId) {
    throw new Error(`Execution worker mismatch: ${execution.id}`);
  }

  if (
    execution.status === ExecutionStatus.RUNNING
    && (job.status === JobStatus.RUNNING || job.status === JobStatus.CANCELLING)
  ) {
    return;
  }

  if (execution.status !== ExecutionStatus.RUNNING) {
    await executionRepository.save({
      ...execution,
      status: transitionExecution(execution.status, ExecutionStatus.RUNNING),
      workerId: message.payload.workerId,
      startedAt: message.payload.startedAt,
      leaseExpiresAt: calculateLeaseExpiration(now(), leaseDurationMs),
    }, database);
    await jobEventRepository.create(createJobEvent({
      projectId: job.projectId,
      jobId: job.id,
      executionId: execution.id,
      type: JobEventType.EXECUTION_STARTED,
      metadata: { workerId: message.payload.workerId, attempt: execution.attempt },
      occurredAt: message.payload.startedAt,
    }), database);
  }

  if (job.status !== JobStatus.RUNNING) {
    await jobRepository.save({
      ...job,
      status: transitionJob(job.status, JobStatus.RUNNING),
    }, database);
  }
};
