import { ExecutionStartDecision, type ExecutionStarted } from "@jobs-architecture/protocol";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import type { ExecutionRepository } from "./execution-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import { calculateLeaseExpiration, DEFAULT_LEASE_DURATION_MS } from "../domain/execution-lease.js";
import { decideExecutionStart } from "../domain/execution-start-decision.js";

export const INCOMPATIBLE_PROTOCOL_REASON = "incompatible_protocol";

export type HandleExecutionStartedInput = Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  jobEventRepository: JobEventRepository;
  message: ExecutionStarted;
  database?: DatabaseSession;
  now?: () => Date;
  leaseDurationMs?: number;
  isWorkerCompatible?: WorkerCompatibilityCheck;
}>;

export type WorkerCompatibilityCheck = (
  projectId: string,
  workerId: string,
  database?: DatabaseSession,
) => Promise<boolean>;

const ANY_WORKER_IS_COMPATIBLE: WorkerCompatibilityCheck = async () => true;

export const handleExecutionStarted = async ({
  executionRepository,
  jobRepository,
  jobEventRepository,
  message,
  database,
  now = () => new Date(),
  leaseDurationMs = DEFAULT_LEASE_DURATION_MS,
  isWorkerCompatible = ANY_WORKER_IS_COMPATIBLE,
}: HandleExecutionStartedInput): Promise<ExecutionStartDecision> => {
  const execution = await executionRepository.findById(
    message.payload.executionId,
    database,
    { forUpdate: true },
  );
  const job = execution ? await jobRepository.findByJobId(execution.jobId, database) : undefined;
  const workerSpeaksCurrentProtocol = await isWorkerCompatible(
    message.payload.projectId,
    message.payload.workerId,
    database,
  );
  const decision = decideExecutionStart({
    execution,
    jobProjectId: job?.projectId,
    claim: message.payload,
    workerSpeaksCurrentProtocol,
  });

  if (decision === ExecutionStartDecision.REJECTED || !execution || !job) {
    if (execution && job && job.projectId === message.payload.projectId && execution.jobId === message.payload.jobId) {
      await jobEventRepository.create(createJobEvent({
        projectId: job.projectId,
        jobId: job.id,
        executionId: execution.id,
        type: JobEventType.EXECUTION_START_REJECTED,
        metadata: {
          workerId: message.payload.workerId,
          attempt: execution.attempt,
          executionStatus: execution.status,
          ...(workerSpeaksCurrentProtocol ? {} : { reason: INCOMPATIBLE_PROTOCOL_REASON }),
        },
        occurredAt: now().toISOString(),
      }), database);
    }

    return ExecutionStartDecision.REJECTED;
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

  if (job.status !== JobStatus.RUNNING && job.status !== JobStatus.CANCELLING) {
    await jobRepository.save({
      ...job,
      status: transitionJob(job.status, JobStatus.RUNNING),
    }, database);
  }

  return decision;
};
