import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { createExecutionCancelRequestEvent } from "../../executions/application/execution-cancel-request.js";
import type { ExecutionRepository } from "../../executions/application/execution-repository.js";
import type { Execution } from "../../executions/domain/execution.js";
import { transitionExecution } from "../../executions/domain/execution-state-machine.js";
import { ExecutionStatus } from "../../executions/domain/execution-status.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import type { Job } from "../domain/job.js";
import { JobStatus } from "../domain/job-status.js";
import type { JobRepository } from "./job-repository.js";

export type CancelJobResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "JOB_NOT_FOUND" | "JOB_NOT_CANCELLABLE" }>
  | Readonly<{ ok: true; job: Job }>;

type CancelJobRepository = Pick<JobRepository, "findById" | "transitionStatus">;
type CancelExecutionRepository = Pick<ExecutionRepository, "findLatestByJobId" | "save">;

export type CancelJobInput = Readonly<{
  projectLookup: ProjectLookup;
  jobRepository: CancelJobRepository;
  executionRepository?: CancelExecutionRepository;
  outboxRepository?: OutboxRepository;
  outboxService?: OutboxService;
  projectId: string;
  jobId: string;
  now?: () => Date;
}>;

type DispatchedCancellation = Readonly<{
  job: Job;
  execution: Execution;
  jobRepository: CancelJobRepository;
  executionRepository: CancelExecutionRepository;
  outboxRepository: OutboxRepository;
  database: DatabaseSession;
  now: Date;
}>;

const cancelBeforeStart = async ({
  job,
  execution,
  jobRepository,
  executionRepository,
  database,
  now,
}: DispatchedCancellation): Promise<Job | undefined> => {
  const cancelledJob = await jobRepository.transitionStatus(
    job.projectId,
    job.id,
    [JobStatus.QUEUED],
    JobStatus.CANCELLED,
    database,
  );

  if (!cancelledJob) {
    return undefined;
  }

  await executionRepository.save({
    ...execution,
    status: transitionExecution(execution.status, ExecutionStatus.CANCELLED),
    finishedAt: now.toISOString(),
  }, database);

  return cancelledJob;
};

const requestRunningCancellation = async ({
  job,
  execution,
  jobRepository,
  outboxRepository,
  database,
  now,
}: DispatchedCancellation): Promise<Job | undefined> => {
  if (!execution.workerId) {
    return undefined;
  }

  const cancellingJob = await jobRepository.transitionStatus(
    job.projectId,
    job.id,
    [JobStatus.RUNNING],
    JobStatus.CANCELLING,
    database,
  );

  if (!cancellingJob) {
    return undefined;
  }

  await outboxRepository.create(createExecutionCancelRequestEvent({
    projectId: job.projectId,
    jobId: job.id,
    executionId: execution.id,
    workerId: execution.workerId,
    occurredAt: now,
  }), database);

  return cancellingJob;
};

const cancelDispatched = async (cancellation: DispatchedCancellation): Promise<Job | undefined> => {
  if (cancellation.execution.status === ExecutionStatus.DISPATCHED) {
    return cancelBeforeStart(cancellation);
  }

  if (cancellation.execution.status === ExecutionStatus.RUNNING) {
    return requestRunningCancellation(cancellation);
  }

  return undefined;
};

const NOT_DISPATCHED_JOB_STATUSES: readonly JobStatus[] = [JobStatus.PENDING, JobStatus.SCHEDULED, JobStatus.RETRYING];
const DISPATCHED_JOB_STATUSES: readonly JobStatus[] = [JobStatus.QUEUED, JobStatus.RUNNING];
const CANCELLATION_OUTCOME_STATUSES: readonly JobStatus[] = [JobStatus.CANCELLED, JobStatus.CANCELLING];

export const cancelJob = async ({
  projectLookup,
  jobRepository,
  executionRepository,
  outboxRepository,
  outboxService,
  projectId,
  jobId,
  now = () => new Date(),
}: CancelJobInput): Promise<CancelJobResult> => {
  const project = await projectLookup.getById(projectId);

  if (!project) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const cancelledJob = await jobRepository.transitionStatus(
    projectId,
    jobId,
    NOT_DISPATCHED_JOB_STATUSES,
    JobStatus.CANCELLED,
  );

  if (cancelledJob) {
    return { ok: true, job: cancelledJob };
  }

  const job = await jobRepository.findById(projectId, jobId);

  if (!job) {
    return { ok: false, error: "JOB_NOT_FOUND" };
  }

  if (CANCELLATION_OUTCOME_STATUSES.includes(job.status)) {
    return { ok: true, job };
  }

  if (!DISPATCHED_JOB_STATUSES.includes(job.status) || !executionRepository || !outboxRepository || !outboxService) {
    return { ok: false, error: "JOB_NOT_CANCELLABLE" };
  }

  const transitionedJob = await outboxService.transaction(async (database) => {
    const execution = await executionRepository.findLatestByJobId(job.id, database, { forUpdate: true });

    return execution
      ? cancelDispatched({
        job,
        execution,
        jobRepository,
        executionRepository,
        outboxRepository,
        database,
        now: now(),
      })
      : undefined;
  });

  if (transitionedJob) {
    return { ok: true, job: transitionedJob };
  }

  const currentJob = await jobRepository.findById(projectId, jobId);

  return currentJob && CANCELLATION_OUTCOME_STATUSES.includes(currentJob.status)
    ? { ok: true, job: currentJob }
    : { ok: false, error: "JOB_NOT_CANCELLABLE" };
};
