import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { ExecutionCoordinator } from "../../executions/application/execution-coordinator.js";
import { isDispatchDeferral } from "../../executions/application/dispatch-job.js";
import { createJob, type CreateJobInput, type Job } from "../domain/job.js";
import { JobStatus } from "../domain/job-status.js";
import type { JobRepository } from "./job-repository.js";
import { hashJobRequest } from "./job-request-hash.js";

type ProjectNotFoundError = Readonly<{
  ok: false;
  error: "PROJECT_NOT_FOUND";
}>;

type QueueNotFoundError = Readonly<{
  ok: false;
  error: "QUEUE_NOT_FOUND";
}>;

type IdempotencyKeyConflictError = Readonly<{
  ok: false;
  error: "IDEMPOTENCY_KEY_CONFLICT";
}>;

type JobNotDispatchableError = Readonly<{
  ok: false;
  error: "JOB_NOT_DISPATCHABLE";
}>;

type DispatchIfPendingResult = JobNotDispatchableError | Readonly<{ ok: true; job: Job }>;

const ALREADY_DISPATCHED_JOB_STATUSES: readonly JobStatus[] = [
  JobStatus.QUEUED,
  JobStatus.RUNNING,
  JobStatus.CANCELLING,
  JobStatus.RETRYING,
  JobStatus.SUCCEEDED,
  JobStatus.FAILED,
  JobStatus.DEAD,
];

export type SubmitJobResult =
  | ProjectNotFoundError
  | QueueNotFoundError
  | IdempotencyKeyConflictError
  | JobNotDispatchableError
  | Readonly<{ ok: true; job: Job; queueName: string }>;

export type SubmitJobInput = Readonly<{
  projectLookup: ProjectLookup;
  queueLookup: QueueLookup;
  jobRepository: JobRepository;
  executionCoordinator: ExecutionCoordinator;
  idempotencyKey?: string;
  job: Omit<CreateJobInput, "queueId"> & Readonly<{ queueName: string }>;
}>;

const dispatchIfPending = async (
  job: Job,
  executionCoordinator: ExecutionCoordinator,
): Promise<DispatchIfPendingResult> => {
  if (job.status !== JobStatus.PENDING) {
    return { ok: true, job };
  }

  const dispatch = await executionCoordinator.dispatchJob(job);

  if (dispatch.ok) {
    return { ok: true, job: dispatch.job };
  }

  if (isDispatchDeferral(dispatch.error) && dispatch.job.status === JobStatus.PENDING) {
    return { ok: true, job: dispatch.job };
  }

  if (ALREADY_DISPATCHED_JOB_STATUSES.includes(dispatch.job.status)) {
    return { ok: true, job: dispatch.job };
  }

  return { ok: false, error: "JOB_NOT_DISPATCHABLE" };
};

export const submitJob = async ({
  projectLookup,
  queueLookup,
  jobRepository,
  executionCoordinator,
  idempotencyKey,
  job: jobInput,
}: SubmitJobInput): Promise<SubmitJobResult> => {
  const project = await projectLookup.getById(jobInput.projectId);

  if (!project) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const queue = await queueLookup.getByName(jobInput.projectId, jobInput.queueName);

  if (!queue) {
    return { ok: false, error: "QUEUE_NOT_FOUND" };
  }

  const job = createJob({ ...jobInput, queueId: queue.id });

  if (idempotencyKey) {
    const result = await jobRepository.createIdempotently(job, {
      projectId: job.projectId,
      key: idempotencyKey,
      requestHash: hashJobRequest({
        type: job.type,
        queue: queue.name,
        payload: job.payload,
        options: job.options,
        scheduledAt: job.scheduledAt,
      }),
      createdAt: job.createdAt,
    });

    if (!result.ok) {
      return result;
    }

    if (!result.created) {
      return { ok: true, job: result.job, queueName: queue.name };
    }

    const dispatched = await dispatchIfPending(result.job, executionCoordinator);

    return dispatched.ok
      ? { ok: true, job: dispatched.job, queueName: queue.name }
      : dispatched;
  }

  await jobRepository.create(job);
  const dispatched = await dispatchIfPending(job, executionCoordinator);

  return dispatched.ok
    ? { ok: true, job: dispatched.job, queueName: queue.name }
    : dispatched;
};
