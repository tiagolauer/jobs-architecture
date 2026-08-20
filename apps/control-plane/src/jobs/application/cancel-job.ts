import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { ExecutionRepository } from "../../executions/application/execution-repository.js";
import { ExecutionStatus } from "../../executions/domain/execution-status.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import { createOutboxEvent } from "../../shared/outbox/domain/outbox-event.js";
import type { Job } from "../domain/job.js";
import { JobStatus } from "../domain/job-status.js";
import type { JobRepository } from "./job-repository.js";

export type CancelJobResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "JOB_NOT_FOUND" | "JOB_NOT_CANCELLABLE" }>
  | Readonly<{ ok: true; job: Job }>;

export type CancelJobInput = Readonly<{
  projectLookup: ProjectLookup;
  jobRepository: Pick<JobRepository, "findById" | "transitionStatus">;
  executionRepository?: Pick<ExecutionRepository, "findLatestByJobId">;
  outboxRepository?: OutboxRepository;
  outboxService?: OutboxService;
  projectId: string;
  jobId: string;
}>;

export const cancelJob = async ({
  projectLookup,
  jobRepository,
  executionRepository,
  outboxRepository,
  outboxService,
  projectId,
  jobId,
}: CancelJobInput): Promise<CancelJobResult> => {
  const project = await projectLookup.getById(projectId);

  if (!project) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const cancelledJob = await jobRepository.transitionStatus(
    projectId,
    jobId,
    [JobStatus.PENDING, JobStatus.SCHEDULED],
    JobStatus.CANCELLED,
  );

  if (cancelledJob) {
    return { ok: true, job: cancelledJob };
  }

  const job = await jobRepository.findById(projectId, jobId);

  if (!job) {
    return { ok: false, error: "JOB_NOT_FOUND" };
  }

  if (job.status === JobStatus.CANCELLED || job.status === JobStatus.CANCELLING) {
    return { ok: true, job };
  }

  if (job.status !== JobStatus.RUNNING || !executionRepository || !outboxRepository || !outboxService) {
    return { ok: false, error: "JOB_NOT_CANCELLABLE" };
  }

  const cancellingJob = await outboxService.transaction(async (database) => {
    const execution = await executionRepository.findLatestByJobId(job.id, database, { forUpdate: true });

    if (!execution || execution.status !== ExecutionStatus.RUNNING || !execution.workerId) {
      return undefined;
    }

    const transitionedJob = await jobRepository.transitionStatus(
      projectId,
      jobId,
      [JobStatus.RUNNING],
      JobStatus.CANCELLING,
      database,
    );

    if (!transitionedJob) {
      return undefined;
    }

    await outboxRepository.create(createOutboxEvent({
      eventType: "execution.cancel.requested",
      aggregateType: "execution",
      aggregateId: execution.id,
      projectId,
      payload: {
        messageId: `cancel:${execution.id}`,
        messageType: "execution.cancel.requested",
        version: 1,
        occurredAt: new Date().toISOString(),
        correlationId: job.id,
        payload: {
          executionId: execution.id,
          jobId: job.id,
          workerId: execution.workerId,
          reason: "user_requested",
        },
      },
    }), database);

    return transitionedJob;
  });

  if (cancellingJob) {
    return { ok: true, job: cancellingJob };
  }

  const currentJob = await jobRepository.findById(projectId, jobId);

  if (currentJob?.status === JobStatus.CANCELLING) {
    return { ok: true, job: currentJob };
  }

  return { ok: false, error: "JOB_NOT_CANCELLABLE" };
};
