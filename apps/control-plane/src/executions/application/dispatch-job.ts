import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import { assertExecutionTimeoutMs } from "../../shared/execution-timeout.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { Job } from "../../jobs/domain/job.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import { createOutboxEvent } from "../../shared/outbox/domain/outbox-event.js";
import { createExecution } from "../domain/execution.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import type { ExecutionRepository } from "./execution-repository.js";
import type { QueueRepository } from "../../queues/application/queue-repository.js";
import { QueueStatus } from "../../queues/domain/queue-status.js";
import { hasQueueCapacity, type Queue } from "../../queues/domain/queue.js";

export const DISPATCH_DEFERRALS = ["QUEUE_PAUSED", "QUEUE_AT_CAPACITY", "QUEUE_BACKLOGGED"] as const;

export type DispatchDeferral = (typeof DISPATCH_DEFERRALS)[number];

export const isDispatchDeferral = (error: string): error is DispatchDeferral =>
  DISPATCH_DEFERRALS.some((deferral) => deferral === error);

export type DispatchJobInput = Readonly<{
  job: Job;
  queueRepository: QueueRepository;
  jobRepository: JobRepository;
  executionRepository: ExecutionRepository;
  jobEventRepository: JobEventRepository;
  outboxRepository: OutboxRepository;
  outboxService: OutboxService;
}>;

export type DispatchJobResult =
  | Readonly<{ ok: false; error: DispatchDeferral | "JOB_STATE_CHANGED"; job: Job }>
  | Readonly<{ ok: true; executionId: string; job: Job }>;

export type PrepareExecutionDispatchInput = Readonly<{
  job: Job;
  queueName: string;
  timeoutMs: number;
  attempt?: number;
}>;

export const prepareExecutionDispatch = ({
  job,
  queueName,
  timeoutMs,
  attempt = 1,
}: PrepareExecutionDispatchInput) => {
  const executionTimeoutMs = job.options.timeoutMs ?? timeoutMs;
  assertExecutionTimeoutMs(executionTimeoutMs);
  const execution = createExecution({ jobId: job.id, attempt });
  const queuedJob = {
    ...job,
    status: transitionJob(job.status, JobStatus.QUEUED),
    nextAttemptAt: null,
  } as const;
  const dispatchedExecution = {
    ...execution,
    status: transitionExecution(execution.status, ExecutionStatus.DISPATCHED),
  } as const;
  const event = createOutboxEvent({
    eventType: "execution.requested",
    aggregateType: "execution",
    aggregateId: execution.id,
    projectId: job.projectId,
    payload: {
      messageId: execution.id,
      messageType: "execution.requested",
      version: 1,
      occurredAt: new Date().toISOString(),
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        jobId: job.id,
        jobType: job.type,
        queue: queueName,
        attempt: execution.attempt,
        timeoutMs: executionTimeoutMs,
        leaseId: execution.leaseId,
        fencingToken: execution.fencingToken,
        payload: job.payload,
      },
    },
  });
  const jobEvent = createJobEvent({
    projectId: job.projectId,
    jobId: job.id,
    executionId: execution.id,
    type: JobEventType.JOB_QUEUED,
    metadata: { attempt: execution.attempt },
    occurredAt: execution.createdAt,
  });

  return { execution, queuedJob, dispatchedExecution, event, jobEvent } as const;
};

const findDispatchDeferral = async (
  queue: Queue,
  job: Job,
  jobRepository: JobRepository,
  database: DatabaseSession,
): Promise<DispatchDeferral | undefined> => {
  if (queue.status === QueueStatus.PAUSED) {
    return "QUEUE_PAUSED";
  }

  if (!hasQueueCapacity(queue, await jobRepository.countSlotHoldingByQueue(queue.id, database))) {
    return "QUEUE_AT_CAPACITY";
  }

  if (await jobRepository.hasPendingAhead(job, database)) {
    return "QUEUE_BACKLOGGED";
  }

  return undefined;
};

export const dispatchJob = async ({
  job,
  queueRepository,
  jobRepository,
  executionRepository,
  jobEventRepository,
  outboxRepository,
  outboxService,
}: DispatchJobInput): Promise<DispatchJobResult> => {
  return outboxService.transaction(async (database) => {
    const queue = await queueRepository.findByIdAndProjectId(job.queueId, job.projectId, database, { forUpdate: true });

    if (!queue) {
      throw new Error(`Queue not found during dispatch: ${job.queueId}`);
    }

    const persistedJob = await jobRepository.findByJobId(job.id, database);

    if (!persistedJob || persistedJob.projectId !== job.projectId) {
      throw new Error(`Job not found during dispatch: ${job.id}`);
    }

    if (persistedJob.status !== job.status) {
      return { ok: false, error: "JOB_STATE_CHANGED", job: persistedJob };
    }

    const deferral = await findDispatchDeferral(queue, job, jobRepository, database);

    if (deferral) {
      return { ok: false, error: deferral, job: persistedJob };
    }

    const { execution, queuedJob, dispatchedExecution, event, jobEvent } = prepareExecutionDispatch({
      job,
      queueName: queue.name,
      timeoutMs: queue.timeoutMs,
    });
    const transitionedJob = await jobRepository.transitionStatus(
      job.projectId,
      job.id,
      [job.status],
      queuedJob.status,
      database,
    );

    if (!transitionedJob) {
      const currentJob = await jobRepository.findByJobId(job.id, database);

      if (!currentJob || currentJob.projectId !== job.projectId) {
        throw new Error(`Job not found after dispatch transition refusal: ${job.id}`);
      }

      return { ok: false, error: "JOB_STATE_CHANGED", job: currentJob };
    }

    await executionRepository.create(dispatchedExecution, database);
    await jobEventRepository.create(jobEvent, database);
    await outboxRepository.create(event, database);

    return { ok: true, executionId: execution.id, job: transitionedJob };
  });
};
