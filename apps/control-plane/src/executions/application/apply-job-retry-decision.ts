import type { JobRepository } from "../../jobs/application/job-repository.js";
import { createJobEvent, JobEventType, type JobEvent } from "../../jobs/domain/job-event.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import type { Job } from "../../jobs/domain/job.js";
import {
  applyRetryJitter,
  calculateRetryDelay,
  MAX_RETRY_DELAY_MS,
  shouldRetry,
  type RandomSource,
} from "../../jobs/domain/retry-policy.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export type ApplyJobRetryDecisionInput = Readonly<{
  job: Job;
  attempt: number;
  executionId: string;
  retryable: boolean;
  jobRepository: JobRepository;
  queueLookup: QueueLookup;
  database?: DatabaseSession;
  now: Date;
  random?: RandomSource;
}>;

export const applyJobRetryDecision = async ({
  job,
  attempt,
  executionId,
  retryable,
  jobRepository,
  queueLookup,
  database,
  now,
  random = Math.random,
}: ApplyJobRetryDecisionInput): Promise<JobEvent> => {
  if (!retryable) {
    await jobRepository.save({
      ...job,
      status: transitionJob(job.status, JobStatus.DEAD),
      nextAttemptAt: null,
    }, database);
    return createJobEvent({
      projectId: job.projectId,
      jobId: job.id,
      executionId,
      type: JobEventType.JOB_DEAD,
      metadata: { attempt },
      occurredAt: now.toISOString(),
    });
  }

  const queue = await queueLookup.getById(job.projectId, job.queueId, database);

  if (!queue) {
    throw new Error(`Queue not found: ${job.queueId}`);
  }

  const policy = {
    maxAttempts: job.options.maxAttempts ?? queue.maxAttempts,
    strategy: queue.retryPolicy.strategy,
    baseDelayMs: queue.retryPolicy.baseDelayMs,
    maxDelayMs: MAX_RETRY_DELAY_MS,
  } as const;
  const retry = shouldRetry(policy, attempt);
  const nextAttemptAt = retry
    ? new Date(now.getTime() + applyRetryJitter(calculateRetryDelay(policy, attempt), random)).toISOString()
    : null;

  await jobRepository.save({
    ...job,
    status: transitionJob(job.status, retry ? JobStatus.RETRYING : JobStatus.DEAD),
    nextAttemptAt,
  }, database);

  return createJobEvent({
    projectId: job.projectId,
    jobId: job.id,
    executionId,
    type: retry ? JobEventType.RETRY_SCHEDULED : JobEventType.JOB_DEAD,
    metadata: retry ? { attempt, nextAttemptAt } : { attempt },
    occurredAt: now.toISOString(),
  });
};
