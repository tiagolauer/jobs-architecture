import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";
import type { RandomSource } from "../../jobs/domain/retry-policy.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import {
  describeExecutionOutcome,
  ExecutionFinishSource,
  type ExecutionOutcome,
} from "../domain/execution-outcome.js";
import { transitionExecution } from "../domain/execution-state-machine.js";
import { ExecutionStatus } from "../domain/execution-status.js";
import { applyJobRetryDecision } from "./apply-job-retry-decision.js";
import type { ExecutionRepository } from "./execution-repository.js";

const DEFAULT_POLL_INTERVAL_MS = 1_000;

export type LeaseReaperInput = Readonly<{
  executionRepository: ExecutionRepository;
  jobRepository: JobRepository;
  jobEventRepository: JobEventRepository;
  queueLookup: QueueLookup;
  outboxService: OutboxService;
  pollIntervalMs?: number;
  clock?: () => Date;
  random?: RandomSource;
  onExecutionFinished?: (outcome: ExecutionOutcome) => void;
}>;

export class LeaseReaper {
  private readonly pollIntervalMs: number;
  private readonly clock: () => Date;
  private interval: ReturnType<typeof setInterval> | undefined;
  private activeRun: Promise<number> | undefined;

  constructor(private readonly input: LeaseReaperInput) {
    this.pollIntervalMs = input.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.clock = input.clock ?? (() => new Date());
  }

  async runOnce(): Promise<number> {
    const now = this.clock();
    const outcomes: ExecutionOutcome[] = [];
    const abandoned = await this.input.outboxService.transaction(async (database) => {
      const execution = await this.input.executionRepository.claimExpiredLease(now.toISOString(), database);

      if (!execution) {
        return 0;
      }

      const job = await this.input.jobRepository.findByJobId(execution.jobId, database);

      if (!job) {
        throw new Error(`Job not found: ${execution.jobId}`);
      }

      outcomes.push(describeExecutionOutcome(
        execution,
        job,
        ExecutionStatus.ABANDONED,
        execution.leaseExpiresAt ?? now.toISOString(),
        ExecutionFinishSource.LEASE_EXPIRED,
      ));
      await this.input.executionRepository.save({
        ...execution,
        status: transitionExecution(execution.status, ExecutionStatus.ABANDONED),
      }, database);
      await this.input.jobEventRepository.create(createJobEvent({
        projectId: job.projectId,
        jobId: job.id,
        executionId: execution.id,
        type: JobEventType.EXECUTION_ABANDONED,
        metadata: { attempt: execution.attempt, workerId: execution.workerId },
        occurredAt: execution.leaseExpiresAt ?? now.toISOString(),
      }), database);

      if (job.status === JobStatus.CANCELLING) {
        await this.input.jobRepository.save({
          ...job,
          status: transitionJob(job.status, JobStatus.CANCELLED),
          nextAttemptAt: null,
        }, database);

        return 1;
      }

      const retryEvent = await applyJobRetryDecision({
        job,
        attempt: execution.attempt,
        executionId: execution.id,
        retryable: true,
        jobRepository: this.input.jobRepository,
        queueLookup: this.input.queueLookup,
        database,
        now,
        random: this.input.random,
      });
      await this.input.jobEventRepository.create(retryEvent, database);

      return 1;
    });

    outcomes.forEach((outcome) => this.input.onExecutionFinished?.(outcome));

    return abandoned;
  }

  start(): void {
    if (this.interval) {
      return;
    }

    this.scheduleRun();
    this.interval = setInterval(() => this.scheduleRun(), this.pollIntervalMs);
  }

  async stop(): Promise<void> {
    if (this.interval) {
      clearInterval(this.interval);
      this.interval = undefined;
    }

    await this.activeRun;
  }

  private scheduleRun(): void {
    if (this.activeRun) {
      return;
    }

    const run = this.runOnce();
    this.activeRun = run;
    void run.catch((error: unknown) => {
      process.emitWarning(error instanceof Error ? error : new Error(String(error)));
    }).finally(() => {
      if (this.activeRun === run) {
        this.activeRun = undefined;
      }
    });
  }
}
