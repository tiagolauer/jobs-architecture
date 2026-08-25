import { prepareExecutionDispatch } from "../../executions/application/dispatch-job.js";
import type { ExecutionRepository } from "../../executions/application/execution-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { Job } from "../../jobs/domain/job.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import { promoteDueScheduledJob } from "../domain/scheduling-policy.js";
import { QueueStatus } from "../../queues/domain/queue-status.js";

const DEFAULT_POLL_INTERVAL_MS = 1_000;
const DEFAULT_BATCH_SIZE = 100;

type SchedulerJobRepository = Pick<JobRepository, "transitionStatus"> & Readonly<{
  claimDueScheduled: (now: string, database: DatabaseSession) => Promise<Job | undefined>;
}>;

export type SchedulerCoordinatorInput = Readonly<{
  jobRepository: SchedulerJobRepository;
  queueLookup: QueueLookup;
  executionRepository: ExecutionRepository;
  jobEventRepository: JobEventRepository;
  outboxRepository: OutboxRepository;
  outboxService: OutboxService;
  pollIntervalMs?: number;
  batchSize?: number;
  onCycle?: (processed: number) => void;
}>;

export class SchedulerCoordinator {
  private readonly pollIntervalMs: number;
  private readonly batchSize: number;
  private interval: ReturnType<typeof setInterval> | undefined;
  private activeRun: Promise<number> | undefined;

  constructor(private readonly input: SchedulerCoordinatorInput) {
    this.pollIntervalMs = input.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.batchSize = input.batchSize ?? DEFAULT_BATCH_SIZE;
  }

  runOnce(now = new Date()): Promise<number> {
    return this.input.outboxService.transaction(async (database) => {
      const scheduledJob = await this.input.jobRepository.claimDueScheduled(now.toISOString(), database);

      if (!scheduledJob) {
        return 0;
      }

      const job = promoteDueScheduledJob(scheduledJob, now);
      const queue = await this.input.queueLookup.getById(job.projectId, job.queueId, database, { forUpdate: true });

      if (!queue) {
        throw new Error(`Queue not found: ${job.queueId}`);
      }

      if (queue.status === QueueStatus.PAUSED) {
        return 0;
      }

      const dispatch = prepareExecutionDispatch({ job, queueName: queue.name, timeoutMs: queue.timeoutMs });

      const queuedJob = await this.input.jobRepository.transitionStatus(
        scheduledJob.projectId,
        scheduledJob.id,
        [scheduledJob.status],
        dispatch.queuedJob.status,
        database,
      );

      if (!queuedJob) {
        return 0;
      }

      await this.input.executionRepository.create(dispatch.dispatchedExecution, database);
      await this.input.jobEventRepository.create(dispatch.jobEvent, database);
      await this.input.outboxRepository.create(dispatch.event, database);

      return 1;
    });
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

  private async runCycle(): Promise<number> {
    let processed = 0;

    while (processed < this.batchSize) {
      const result = await this.runOnce();

      if (result === 0) {
        break;
      }

      processed += result;
    }

    this.input.onCycle?.(processed);

    return processed;
  }

  private scheduleRun(): void {
    if (this.activeRun) {
      return;
    }

    const run = this.runCycle().catch((error: unknown) => {
      process.emitWarning(error instanceof Error ? error : new Error(String(error)));

      return 0;
    });
    this.activeRun = run;
    void run.finally(() => {
      if (this.activeRun === run) {
        this.activeRun = undefined;
      }
    });
  }
}
