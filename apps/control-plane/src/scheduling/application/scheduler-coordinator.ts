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
import { hasQueueCapacity, type Queue } from "../../queues/domain/queue.js";

const DEFAULT_POLL_INTERVAL_MS = 1_000;
const DEFAULT_BATCH_SIZE = 100;

type SchedulerJobRepository = Pick<
  JobRepository,
  "claimPendingForActiveQueue" | "countSlotHoldingByQueue" | "findPendingQueueCandidate" | "transitionStatus"
> & Readonly<{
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
  private preferPending = true;
  private wakeRequested = false;

  constructor(private readonly input: SchedulerCoordinatorInput) {
    this.pollIntervalMs = input.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.batchSize = input.batchSize ?? DEFAULT_BATCH_SIZE;
  }

  runOnce(now = new Date()): Promise<number> {
    const preferPending = this.preferPending;
    this.preferPending = !preferPending;

    return this.input.outboxService.transaction(async (database) => {
      const dispatched = preferPending
        ? await this.dispatchPending(database) || await this.dispatchScheduled(now, database)
        : await this.dispatchScheduled(now, database) || await this.dispatchPending(database);

      return dispatched ? 1 : 0;
    });
  }

  private async dispatchPending(database: DatabaseSession): Promise<boolean> {
    const candidate = await this.input.jobRepository.findPendingQueueCandidate(database);

    if (!candidate) {
      return false;
    }

    const queue = await this.getActiveQueue(candidate, database);

    if (!queue || !await this.hasCapacity(queue, database)) {
      return false;
    }

    const job = await this.input.jobRepository.claimPendingForActiveQueue(candidate.queueId, database);

    return job ? this.persistDispatch(job, job, queue, database) : false;
  }

  private async dispatchScheduled(now: Date, database: DatabaseSession): Promise<boolean> {
    const claimedJob = await this.input.jobRepository.claimDueScheduled(now.toISOString(), database);

    if (!claimedJob) {
      return false;
    }

    const queue = await this.getActiveQueue(claimedJob, database);

    if (!queue) {
      return false;
    }

    const dueJob = promoteDueScheduledJob(claimedJob, now);

    return await this.hasCapacity(queue, database)
      ? this.persistDispatch(claimedJob, dueJob, queue, database)
      : this.parkAsPending(claimedJob, dueJob, database);
  }

  private async hasCapacity(queue: Queue, database: DatabaseSession): Promise<boolean> {
    return hasQueueCapacity(queue, await this.input.jobRepository.countSlotHoldingByQueue(queue.id, database));
  }

  private async parkAsPending(claimedJob: Job, dueJob: Job, database: DatabaseSession): Promise<boolean> {
    const pendingJob = await this.input.jobRepository.transitionStatus(
      claimedJob.projectId,
      claimedJob.id,
      [claimedJob.status],
      dueJob.status,
      database,
    );

    return pendingJob !== undefined;
  }

  private async getActiveQueue(job: Pick<Job, "projectId" | "queueId">, database: DatabaseSession): Promise<Queue | undefined> {
    const queue = await this.input.queueLookup.getById(job.projectId, job.queueId, database, { forUpdate: true });

    if (!queue) {
      throw new Error(`Queue not found: ${job.queueId}`);
    }

    return queue.status === QueueStatus.ACTIVE ? queue : undefined;
  }

  private async persistDispatch(
    claimedJob: Job,
    job: Job,
    queue: Queue,
    database: DatabaseSession,
  ): Promise<boolean> {
    const dispatch = prepareExecutionDispatch({ job, queueName: queue.name, timeoutMs: queue.timeoutMs });
    const queuedJob = await this.input.jobRepository.transitionStatus(
      claimedJob.projectId,
      claimedJob.id,
      [claimedJob.status],
      dispatch.queuedJob.status,
      database,
    );

    if (!queuedJob) {
      return false;
    }

    await this.input.executionRepository.create(dispatch.dispatchedExecution, database);
    await this.input.jobEventRepository.create(dispatch.jobEvent, database);
    await this.input.outboxRepository.create(dispatch.event, database);

    return true;
  }

  start(): void {
    if (this.interval) {
      return;
    }

    this.scheduleRun();
    this.interval = setInterval(() => this.scheduleRun(), this.pollIntervalMs);
  }

  wake(): void {
    if (!this.interval) {
      return;
    }

    if (this.activeRun) {
      this.wakeRequested = true;
      return;
    }

    this.scheduleRun();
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

      if (this.wakeRequested) {
        this.wakeRequested = false;
        this.wake();
      }
    });
  }
}
