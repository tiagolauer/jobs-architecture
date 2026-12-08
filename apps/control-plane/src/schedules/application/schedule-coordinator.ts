import type { JobRepository } from "../../jobs/application/job-repository.js";
import { hashJobRequest } from "../../jobs/application/job-request-hash.js";
import { createJob } from "../../jobs/domain/job.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import { nextRunAfter, scheduleRunIdempotencyKey, type Schedule } from "../domain/schedule.js";
import type { ScheduleRepository } from "./schedule-repository.js";

const DEFAULT_POLL_INTERVAL_MS = 5_000;
const DEFAULT_BATCH_SIZE = 100;

export type ScheduleCoordinatorInput = Readonly<{
  scheduleRepository: Pick<ScheduleRepository, "findDue" | "advance">;
  jobRepository: Pick<JobRepository, "createIdempotently">;
  queueLookup: QueueLookup;
  pollIntervalMs?: number;
  batchSize?: number;
  clock?: () => Date;
}>;

export class ScheduleCoordinator {
  private readonly pollIntervalMs: number;
  private readonly batchSize: number;
  private readonly clock: () => Date;
  private interval: ReturnType<typeof setInterval> | undefined;
  private activeRun: Promise<number | undefined> | undefined;

  constructor(private readonly input: ScheduleCoordinatorInput) {
    this.pollIntervalMs = input.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.batchSize = input.batchSize ?? DEFAULT_BATCH_SIZE;
    this.clock = input.clock ?? (() => new Date());
  }

  async runOnce(): Promise<number> {
    const now = this.clock();
    const due = await this.input.scheduleRepository.findDue(now.toISOString(), this.batchSize);
    let fired = 0;

    for (const schedule of due) {
      fired += await this.fire(schedule, now) ? 1 : 0;
    }

    return fired;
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

  private async fire(schedule: Schedule, now: Date): Promise<boolean> {
    const queue = await this.input.queueLookup.getById(schedule.projectId, schedule.queueId);
    const nextRun = nextRunAfter(schedule.cron, now);

    if (!queue) {
      throw new Error(`Queue not found for schedule ${schedule.id}: ${schedule.queueId}`);
    }

    if (!nextRun.ok) {
      throw new Error(`Stored schedule ${schedule.id} has an invalid cron expression`);
    }

    const job = createJob({
      projectId: schedule.projectId,
      queueId: schedule.queueId,
      type: schedule.jobType,
      payload: schedule.payload,
      options: schedule.options,
    });
    const created = await this.input.jobRepository.createIdempotently(job, {
      projectId: schedule.projectId,
      key: scheduleRunIdempotencyKey(schedule),
      requestHash: hashJobRequest({
        type: schedule.jobType,
        queue: queue.name,
        payload: schedule.payload,
        options: schedule.options,
      }),
      createdAt: job.createdAt,
    });

    if (!created.ok) {
      throw new Error(`Schedule ${schedule.id} could not create its job: ${created.error}`);
    }

    await this.input.scheduleRepository.advance({
      scheduleId: schedule.id,
      expectedNextRunAt: schedule.nextRunAt,
      nextRunAt: nextRun.nextRunAt,
      lastRunAt: now.toISOString(),
    });

    return created.created;
  }

  private scheduleRun(): void {
    if (this.activeRun) {
      return;
    }

    const run = this.runOnce().catch((error: unknown) => {
      process.emitWarning(error instanceof Error ? error : new Error(String(error)));

      return undefined;
    });
    this.activeRun = run;
    void run.finally(() => {
      if (this.activeRun === run) {
        this.activeRun = undefined;
      }
    });
  }
}
