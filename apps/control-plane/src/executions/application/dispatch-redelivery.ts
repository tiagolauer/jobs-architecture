import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import type { Execution } from "../domain/execution.js";
import { createExecutionRequestedEvent } from "./execution-request.js";

const DEFAULT_POLL_INTERVAL_MS = 1_000;
const BATCH_LIMIT = 100;

export type StaleDispatchSource = Readonly<{
  claimStaleDispatch(staleBefore: string, now: string, database: DatabaseSession): Promise<Execution | undefined>;
}>;

export type DispatchRedeliveryInput = Readonly<{
  executionRepository: StaleDispatchSource;
  jobRepository: Pick<JobRepository, "findByJobId">;
  jobEventRepository: JobEventRepository;
  queueLookup: QueueLookup;
  outboxRepository: OutboxRepository;
  outboxService: OutboxService;
  redeliveryIntervalMs: number;
  pollIntervalMs?: number;
  clock?: () => Date;
}>;

export class DispatchRedelivery {
  private readonly pollIntervalMs: number;
  private readonly clock: () => Date;
  private interval: ReturnType<typeof setInterval> | undefined;
  private activeRun: Promise<number> | undefined;

  constructor(private readonly input: DispatchRedeliveryInput) {
    this.pollIntervalMs = input.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.clock = input.clock ?? (() => new Date());
  }

  runOnce(): Promise<number> {
    const now = this.clock();
    const staleBefore = new Date(now.getTime() - this.input.redeliveryIntervalMs).toISOString();

    return this.input.outboxService.transaction(async (database) => {
      const execution = await this.input.executionRepository.claimStaleDispatch(
        staleBefore,
        now.toISOString(),
        database,
      );

      if (!execution) {
        return 0;
      }

      const job = await this.input.jobRepository.findByJobId(execution.jobId, database);

      if (!job) {
        throw new Error(`Job not found: ${execution.jobId}`);
      }

      const queue = await this.input.queueLookup.getById(job.projectId, job.queueId, database);

      if (!queue) {
        throw new Error(`Queue not found: ${job.queueId}`);
      }

      await this.input.outboxRepository.create(createExecutionRequestedEvent({
        job,
        execution,
        queueName: queue.name,
        timeoutMs: queue.timeoutMs,
        messageId: `${execution.id}:redelivery:${now.getTime()}`,
        occurredAt: now,
      }), database);
      await this.input.jobEventRepository.create(createJobEvent({
        projectId: job.projectId,
        jobId: job.id,
        executionId: execution.id,
        type: JobEventType.EXECUTION_REDELIVERED,
        metadata: { attempt: execution.attempt },
        occurredAt: now.toISOString(),
      }), database);

      return 1;
    });
  }

  async runBatch(): Promise<number> {
    let redelivered = 0;

    while (redelivered < BATCH_LIMIT && await this.runOnce() > 0) {
      redelivered += 1;
    }

    return redelivered;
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

    const run = this.runBatch();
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
