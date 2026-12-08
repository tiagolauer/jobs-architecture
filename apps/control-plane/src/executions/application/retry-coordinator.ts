import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import type { ExecutionRepository } from "./execution-repository.js";
import { prepareExecutionDispatch } from "./dispatch-job.js";
import { QueueStatus } from "../../queues/domain/queue-status.js";
import { hasQueueCapacity } from "../../queues/domain/queue.js";

const DEFAULT_POLL_INTERVAL_MS = 1_000;

type RetryJobRepository = Pick<JobRepository, "claimDueRetry" | "countSlotHoldingByQueue" | "save">;

export type RetryCoordinatorInput = Readonly<{
  jobRepository: RetryJobRepository;
  queueLookup: QueueLookup;
  executionRepository: ExecutionRepository;
  jobEventRepository: JobEventRepository;
  outboxRepository: OutboxRepository;
  outboxService: OutboxService;
  pollIntervalMs?: number;
}>;

export class RetryCoordinator {
  private readonly pollIntervalMs: number;
  private interval: ReturnType<typeof setInterval> | undefined;
  private activeRun: Promise<number> | undefined;

  constructor(private readonly input: RetryCoordinatorInput) {
    this.pollIntervalMs = input.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
  }

  runOnce(now = new Date()): Promise<number> {
    return this.input.outboxService.transaction(async (database) => {
      const job = await this.input.jobRepository.claimDueRetry(now.toISOString(), database);

      if (!job) {
        return 0;
      }

      const queue = await this.input.queueLookup.getById(job.projectId, job.queueId, database, { forUpdate: true });

      if (!queue) {
        throw new Error(`Queue not found: ${job.queueId}`);
      }

      if (queue.status === QueueStatus.PAUSED) {
        return 0;
      }

      if (!hasQueueCapacity(queue, await this.input.jobRepository.countSlotHoldingByQueue(queue.id, database))) {
        return 0;
      }

      const latestExecution = await this.input.executionRepository.findLatestByJobId(job.id, database);

      if (!latestExecution) {
        throw new Error(`Execution not found for retrying job: ${job.id}`);
      }

      const dispatch = prepareExecutionDispatch({
        job,
        queueName: queue.name,
        timeoutMs: queue.timeoutMs,
        attempt: latestExecution.attempt + 1,
      });

      await this.input.jobRepository.save(dispatch.queuedJob, database);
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
