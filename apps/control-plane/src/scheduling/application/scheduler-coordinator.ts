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

type SchedulerJobRepository = Pick<JobRepository, "save"> & Readonly<{
  claimDueScheduled: (now: string, database: DatabaseSession) => Promise<Job | undefined>;
}>;

export type SchedulerCoordinatorInput = Readonly<{
  jobRepository: SchedulerJobRepository;
  queueLookup: QueueLookup;
  executionRepository: ExecutionRepository;
  jobEventRepository: JobEventRepository;
  outboxRepository: OutboxRepository;
  outboxService: OutboxService;
}>;

export class SchedulerCoordinator {
  constructor(private readonly input: SchedulerCoordinatorInput) {}

  runOnce(now = new Date()): Promise<number> {
    return this.input.outboxService.transaction(async (database) => {
      const scheduledJob = await this.input.jobRepository.claimDueScheduled(now.toISOString(), database);

      if (!scheduledJob) {
        return 0;
      }

      const job = promoteDueScheduledJob(scheduledJob, now);
      const queue = await this.input.queueLookup.getById(job.projectId, job.queueId, database);

      if (!queue) {
        throw new Error(`Queue not found: ${job.queueId}`);
      }

      const dispatch = prepareExecutionDispatch({ job, queueName: queue.name });

      await this.input.jobRepository.save(dispatch.queuedJob, database);
      await this.input.executionRepository.create(dispatch.dispatchedExecution, database);
      await this.input.jobEventRepository.create(dispatch.jobEvent, database);
      await this.input.outboxRepository.create(dispatch.event, database);

      return 1;
    });
  }
}
