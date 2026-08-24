import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { Job } from "../../jobs/domain/job.js";
import type { Queue } from "../../queues/domain/queue.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import { dispatchJob, type DispatchJobResult } from "./dispatch-job.js";
import type { ExecutionRepository } from "./execution-repository.js";

export type ExecutionCoordinator = Readonly<{
  dispatchJob: (job: Job, queue: Pick<Queue, "name" | "timeoutMs">) => Promise<DispatchJobResult>;
}>;

export type CreateExecutionCoordinatorInput = Readonly<{
  jobRepository: JobRepository;
  executionRepository: ExecutionRepository;
  jobEventRepository: JobEventRepository;
  outboxRepository: OutboxRepository;
  outboxService: OutboxService;
}>;

export const createExecutionCoordinator = ({
  jobRepository,
  executionRepository,
  jobEventRepository,
  outboxRepository,
  outboxService,
}: CreateExecutionCoordinatorInput): ExecutionCoordinator => ({
  dispatchJob: (job, queue) => dispatchJob({
    job,
    queueName: queue.name,
    timeoutMs: queue.timeoutMs,
    jobRepository,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  }),
});
