import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { Job } from "../../jobs/domain/job.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import { dispatchJob, type DispatchJobResult } from "./dispatch-job.js";
import type { ExecutionRepository } from "./execution-repository.js";
import type { QueueRepository } from "../../queues/application/queue-repository.js";

export type ExecutionCoordinator = Readonly<{
  dispatchJob: (job: Job) => Promise<DispatchJobResult>;
}>;

export type CreateExecutionCoordinatorInput = Readonly<{
  jobRepository: JobRepository;
  executionRepository: ExecutionRepository;
  jobEventRepository: JobEventRepository;
  outboxRepository: OutboxRepository;
  outboxService: OutboxService;
  queueRepository: QueueRepository;
}>;

export const createExecutionCoordinator = ({
  jobRepository,
  executionRepository,
  jobEventRepository,
  outboxRepository,
  outboxService,
  queueRepository,
}: CreateExecutionCoordinatorInput): ExecutionCoordinator => ({
  dispatchJob: (job) => dispatchJob({
    job,
    queueRepository,
    jobRepository,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  }),
});
