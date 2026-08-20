import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { Job } from "../../jobs/domain/job.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import { dispatchJob, type DispatchJobResult } from "./dispatch-job.js";
import type { ExecutionRepository } from "./execution-repository.js";

export type ExecutionCoordinator = Readonly<{
  dispatchJob: (job: Job, queueName: string) => Promise<DispatchJobResult>;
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
  dispatchJob: (job, queueName) => dispatchJob({
    job,
    queueName,
    jobRepository,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  }),
});
