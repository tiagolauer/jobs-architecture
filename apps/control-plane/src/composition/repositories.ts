import { PostgresDeadLetterRepository } from "../dead-letters/infrastructure/postgres-dead-letter-repository.js";
import { PostgresExecutionRepository } from "../executions/infrastructure/postgres-execution-repository.js";
import { PostgresJobEventRepository } from "../jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../jobs/infrastructure/postgres-job-repository.js";
import { createProjectLookup } from "../projects/application/project-lookup.js";
import { PostgresProjectApiKeyRepository } from "../projects/infrastructure/postgres-project-api-key-repository.js";
import { PostgresProjectRepository } from "../projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../queues/application/queue-lookup.js";
import { PostgresQueueRepository } from "../queues/infrastructure/postgres-queue-repository.js";
import { PostgresScheduleRepository } from "../schedules/infrastructure/postgres-schedule-repository.js";
import type { Database } from "../shared/database/types.js";
import { PostgresOutboxRepository } from "../shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../shared/outbox/infrastructure/postgres-outbox-service.js";
import { PostgresWorkerKeyRepository } from "../workers/infrastructure/postgres-worker-key-repository.js";
import { PostgresWorkerRepository } from "../workers/infrastructure/postgres-worker-repository.js";

export const createRepositories = (database: Database) => {
  const projectRepository = new PostgresProjectRepository(database);
  const queueRepository = new PostgresQueueRepository(database);

  return {
    projectRepository,
    projectApiKeyRepository: new PostgresProjectApiKeyRepository(database),
    queueRepository,
    jobRepository: new PostgresJobRepository(database),
    jobEventRepository: new PostgresJobEventRepository(database),
    executionRepository: new PostgresExecutionRepository(database),
    workerRepository: new PostgresWorkerRepository(database),
    workerKeyRepository: new PostgresWorkerKeyRepository(database),
    outboxRepository: new PostgresOutboxRepository(database),
    outboxService: new PostgresOutboxService(database),
    deadLetterRepository: new PostgresDeadLetterRepository(database),
    scheduleRepository: new PostgresScheduleRepository(database),
    projectLookup: createProjectLookup(projectRepository),
    queueLookup: createQueueLookup(queueRepository),
  } as const;
};

export type ControlPlaneRepositories = ReturnType<typeof createRepositories>;
