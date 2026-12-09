import Fastify, { type FastifyServerOptions } from "fastify";
import { registerAuthHook, type AuthConfig } from "./auth/http/auth-hook.js";
import type { DeadLetterRepository } from "./dead-letters/application/dead-letter-repository.js";
import { registerDeadLetterRoutes, type DeadLetterRoutesDependencies } from "./dead-letters/http/dead-letter-routes.js";
import type { JobRepository } from "./jobs/application/job-repository.js";
import type { ExecutionCoordinator } from "./executions/application/execution-coordinator.js";
import type { ExecutionRepository } from "./executions/application/execution-repository.js";
import { registerExecutionRoutes } from "./executions/http/execution-routes.js";
import { registerJobRoutes } from "./jobs/http/job-routes.js";
import { createProjectLookup } from "./projects/application/project-lookup.js";
import type { ProjectApiKeyRepository } from "./projects/application/project-api-key-repository.js";
import type { ProjectRepository } from "./projects/application/project-repository.js";
import { registerObservabilityRoutes, type ObservabilityConfig } from "./observability/http/observability-routes.js";
import { registerProjectRoutes } from "./projects/http/project-routes.js";
import type { QueueRepository } from "./queues/application/queue-repository.js";
import { createQueueLookup } from "./queues/application/queue-lookup.js";
import { registerQueueRoutes } from "./queues/http/queue-routes.js";
import { registerErrorHandler } from "./shared/http/error-handler.js";
import type { OutboxRepository } from "./shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "./shared/outbox/application/outbox-service.js";
import type { MessageBus } from "@jobs-architecture/protocol";
import type { ScheduleRepository } from "./schedules/application/schedule-repository.js";
import { registerScheduleRoutes } from "./schedules/http/schedule-routes.js";
import type { WorkerRepository } from "./workers/application/worker-repository.js";
import { registerWorkerRoutes } from "./workers/http/worker-routes.js";
import { registerWorkerKeyRoutes, type WorkerKeyRoutesDependencies } from "./workers/http/worker-key-routes.js";

type BuildAppDependencies = Readonly<{
  projectRepository: ProjectRepository;
  queueRepository: QueueRepository;
  jobRepository: JobRepository;
  executionRepository?: ExecutionRepository;
  executionCoordinator?: ExecutionCoordinator;
  outboxRepository?: OutboxRepository;
  outboxService?: OutboxService;
  workerRepository?: WorkerRepository;
  messageBus?: MessageBus;
  projectApiKeyRepository?: ProjectApiKeyRepository;
  deadLetterRepository?: DeadLetterRepository;
  republishDeadLetter?: DeadLetterRoutesDependencies["republishDeadLetter"];
  scheduleRepository?: ScheduleRepository;
  workerKeys?: Omit<WorkerKeyRoutesDependencies, "projectLookup">;
  auth?: AuthConfig;
  observability?: ObservabilityConfig;
  logger?: FastifyServerOptions["logger"];
}>;

export const buildApp = ({
  projectRepository,
  queueRepository,
  jobRepository,
  executionRepository,
  executionCoordinator,
  outboxRepository,
  outboxService,
  workerRepository,
  messageBus,
  projectApiKeyRepository,
  deadLetterRepository,
  republishDeadLetter,
  scheduleRepository,
  workerKeys,
  auth,
  observability = {},
  logger = false,
}: BuildAppDependencies) => {
  const app = Fastify({
    logger,
    ajv: {
      customOptions: {
        coerceTypes: false,
        removeAdditional: false,
      },
    },
  });

  registerErrorHandler(app);

  if (auth) {
    registerAuthHook(app, auth);
  }

  app.get("/health/live", { logLevel: "warn" }, async () => ({ status: "ok" }));
  registerObservabilityRoutes(app, observability);
  registerProjectRoutes(app, { projectRepository, projectApiKeyRepository });
  const projectLookup = createProjectLookup(projectRepository);
  const queueLookup = createQueueLookup(queueRepository);
  registerQueueRoutes(app, { projectLookup, queueRepository });
  registerJobRoutes(app, {
    projectLookup,
    queueLookup,
    listQueues: (projectId) => queueRepository.listByProject(projectId),
    jobRepository,
    executionRepository,
    outboxRepository,
    outboxService,
    executionCoordinator: executionCoordinator ?? {
      dispatchJob: async () => {
        throw new Error("Execution coordinator is required");
      },
    },
  });
  if (executionRepository) {
    registerExecutionRoutes(app, { projectLookup, jobRepository, executionRepository });
  }
  if (workerRepository && messageBus) {
    registerWorkerRoutes(app, { projectLookup, workerRepository, messageBus });
  }
  if (workerKeys) {
    registerWorkerKeyRoutes(app, { projectLookup, ...workerKeys });
  }
  if (deadLetterRepository) {
    registerDeadLetterRoutes(app, { deadLetterRepository, republishDeadLetter });
  }
  if (scheduleRepository) {
    registerScheduleRoutes(app, {
      projectLookup,
      queueLookup,
      listQueues: (projectId) => queueRepository.listByProject(projectId),
      scheduleRepository,
    });
  }

  return app;
};
