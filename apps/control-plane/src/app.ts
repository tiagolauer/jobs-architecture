import Fastify from "fastify";
import type { JobRepository } from "./jobs/application/job-repository.js";
import type { ExecutionCoordinator } from "./executions/application/execution-coordinator.js";
import type { ExecutionRepository } from "./executions/application/execution-repository.js";
import { registerExecutionRoutes } from "./executions/http/execution-routes.js";
import { registerJobRoutes } from "./jobs/http/job-routes.js";
import { createProjectLookup } from "./projects/application/project-lookup.js";
import type { ProjectRepository } from "./projects/application/project-repository.js";
import { registerProjectRoutes } from "./projects/http/project-routes.js";
import type { QueueRepository } from "./queues/application/queue-repository.js";
import { createQueueLookup } from "./queues/application/queue-lookup.js";
import { registerQueueRoutes } from "./queues/http/queue-routes.js";
import { registerErrorHandler } from "./shared/http/error-handler.js";
import type { OutboxRepository } from "./shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "./shared/outbox/application/outbox-service.js";
import type { MessageBus } from "@jobs-architecture/protocol";
import type { WorkerRepository } from "./workers/application/worker-repository.js";
import { registerWorkerRoutes } from "./workers/http/worker-routes.js";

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
}: BuildAppDependencies) => {
  const app = Fastify({
    ajv: {
      customOptions: {
        coerceTypes: false,
        removeAdditional: false,
      },
    },
  });

  registerErrorHandler(app);
  app.get("/health/live", async () => ({ status: "ok" }));
  registerProjectRoutes(app, projectRepository);
  const projectLookup = createProjectLookup(projectRepository);
  const queueLookup = createQueueLookup(queueRepository);
  registerQueueRoutes(app, { projectLookup, queueRepository });
  registerJobRoutes(app, {
    projectLookup,
    queueLookup,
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

  return app;
};
