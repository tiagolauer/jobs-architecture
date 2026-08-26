import type { FastifyInstance } from "fastify";
import type { MessageBus } from "@jobs-architecture/protocol";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { sendError } from "../../shared/http/error-handler.js";
import { isResourceId } from "../../shared/ids/id.js";
import { drainWorker } from "../application/drain-worker.js";
import type { WorkerRepository } from "../application/worker-repository.js";

type WorkerParams = Readonly<{
  projectId: string;
  workerId: string;
}>;

export const registerWorkerRoutes = (
  app: FastifyInstance,
  dependencies: Readonly<{
    projectLookup: ProjectLookup;
    workerRepository: WorkerRepository;
    messageBus: MessageBus;
  }>,
): void => {
  app.post<{ Params: WorkerParams }>(
    "/api/v1/projects/:projectId/workers/:workerId/drain",
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      if (!isResourceId(request.params.workerId, "wrk")) {
        return sendError(request, reply, 404, "WORKER_NOT_FOUND");
      }

      const result = await drainWorker({
        ...dependencies,
        projectId: request.params.projectId,
        workerId: request.params.workerId,
      });
      if (!result.ok) {
        return sendError(request, reply, 404, result.error);
      }

      return reply.code(202).send({ id: result.workerId });
    },
  );
};
