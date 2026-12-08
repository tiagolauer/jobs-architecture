import type { FastifyInstance } from "fastify";
import type { MessageBus } from "@jobs-architecture/protocol";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { sendError } from "../../shared/http/error-handler.js";
import { isResourceId } from "../../shared/ids/id.js";
import { pageSizeQuerySchema, parsePageSize } from "../../shared/http/pagination.js";
import { drainWorker } from "../application/drain-worker.js";
import { getWorker } from "../application/get-worker.js";
import { listWorkers } from "../application/list-workers.js";
import type { WorkerRepository } from "../application/worker-repository.js";
import { getWorkerStatus, speaksCurrentProtocol, WorkerStatus, type Worker } from "../domain/worker.js";

type WorkerParams = Readonly<{
  projectId: string;
  workerId: string;
}>;

type ListWorkersQuery = Readonly<{
  status?: WorkerStatus;
  limit?: string;
}>;

const listWorkersQuerySchema = {
  type: "object",
  additionalProperties: false,
  properties: {
    status: { type: "string", enum: Object.values(WorkerStatus) },
    limit: pageSizeQuerySchema,
  },
};

const toResponse = (worker: Worker, now: Date) => ({
  id: worker.id,
  name: worker.name,
  queues: worker.queues,
  capabilities: worker.capabilities,
  runtimeVersion: worker.runtimeVersion,
  protocolRevision: worker.protocolRevision,
  protocolCompatible: speaksCurrentProtocol(worker),
  registeredAt: worker.registeredAt,
  lastHeartbeat: worker.lastHeartbeat,
  status: getWorkerStatus(worker, now),
});

export const registerWorkerRoutes = (
  app: FastifyInstance,
  dependencies: Readonly<{
    projectLookup: ProjectLookup;
    workerRepository: WorkerRepository;
    messageBus: MessageBus;
  }>,
): void => {
  app.get<{ Params: Pick<WorkerParams, "projectId">; Querystring: ListWorkersQuery }>(
    "/api/v1/projects/:projectId/workers",
    { schema: { querystring: listWorkersQuerySchema } },
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      const pageSize = parsePageSize(request.query.limit);

      if (!pageSize.ok) {
        return sendError(request, reply, 400, "VALIDATION_ERROR");
      }

      const now = new Date();
      const result = await listWorkers({
        projectLookup: dependencies.projectLookup,
        workerRepository: dependencies.workerRepository,
        projectId: request.params.projectId,
        status: request.query.status,
        limit: pageSize.limit,
        now,
      });

      if (!result.ok) {
        return sendError(request, reply, 404, result.error);
      }

      return { items: result.workers.map((worker) => toResponse(worker, now)) };
    },
  );

  app.get<{ Params: WorkerParams }>(
    "/api/v1/projects/:projectId/workers/:workerId",
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      if (!isResourceId(request.params.workerId, "wrk")) {
        return sendError(request, reply, 404, "WORKER_NOT_FOUND");
      }

      const result = await getWorker({
        projectLookup: dependencies.projectLookup,
        workerRepository: dependencies.workerRepository,
        projectId: request.params.projectId,
        workerId: request.params.workerId,
      });

      if (!result.ok) {
        return sendError(request, reply, 404, result.error);
      }

      return toResponse(result.worker, new Date());
    },
  );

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
