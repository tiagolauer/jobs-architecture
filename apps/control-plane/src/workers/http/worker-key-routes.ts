import type { FastifyInstance } from "fastify";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { sendError } from "../../shared/http/error-handler.js";
import { isResourceId } from "../../shared/ids/id.js";
import { getWorkerKeyStatus, issueWorkerKey } from "../application/manage-worker-key.js";
import type { WorkerKeyRepository } from "../application/worker-key-repository.js";

type ProjectParams = Readonly<{ projectId: string }>;

export type WorkerKeyRoutesDependencies = Readonly<{
  projectLookup: ProjectLookup;
  workerKeyRepository: WorkerKeyRepository;
  signingSecret: string | undefined;
}>;

const WORKER_KEY_PATH = "/api/v1/projects/:projectId/worker-key";

export const registerWorkerKeyRoutes = (
  app: FastifyInstance,
  dependencies: WorkerKeyRoutesDependencies,
): void => {
  app.post<{ Params: ProjectParams }>(WORKER_KEY_PATH, async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    const result = await issueWorkerKey({ ...dependencies, projectId: request.params.projectId });

    if (!result.ok) {
      return sendError(request, reply, result.error === "PROJECT_NOT_FOUND" ? 404 : 409, result.error);
    }

    return reply.code(201).send({
      workerKey: result.workerKey,
      version: result.version,
      rotatedAt: result.rotatedAt,
    });
  });

  app.get<{ Params: ProjectParams }>(WORKER_KEY_PATH, async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    const result = await getWorkerKeyStatus({ ...dependencies, projectId: request.params.projectId });

    return result.ok
      ? { configured: result.configured, required: result.required, version: result.version }
      : sendError(request, reply, 404, result.error);
  });
};
