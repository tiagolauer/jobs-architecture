import type { FastifyInstance } from "fastify";
import { MAX_EXECUTION_TIMEOUT_MS } from "../../shared/execution-timeout.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { isResourceId } from "../../shared/ids/id.js";
import { sendError } from "../../shared/http/error-handler.js";
import { createQueue } from "../application/create-queue.js";
import { getQueue } from "../application/get-queue.js";
import { listQueues } from "../application/list-queues.js";
import { pauseQueue } from "../application/pause-queue.js";
import { resumeQueue } from "../application/resume-queue.js";
import { updateQueue } from "../application/update-queue.js";
import type { QueueRepository } from "../application/queue-repository.js";
import type { QueueSettingsPatch } from "../domain/queue.js";
import type { RetryStrategy } from "../domain/retry-policy.js";

type QueueParams = Readonly<{
  projectId: string;
  queueId?: string;
}>;

type CreateQueueBody = Readonly<{
  name: string;
  concurrency: number;
  maxAttempts: number;
  timeoutMs: number;
  retryPolicy: Readonly<{
    strategy: RetryStrategy;
    baseDelayMs: number;
  }>;
  enabled: boolean;
}>;

type RegisterQueueRoutesDependencies = Readonly<{
  projectLookup: ProjectLookup;
  queueRepository: QueueRepository;
}>;

const queueBodySchema = {
  type: "object",
  required: ["name", "concurrency", "maxAttempts", "timeoutMs", "retryPolicy", "enabled"],
  additionalProperties: false,
  properties: {
    name: { type: "string", minLength: 1 },
    concurrency: { type: "integer", minimum: 1 },
    maxAttempts: { type: "integer", minimum: 1 },
    timeoutMs: { type: "integer", minimum: 1, maximum: MAX_EXECUTION_TIMEOUT_MS },
    retryPolicy: {
      type: "object",
      required: ["strategy", "baseDelayMs"],
      additionalProperties: false,
      properties: {
        strategy: { type: "string", enum: ["fixed", "exponential"] },
        baseDelayMs: { type: "integer", minimum: 0 },
      },
    },
    enabled: { type: "boolean" },
  },
};

const queueSettingsBodySchema = {
  type: "object",
  additionalProperties: false,
  minProperties: 1,
  properties: {
    concurrency: queueBodySchema.properties.concurrency,
    maxAttempts: queueBodySchema.properties.maxAttempts,
    timeoutMs: queueBodySchema.properties.timeoutMs,
    retryPolicy: queueBodySchema.properties.retryPolicy,
  },
};

export const registerQueueRoutes = (
  app: FastifyInstance,
  { projectLookup, queueRepository }: RegisterQueueRoutesDependencies,
): void => {
  app.post<{ Params: QueueParams; Body: CreateQueueBody }>(
    "/api/v1/projects/:projectId/queues",
    { schema: { body: queueBodySchema } },
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      const result = await createQueue({
        projectLookup,
        queueRepository,
        queue: { projectId: request.params.projectId, ...request.body },
      });

      if (!result.ok) {
        return sendError(request, reply, result.error === "PROJECT_NOT_FOUND" ? 404 : 409, result.error);
      }

      return reply.code(201).send(result.queue);
    },
  );

  app.get<{ Params: QueueParams }>("/api/v1/projects/:projectId/queues", async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    const result = await listQueues({ projectLookup, queueRepository, projectId: request.params.projectId });

    if (!result.ok) {
      return sendError(request, reply, 404, result.error);
    }

    return { items: result.queues };
  });

  app.get<{ Params: QueueParams }>("/api/v1/projects/:projectId/queues/:queueId", async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    if (!request.params.queueId || !isResourceId(request.params.queueId, "que")) {
      return sendError(request, reply, 404, "QUEUE_NOT_FOUND");
    }

    const result = await getQueue({
      projectLookup,
      queueRepository,
      projectId: request.params.projectId,
      queueId: request.params.queueId,
    });

    if (!result.ok) {
      return sendError(request, reply, 404, result.error);
    }

    return result.queue;
  });

  app.patch<{ Params: QueueParams; Body: QueueSettingsPatch }>(
    "/api/v1/projects/:projectId/queues/:queueId",
    { schema: { body: queueSettingsBodySchema } },
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      if (!request.params.queueId || !isResourceId(request.params.queueId, "que")) {
        return sendError(request, reply, 404, "QUEUE_NOT_FOUND");
      }

      const result = await updateQueue({
        projectLookup,
        queueRepository,
        projectId: request.params.projectId,
        queueId: request.params.queueId,
        settings: request.body,
      });

      if (!result.ok) {
        return sendError(request, reply, 404, result.error);
      }

      return result.queue;
    },
  );

  app.post<{ Params: QueueParams }>(
    "/api/v1/projects/:projectId/queues/:queueId/pause",
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      if (!request.params.queueId || !isResourceId(request.params.queueId, "que")) {
        return sendError(request, reply, 404, "QUEUE_NOT_FOUND");
      }

      const result = await pauseQueue({
        projectLookup,
        queueRepository,
        projectId: request.params.projectId,
        queueId: request.params.queueId,
      });

      if (!result.ok) {
        return sendError(request, reply, 404, result.error);
      }

      return result.queue;
    },
  );

  app.post<{ Params: QueueParams }>(
    "/api/v1/projects/:projectId/queues/:queueId/resume",
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      if (!request.params.queueId || !isResourceId(request.params.queueId, "que")) {
        return sendError(request, reply, 404, "QUEUE_NOT_FOUND");
      }

      const result = await resumeQueue({
        projectLookup,
        queueRepository,
        projectId: request.params.projectId,
        queueId: request.params.queueId,
      });

      if (!result.ok) {
        return sendError(request, reply, 404, result.error);
      }

      return result.queue;
    },
  );
};
