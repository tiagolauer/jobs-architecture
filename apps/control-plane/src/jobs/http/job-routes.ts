import type { FastifyInstance } from "fastify";
import { MAX_EXECUTION_TIMEOUT_MS } from "../../shared/execution-timeout.js";
import { isResourceId } from "../../shared/ids/id.js";
import { sendError } from "../../shared/http/error-handler.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { ExecutionCoordinator } from "../../executions/application/execution-coordinator.js";
import type { ExecutionRepository } from "../../executions/application/execution-repository.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import { cancelJob } from "../application/cancel-job.js";
import { getJob } from "../application/get-job.js";
import type { JobRepository } from "../application/job-repository.js";
import { submitJob } from "../application/submit-job.js";
import type { JobOptions, JsonValue } from "../domain/job.js";

type JobParams = Readonly<{
  projectId: string;
  jobId?: string;
}>;

type CreateJobBody = Readonly<{
  type: string;
  queue: string;
  payload: JsonValue;
  options?: JobOptions;
  scheduledAt?: string | null;
}>;

type RegisterJobRoutesDependencies = Readonly<{
  projectLookup: ProjectLookup;
  queueLookup: QueueLookup;
  jobRepository: JobRepository;
  executionCoordinator: ExecutionCoordinator;
  executionRepository?: ExecutionRepository;
  outboxRepository?: OutboxRepository;
  outboxService?: OutboxService;
}>;

const jobBodySchema = {
  type: "object",
  required: ["type", "queue", "payload"],
  additionalProperties: false,
  properties: {
    type: { type: "string", minLength: 1 },
    queue: { type: "string", minLength: 1 },
    payload: {},
    scheduledAt: {
      anyOf: [{ type: "string", format: "date-time" }, { type: "null" }],
    },
    options: {
      type: "object",
      additionalProperties: false,
      properties: {
        maxAttempts: { type: "integer", minimum: 1 },
        timeoutMs: { type: "integer", minimum: 1, maximum: MAX_EXECUTION_TIMEOUT_MS },
      },
    },
  },
};

const toResponse = (
  job: Readonly<{ id: string; type: string; status: string; scheduledAt: Date | null; createdAt: string }>,
  queue: string,
) => ({
  id: job.id,
  type: job.type,
  status: job.status,
  queue,
  scheduledAt: job.scheduledAt?.toISOString() ?? null,
  createdAt: job.createdAt,
});

const toGetResponse = (
  job: Readonly<{
    id: string;
    type: string;
    status: string;
    scheduledAt: Date | null;
    nextAttemptAt: string | null;
    createdAt: string;
  }>,
  queue: string,
  maxAttempts: number,
) => ({
  ...toResponse(job, queue),
  nextAttemptAt: job.nextAttemptAt,
  maxAttempts,
});

export const registerJobRoutes = (
  app: FastifyInstance,
  {
    projectLookup,
    queueLookup,
    jobRepository,
    executionCoordinator,
    executionRepository,
    outboxRepository,
    outboxService,
  }: RegisterJobRoutesDependencies,
): void => {
  app.post<{ Params: JobParams; Body: CreateJobBody }>(
    "/api/v1/projects/:projectId/jobs",
    { schema: { body: jobBodySchema } },
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      const idempotencyKey = request.headers["idempotency-key"];

      if (idempotencyKey !== undefined && (typeof idempotencyKey !== "string" || idempotencyKey.trim().length === 0)) {
        return sendError(request, reply, 400, "VALIDATION_ERROR");
      }

      const scheduledAt =
        request.body.scheduledAt === undefined
          ? undefined
          : request.body.scheduledAt === null
            ? null
            : new Date(request.body.scheduledAt);

      const result = await submitJob({
        projectLookup,
        queueLookup,
        jobRepository,
        executionCoordinator,
        idempotencyKey,
        job: {
          projectId: request.params.projectId,
          queueName: request.body.queue,
          type: request.body.type,
          payload: request.body.payload,
          options: request.body.options,
          scheduledAt,
        },
      });

      if (!result.ok) {
        const statusCode = result.error === "IDEMPOTENCY_KEY_CONFLICT" || result.error === "JOB_NOT_DISPATCHABLE"
          ? 409
          : 404;

        return sendError(request, reply, statusCode, result.error);
      }

      return reply.code(201).send(toResponse(result.job, result.queueName));
    },
  );

  app.get<{ Params: JobParams }>("/api/v1/projects/:projectId/jobs/:jobId", async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    if (!request.params.jobId || !isResourceId(request.params.jobId, "job")) {
      return sendError(request, reply, 404, "JOB_NOT_FOUND");
    }

    const result = await getJob({
      projectLookup,
      queueLookup,
      jobRepository,
      projectId: request.params.projectId,
      jobId: request.params.jobId,
    });

    if (!result.ok) {
      return sendError(request, reply, 404, result.error);
    }

    return toGetResponse(result.job, result.queueName, result.maxAttempts);
  });

  app.post<{ Params: JobParams }>("/api/v1/projects/:projectId/jobs/:jobId/cancel", async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    if (!request.params.jobId || !isResourceId(request.params.jobId, "job")) {
      return sendError(request, reply, 404, "JOB_NOT_FOUND");
    }

    const result = await cancelJob({
      projectLookup,
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      projectId: request.params.projectId,
      jobId: request.params.jobId,
    });

    if (!result.ok) {
      return sendError(request, reply, result.error === "JOB_NOT_CANCELLABLE" ? 409 : 404, result.error);
    }

    return { id: result.job.id, status: result.job.status };
  });
};
