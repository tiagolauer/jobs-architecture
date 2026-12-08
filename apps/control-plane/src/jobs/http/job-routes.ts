import { isTraceparent } from "@jobs-architecture/protocol";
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
import { listJobs } from "../application/list-jobs.js";
import { JOB_STATUSES, type JobStatus } from "../domain/job-status.js";
import { pageSizeQuerySchema, parsePageSize } from "../../shared/http/pagination.js";
import type { Queue } from "../../queues/domain/queue.js";
import { decodeJobCursor, encodeJobCursor } from "./job-cursor.js";
import type { JobRepository } from "../application/job-repository.js";
import { submitJob } from "../application/submit-job.js";
import { MAX_JOB_PRIORITY, MIN_JOB_PRIORITY, priorityOf, type JobOptions, type JsonValue } from "../domain/job.js";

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

type ListJobsQuery = Readonly<{
  status?: JobStatus;
  queue?: string;
  limit?: string;
  cursor?: string;
}>;

type RegisterJobRoutesDependencies = Readonly<{
  projectLookup: ProjectLookup;
  queueLookup: QueueLookup;
  listQueues: (projectId: string) => Promise<readonly Queue[]>;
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
        priority: { type: "integer", minimum: MIN_JOB_PRIORITY, maximum: MAX_JOB_PRIORITY },
      },
    },
  },
};

const readTraceparent = (header: string | string[] | undefined): string | undefined =>
  typeof header === "string" && isTraceparent(header) ? header : undefined;

const listJobsQuerySchema = {
  type: "object",
  additionalProperties: false,
  properties: {
    status: { type: "string", enum: JOB_STATUSES },
    queue: { type: "string", minLength: 1 },
    limit: pageSizeQuerySchema,
    cursor: { type: "string", minLength: 1 },
  },
};

const toResponse = (
  job: Readonly<{
    id: string;
    type: string;
    status: string;
    options: JobOptions;
    scheduledAt: Date | null;
    createdAt: string;
  }>,
  queue: string,
) => ({
  id: job.id,
  type: job.type,
  status: job.status,
  queue,
  priority: priorityOf(job),
  scheduledAt: job.scheduledAt?.toISOString() ?? null,
  createdAt: job.createdAt,
});

const toGetResponse = (
  job: Readonly<{
    id: string;
    type: string;
    status: string;
    options: JobOptions;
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
    listQueues: listProjectQueues,
    jobRepository,
    executionCoordinator,
    executionRepository,
    outboxRepository,
    outboxService,
  }: RegisterJobRoutesDependencies,
): void => {
  app.get<{ Params: JobParams; Querystring: ListJobsQuery }>(
    "/api/v1/projects/:projectId/jobs",
    { schema: { querystring: listJobsQuerySchema } },
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      const pageSize = parsePageSize(request.query.limit);
      const cursor = request.query.cursor === undefined ? undefined : decodeJobCursor(request.query.cursor);

      if (!pageSize.ok || (cursor && !cursor.ok)) {
        return sendError(request, reply, 400, "VALIDATION_ERROR");
      }

      const result = await listJobs({
        projectLookup,
        listQueues: listProjectQueues,
        jobRepository,
        projectId: request.params.projectId,
        status: request.query.status,
        queueName: request.query.queue,
        after: cursor?.cursor,
        limit: pageSize.limit,
      });

      if (!result.ok) {
        return sendError(request, reply, 404, result.error);
      }

      return {
        items: result.jobs.map(({ job, queueName }) => toResponse(job, queueName)),
        nextCursor: result.nextCursor ? encodeJobCursor(result.nextCursor) : null,
      };
    },
  );

  app.post<{ Params: JobParams; Body: CreateJobBody }>(
    "/api/v1/projects/:projectId/jobs",
    { schema: { body: jobBodySchema } },
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      const idempotencyKey = request.headers["idempotency-key"];
      const traceparent = readTraceparent(request.headers.traceparent);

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
          options: { ...request.body.options, ...(traceparent === undefined ? {} : { traceparent }) },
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
