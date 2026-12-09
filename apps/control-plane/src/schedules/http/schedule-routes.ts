import type { FastifyInstance } from "fastify";
import {
  MAX_JOB_PRIORITY,
  MIN_JOB_PRIORITY,
  type JobOptions,
  type JsonValue,
} from "../../jobs/domain/job.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { Queue } from "../../queues/domain/queue.js";
import { MAX_EXECUTION_TIMEOUT_MS } from "../../shared/execution-timeout.js";
import { sendError } from "../../shared/http/error-handler.js";
import { isResourceId } from "../../shared/ids/id.js";
import {
  createProjectSchedule,
  getProjectSchedule,
  listProjectSchedules,
  removeProjectSchedule,
  setProjectScheduleEnabled,
  updateProjectSchedule,
} from "../application/manage-schedules.js";
import type { ScheduleRepository } from "../application/schedule-repository.js";
import { OVERLAP_POLICIES, type OverlapPolicy, type Schedule } from "../domain/schedule.js";

type ProjectParams = Readonly<{ projectId: string }>;

type ScheduleParams = ProjectParams & Readonly<{ scheduleId: string }>;

type CreateScheduleBody = Readonly<{
  name: string;
  queue: string;
  cron: string;
  timeZone?: string;
  overlapPolicy?: OverlapPolicy;
  type: string;
  payload: JsonValue;
  options?: JobOptions;
}>;

type UpdateScheduleBody = Partial<CreateScheduleBody>;

type RegisterScheduleRoutesDependencies = Readonly<{
  projectLookup: ProjectLookup;
  queueLookup: QueueLookup;
  listQueues: (projectId: string) => Promise<readonly Queue[]>;
  scheduleRepository: ScheduleRepository;
}>;

const MAX_NAME_LENGTH = 100;
const MAX_CRON_LENGTH = 200;
const MAX_TIME_ZONE_LENGTH = 64;
const UNKNOWN_QUEUE_NAME = "";

const scheduleProperties = {
  name: { type: "string", minLength: 1, maxLength: MAX_NAME_LENGTH, pattern: "\\S" },
  queue: { type: "string", minLength: 1 },
  cron: { type: "string", minLength: 1, maxLength: MAX_CRON_LENGTH },
  timeZone: { type: "string", minLength: 1, maxLength: MAX_TIME_ZONE_LENGTH },
  overlapPolicy: { type: "string", enum: OVERLAP_POLICIES },
  type: { type: "string", minLength: 1 },
  payload: {},
  options: {
    type: "object",
    additionalProperties: false,
    properties: {
      maxAttempts: { type: "integer", minimum: 1 },
      timeoutMs: { type: "integer", minimum: 1, maximum: MAX_EXECUTION_TIMEOUT_MS },
      priority: { type: "integer", minimum: MIN_JOB_PRIORITY, maximum: MAX_JOB_PRIORITY },
    },
  },
};

const scheduleBodySchema = {
  type: "object",
  required: ["name", "queue", "cron", "type", "payload"],
  additionalProperties: false,
  properties: scheduleProperties,
};

const scheduleUpdateSchema = {
  type: "object",
  minProperties: 1,
  additionalProperties: false,
  properties: scheduleProperties,
};

const SCHEDULE_ERROR_STATUS = {
  PROJECT_NOT_FOUND: 404,
  SCHEDULE_NOT_FOUND: 404,
  QUEUE_NOT_FOUND: 404,
  INVALID_CRON_EXPRESSION: 400,
  INVALID_TIME_ZONE: 400,
  SCHEDULE_NAME_ALREADY_EXISTS: 409,
} as const;

const toResponse = (schedule: Schedule, queueName: string) => ({
  id: schedule.id,
  name: schedule.name,
  queue: queueName,
  cron: schedule.cron,
  timeZone: schedule.timeZone,
  overlapPolicy: schedule.overlapPolicy,
  type: schedule.jobType,
  payload: schedule.payload,
  options: schedule.options,
  enabled: schedule.enabled,
  nextRunAt: schedule.enabled ? schedule.nextRunAt : null,
  lastRunAt: schedule.lastRunAt,
  lastJobId: schedule.lastJobId,
  lastSkippedAt: schedule.lastSkippedAt,
  createdAt: schedule.createdAt,
});

const hasValidIds = ({ projectId, scheduleId }: ScheduleParams): boolean =>
  isResourceId(projectId, "prj") && isResourceId(scheduleId, "sch");

export const registerScheduleRoutes = (
  app: FastifyInstance,
  { projectLookup, queueLookup, listQueues, scheduleRepository }: RegisterScheduleRoutesDependencies,
): void => {
  const queueNameOf = async (schedule: Schedule): Promise<string> =>
    (await queueLookup.getById(schedule.projectId, schedule.queueId))?.name ?? UNKNOWN_QUEUE_NAME;

  app.post<{ Params: ProjectParams; Body: CreateScheduleBody }>(
    "/api/v1/projects/:projectId/schedules",
    { schema: { body: scheduleBodySchema } },
    async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      const result = await createProjectSchedule({
        projectLookup,
        queueLookup,
        scheduleRepository,
        projectId: request.params.projectId,
        queueName: request.body.queue,
        name: request.body.name.trim(),
        cron: request.body.cron,
        timeZone: request.body.timeZone,
        overlapPolicy: request.body.overlapPolicy,
        jobType: request.body.type,
        payload: request.body.payload,
        options: request.body.options,
      });

      if (!result.ok) {
        return sendError(request, reply, SCHEDULE_ERROR_STATUS[result.error], result.error);
      }

      return reply.code(201).send(toResponse(result.schedule, request.body.queue));
    },
  );

  app.patch<{ Params: ScheduleParams; Body: UpdateScheduleBody }>(
    "/api/v1/projects/:projectId/schedules/:scheduleId",
    { schema: { body: scheduleUpdateSchema } },
    async (request, reply) => {
      if (!hasValidIds(request.params)) {
        return sendError(request, reply, 404, "SCHEDULE_NOT_FOUND");
      }

      const { queue, name, type, ...rest } = request.body;
      const result = await updateProjectSchedule({
        projectLookup,
        queueLookup,
        scheduleRepository,
        ...request.params,
        update: {
          ...rest,
          ...(queue === undefined ? {} : { queueName: queue }),
          ...(name === undefined ? {} : { name: name.trim() }),
          ...(type === undefined ? {} : { jobType: type }),
        },
      });

      return result.ok
        ? toResponse(result.schedule, await queueNameOf(result.schedule))
        : sendError(request, reply, SCHEDULE_ERROR_STATUS[result.error], result.error);
    },
  );

  app.get<{ Params: ProjectParams }>("/api/v1/projects/:projectId/schedules", async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    const result = await listProjectSchedules({
      projectLookup,
      scheduleRepository,
      projectId: request.params.projectId,
    });

    if (!result.ok) {
      return sendError(request, reply, 404, result.error);
    }

    const queueNames = new Map((await listQueues(request.params.projectId)).map((queue) => [queue.id, queue.name]));

    return {
      items: result.schedules.map((schedule) =>
        toResponse(schedule, queueNames.get(schedule.queueId) ?? UNKNOWN_QUEUE_NAME)),
    };
  });

  app.get<{ Params: ScheduleParams }>(
    "/api/v1/projects/:projectId/schedules/:scheduleId",
    async (request, reply) => {
      if (!hasValidIds(request.params)) {
        return sendError(request, reply, 404, "SCHEDULE_NOT_FOUND");
      }

      const result = await getProjectSchedule({ projectLookup, scheduleRepository, ...request.params });

      return result.ok
        ? toResponse(result.schedule, await queueNameOf(result.schedule))
        : sendError(request, reply, 404, result.error);
    },
  );

  app.delete<{ Params: ScheduleParams }>(
    "/api/v1/projects/:projectId/schedules/:scheduleId",
    async (request, reply) => {
      if (!hasValidIds(request.params)) {
        return sendError(request, reply, 404, "SCHEDULE_NOT_FOUND");
      }

      const result = await removeProjectSchedule({ projectLookup, scheduleRepository, ...request.params });

      return result.ok ? reply.code(204).send() : sendError(request, reply, 404, result.error);
    },
  );

  for (const { action, enabled } of [{ action: "pause", enabled: false }, { action: "resume", enabled: true }]) {
    app.post<{ Params: ScheduleParams }>(
      `/api/v1/projects/:projectId/schedules/:scheduleId/${action}`,
      async (request, reply) => {
        if (!hasValidIds(request.params)) {
          return sendError(request, reply, 404, "SCHEDULE_NOT_FOUND");
        }

        const result = await setProjectScheduleEnabled({
          projectLookup,
          scheduleRepository,
          ...request.params,
          enabled,
        });

        return result.ok
          ? toResponse(result.schedule, await queueNameOf(result.schedule))
          : sendError(request, reply, 404, result.error);
      },
    );
  }
};
