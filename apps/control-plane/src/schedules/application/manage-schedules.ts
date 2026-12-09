import type { JobOptions, JsonValue } from "../../jobs/domain/job.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import {
  changeSchedule,
  createSchedule,
  nextRunAfter,
  type OverlapPolicy,
  type Schedule,
  type ScheduleChanges,
  type ScheduleDefinitionError,
} from "../domain/schedule.js";
import type { ScheduleRepository } from "./schedule-repository.js";

type ScheduleDependencies = Readonly<{
  projectLookup: ProjectLookup;
  scheduleRepository: ScheduleRepository;
}>;

type ScheduleReference = ScheduleDependencies & Readonly<{
  projectId: string;
  scheduleId: string;
}>;

type NotFound = Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "SCHEDULE_NOT_FOUND" }>;

export type CreateProjectScheduleInput = ScheduleDependencies & Readonly<{
  queueLookup: QueueLookup;
  projectId: string;
  queueName: string;
  name: string;
  cron: string;
  timeZone?: string;
  overlapPolicy?: OverlapPolicy;
  jobType: string;
  payload: JsonValue;
  options?: JobOptions;
  now?: () => Date;
}>;

export type CreateProjectScheduleResult =
  | Readonly<{
    ok: false;
    error: "PROJECT_NOT_FOUND" | "QUEUE_NOT_FOUND" | ScheduleDefinitionError | "SCHEDULE_NAME_ALREADY_EXISTS";
  }>
  | Readonly<{ ok: true; schedule: Schedule }>;

export type ScheduleUpdate = Omit<ScheduleChanges, "queueId"> & Readonly<{ queueName?: string }>;

export type UpdateProjectScheduleInput = ScheduleReference & Readonly<{
  queueLookup: QueueLookup;
  update: ScheduleUpdate;
  now?: () => Date;
}>;

export type UpdateProjectScheduleResult =
  | Readonly<{
    ok: false;
    error:
      | "PROJECT_NOT_FOUND"
      | "SCHEDULE_NOT_FOUND"
      | "QUEUE_NOT_FOUND"
      | ScheduleDefinitionError
      | "SCHEDULE_NAME_ALREADY_EXISTS";
  }>
  | Readonly<{ ok: true; schedule: Schedule }>;

export const createProjectSchedule = async ({
  projectLookup,
  queueLookup,
  scheduleRepository,
  projectId,
  queueName,
  now = () => new Date(),
  ...definition
}: CreateProjectScheduleInput): Promise<CreateProjectScheduleResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const queue = await queueLookup.getByName(projectId, queueName);

  if (!queue) {
    return { ok: false, error: "QUEUE_NOT_FOUND" };
  }

  const created = createSchedule({ ...definition, projectId, queueId: queue.id }, now());

  if (!created.ok) {
    return created;
  }

  const stored = await scheduleRepository.create(created.schedule);

  return stored.ok ? created : stored;
};

export const listProjectSchedules = async ({
  projectLookup,
  scheduleRepository,
  projectId,
}: ScheduleDependencies & Readonly<{ projectId: string }>): Promise<
  Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" }> | Readonly<{ ok: true; schedules: readonly Schedule[] }>
> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  return { ok: true, schedules: await scheduleRepository.listByProject(projectId) };
};

export const getProjectSchedule = async ({
  projectLookup,
  scheduleRepository,
  projectId,
  scheduleId,
}: ScheduleReference): Promise<NotFound | Readonly<{ ok: true; schedule: Schedule }>> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const schedule = await scheduleRepository.findById(projectId, scheduleId);

  return schedule ? { ok: true, schedule } : { ok: false, error: "SCHEDULE_NOT_FOUND" };
};

const resolveQueueId = async (
  queueLookup: QueueLookup,
  projectId: string,
  queueName: string | undefined,
): Promise<Readonly<{ ok: true; queueId: string | undefined }> | Readonly<{ ok: false; error: "QUEUE_NOT_FOUND" }>> => {
  if (queueName === undefined) {
    return { ok: true, queueId: undefined };
  }

  const queue = await queueLookup.getByName(projectId, queueName);

  return queue ? { ok: true, queueId: queue.id } : { ok: false, error: "QUEUE_NOT_FOUND" };
};

export const updateProjectSchedule = async ({
  projectLookup,
  queueLookup,
  scheduleRepository,
  projectId,
  scheduleId,
  update: { queueName, ...changes },
  now = () => new Date(),
}: UpdateProjectScheduleInput): Promise<UpdateProjectScheduleResult> => {
  const found = await getProjectSchedule({ projectLookup, scheduleRepository, projectId, scheduleId });

  if (!found.ok) {
    return found;
  }

  const queue = await resolveQueueId(queueLookup, projectId, queueName);

  if (!queue.ok) {
    return queue;
  }

  const changed = changeSchedule(found.schedule, { ...changes, queueId: queue.queueId }, now());

  return changed.ok ? scheduleRepository.update(changed.schedule) : changed;
};

export const removeProjectSchedule = async ({
  projectLookup,
  scheduleRepository,
  projectId,
  scheduleId,
}: ScheduleReference): Promise<NotFound | Readonly<{ ok: true }>> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  return await scheduleRepository.remove(projectId, scheduleId)
    ? { ok: true }
    : { ok: false, error: "SCHEDULE_NOT_FOUND" };
};

export const setProjectScheduleEnabled = async ({
  projectLookup,
  scheduleRepository,
  projectId,
  scheduleId,
  enabled,
  now = () => new Date(),
}: ScheduleReference & Readonly<{ enabled: boolean; now?: () => Date }>): Promise<
  NotFound | Readonly<{ ok: true; schedule: Schedule }>
> => {
  const found = await getProjectSchedule({ projectLookup, scheduleRepository, projectId, scheduleId });

  if (!found.ok) {
    return found;
  }

  const nextRun = nextRunAfter(found.schedule.cron, now(), found.schedule.timeZone);

  if (!nextRun.ok) {
    throw new Error(`Stored schedule ${scheduleId} has an invalid ${nextRun.error}`);
  }

  const schedule = await scheduleRepository.setEnabled(projectId, scheduleId, enabled, nextRun.nextRunAt);

  return schedule ? { ok: true, schedule } : { ok: false, error: "SCHEDULE_NOT_FOUND" };
};
