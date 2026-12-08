import type { JobOptions, JsonValue } from "../../jobs/domain/job.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import { createSchedule, nextRunAfter, type Schedule } from "../domain/schedule.js";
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
  jobType: string;
  payload: JsonValue;
  options?: JobOptions;
  now?: () => Date;
}>;

export type CreateProjectScheduleResult =
  | Readonly<{
    ok: false;
    error: "PROJECT_NOT_FOUND" | "QUEUE_NOT_FOUND" | "INVALID_CRON_EXPRESSION" | "SCHEDULE_NAME_ALREADY_EXISTS";
  }>
  | Readonly<{ ok: true; schedule: Schedule }>;

export const createProjectSchedule = async ({
  projectLookup,
  queueLookup,
  scheduleRepository,
  projectId,
  queueName,
  name,
  cron,
  jobType,
  payload,
  options,
  now = () => new Date(),
}: CreateProjectScheduleInput): Promise<CreateProjectScheduleResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const queue = await queueLookup.getByName(projectId, queueName);

  if (!queue) {
    return { ok: false, error: "QUEUE_NOT_FOUND" };
  }

  const created = createSchedule({ projectId, queueId: queue.id, name, cron, jobType, payload, options }, now());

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

  const nextRun = nextRunAfter(found.schedule.cron, now());

  if (!nextRun.ok) {
    throw new Error(`Stored schedule ${scheduleId} has an invalid cron expression`);
  }

  const schedule = await scheduleRepository.setEnabled(projectId, scheduleId, enabled, nextRun.nextRunAt);

  return schedule ? { ok: true, schedule } : { ok: false, error: "SCHEDULE_NOT_FOUND" };
};
