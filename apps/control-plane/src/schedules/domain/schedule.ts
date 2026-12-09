import type { JobOptions, JsonValue } from "../../jobs/domain/job.js";
import { createId } from "../../shared/ids/id.js";
import { InvalidCronExpressionError, nextCronOccurrence, parseCronExpression } from "./cron-expression.js";
import { DEFAULT_TIME_ZONE, isValidTimeZone } from "./zoned-time.js";

export const OverlapPolicy = {
  ALLOW: "allow",
  SKIP: "skip",
} as const;

export type OverlapPolicy = (typeof OverlapPolicy)[keyof typeof OverlapPolicy];

export const OVERLAP_POLICIES: readonly OverlapPolicy[] = Object.values(OverlapPolicy);

export type Schedule = Readonly<{
  id: string;
  projectId: string;
  queueId: string;
  name: string;
  cron: string;
  timeZone: string;
  overlapPolicy: OverlapPolicy;
  jobType: string;
  payload: JsonValue;
  options: JobOptions;
  enabled: boolean;
  nextRunAt: string;
  lastRunAt: string | null;
  lastJobId: string | null;
  lastSkippedAt: string | null;
  createdAt: string;
}>;

export type CreateScheduleInput = Readonly<{
  projectId: string;
  queueId: string;
  name: string;
  cron: string;
  timeZone?: string;
  overlapPolicy?: OverlapPolicy;
  jobType: string;
  payload: JsonValue;
  options?: JobOptions;
}>;

export type ScheduleChanges = Readonly<{
  queueId?: string;
  name?: string;
  cron?: string;
  timeZone?: string;
  overlapPolicy?: OverlapPolicy;
  jobType?: string;
  payload?: JsonValue;
  options?: JobOptions;
}>;

export type ScheduleDefinitionError = "INVALID_CRON_EXPRESSION" | "INVALID_TIME_ZONE";

export type NextRunResult =
  | Readonly<{ ok: false; error: ScheduleDefinitionError }>
  | Readonly<{ ok: true; nextRunAt: string }>;

export type ScheduleResult =
  | Readonly<{ ok: false; error: ScheduleDefinitionError }>
  | Readonly<{ ok: true; schedule: Schedule }>;

const normalizeCron = (cron: string): string => cron.trim().split(/\s+/).join(" ");

export const nextRunAfter = (cron: string, after: Date, timeZone: string = DEFAULT_TIME_ZONE): NextRunResult => {
  if (!isValidTimeZone(timeZone)) {
    return { ok: false, error: "INVALID_TIME_ZONE" };
  }

  try {
    return { ok: true, nextRunAt: nextCronOccurrence(parseCronExpression(cron), after, timeZone).toISOString() };
  } catch (error) {
    if (error instanceof InvalidCronExpressionError) {
      return { ok: false, error: "INVALID_CRON_EXPRESSION" };
    }

    throw error;
  }
};

export const createSchedule = (
  {
    projectId,
    queueId,
    name,
    cron,
    timeZone = DEFAULT_TIME_ZONE,
    overlapPolicy = OverlapPolicy.ALLOW,
    jobType,
    payload,
    options = {},
  }: CreateScheduleInput,
  now: Date,
): ScheduleResult => {
  const normalizedCron = normalizeCron(cron);
  const nextRun = nextRunAfter(normalizedCron, now, timeZone);

  if (!nextRun.ok) {
    return nextRun;
  }

  return {
    ok: true,
    schedule: {
      id: createId("sch"),
      projectId,
      queueId,
      name,
      cron: normalizedCron,
      timeZone,
      overlapPolicy,
      jobType,
      payload,
      options,
      enabled: true,
      nextRunAt: nextRun.nextRunAt,
      lastRunAt: null,
      lastJobId: null,
      lastSkippedAt: null,
      createdAt: now.toISOString(),
    },
  };
};

export const changeSchedule = (schedule: Schedule, changes: ScheduleChanges, now: Date): ScheduleResult => {
  const cron = changes.cron === undefined ? schedule.cron : normalizeCron(changes.cron);
  const timeZone = changes.timeZone ?? schedule.timeZone;
  const timingChanged = cron !== schedule.cron || timeZone !== schedule.timeZone;
  const nextRun = timingChanged ? nextRunAfter(cron, now, timeZone) : { ok: true as const, nextRunAt: schedule.nextRunAt };

  if (!nextRun.ok) {
    return nextRun;
  }

  return {
    ok: true,
    schedule: {
      ...schedule,
      queueId: changes.queueId ?? schedule.queueId,
      name: changes.name ?? schedule.name,
      cron,
      timeZone,
      overlapPolicy: changes.overlapPolicy ?? schedule.overlapPolicy,
      jobType: changes.jobType ?? schedule.jobType,
      payload: changes.payload === undefined ? schedule.payload : changes.payload,
      options: changes.options ?? schedule.options,
      nextRunAt: nextRun.nextRunAt,
    },
  };
};

export const scheduleRunIdempotencyKey = (schedule: Pick<Schedule, "id" | "nextRunAt">): string =>
  `schedule:${schedule.id}:${schedule.nextRunAt}`;
