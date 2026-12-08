import type { JobOptions, JsonValue } from "../../jobs/domain/job.js";
import { createId } from "../../shared/ids/id.js";
import { InvalidCronExpressionError, nextCronOccurrence, parseCronExpression } from "./cron-expression.js";

export type Schedule = Readonly<{
  id: string;
  projectId: string;
  queueId: string;
  name: string;
  cron: string;
  jobType: string;
  payload: JsonValue;
  options: JobOptions;
  enabled: boolean;
  nextRunAt: string;
  lastRunAt: string | null;
  createdAt: string;
}>;

export type CreateScheduleInput = Readonly<{
  projectId: string;
  queueId: string;
  name: string;
  cron: string;
  jobType: string;
  payload: JsonValue;
  options?: JobOptions;
}>;

export type InvalidCronExpressionResult = Readonly<{ ok: false; error: "INVALID_CRON_EXPRESSION" }>;

export type NextRunResult = InvalidCronExpressionResult | Readonly<{ ok: true; nextRunAt: string }>;

export type CreateScheduleResult = InvalidCronExpressionResult | Readonly<{ ok: true; schedule: Schedule }>;

export const nextRunAfter = (cron: string, after: Date): NextRunResult => {
  try {
    return { ok: true, nextRunAt: nextCronOccurrence(parseCronExpression(cron), after).toISOString() };
  } catch (error) {
    if (error instanceof InvalidCronExpressionError) {
      return { ok: false, error: "INVALID_CRON_EXPRESSION" };
    }

    throw error;
  }
};

export const createSchedule = (
  { projectId, queueId, name, cron, jobType, payload, options = {} }: CreateScheduleInput,
  now: Date,
): CreateScheduleResult => {
  const normalizedCron = cron.trim().split(/\s+/).join(" ");
  const nextRun = nextRunAfter(normalizedCron, now);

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
      jobType,
      payload,
      options,
      enabled: true,
      nextRunAt: nextRun.nextRunAt,
      lastRunAt: null,
      createdAt: now.toISOString(),
    },
  };
};

export const scheduleRunIdempotencyKey = (schedule: Pick<Schedule, "id" | "nextRunAt">): string =>
  `schedule:${schedule.id}:${schedule.nextRunAt}`;
