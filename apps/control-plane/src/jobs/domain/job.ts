import { createId } from "../../shared/ids/id.js";
import { assertExecutionTimeoutMs } from "../../shared/execution-timeout.js";
import { JobStatus, type JobStatus as JobStatusValue } from "./job-status.js";

export type JsonValue =
  | boolean
  | null
  | number
  | string
  | readonly JsonValue[]
  | JsonObject;

export interface JsonObject {
  readonly [key: string]: JsonValue;
}

export type JobOptions = Readonly<{
  maxAttempts?: number;
  timeoutMs?: number;
  priority?: number;
  traceparent?: string;
}>;

export const DEFAULT_JOB_PRIORITY = 0;
export const MIN_JOB_PRIORITY = -100;
export const MAX_JOB_PRIORITY = 100;

export const priorityOf = (job: Readonly<{ options: JobOptions }>): number => job.options.priority ?? DEFAULT_JOB_PRIORITY;

export type Job = Readonly<{
  id: string;
  projectId: string;
  queueId: string;
  type: string;
  payload: JsonValue;
  options: JobOptions;
  status: JobStatusValue;
  scheduledAt: Date | null;
  nextAttemptAt: string | null;
  createdAt: string;
}>;

export type CreateJobInput = Readonly<{
  projectId: string;
  queueId: string;
  type?: string;
  payload: JsonValue;
  options?: JobOptions;
  scheduledAt?: Date | null;
}>;

const isFuture = (scheduledAt: Date | null, now: Date): boolean =>
  scheduledAt !== null && scheduledAt.getTime() > now.getTime();

export const createJob = ({
  projectId,
  queueId,
  type = "default",
  payload,
  options = {},
  scheduledAt = null,
}: CreateJobInput): Job => {
  if (options.timeoutMs !== undefined) {
    assertExecutionTimeoutMs(options.timeoutMs);
  }

  const now = new Date();
  const scheduledAtUtc = scheduledAt === null ? null : new Date(scheduledAt.getTime());

  return {
    id: createId("job"),
    projectId,
    queueId,
    type,
    payload,
    options,
    status: isFuture(scheduledAtUtc, now) ? JobStatus.SCHEDULED : JobStatus.PENDING,
    scheduledAt: scheduledAtUtc,
    nextAttemptAt: null,
    createdAt: now.toISOString(),
  };
};
