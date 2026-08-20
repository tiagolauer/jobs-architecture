import { createId } from "../../shared/ids/id.js";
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
}>;

export type Job = Readonly<{
  id: string;
  projectId: string;
  queueId: string;
  type: string;
  payload: JsonValue;
  options: JobOptions;
  status: JobStatusValue;
  scheduledAt: string | null;
  nextAttemptAt: string | null;
  createdAt: string;
}>;

export type CreateJobInput = Readonly<{
  projectId: string;
  queueId: string;
  type?: string;
  payload: JsonValue;
  options?: JobOptions;
  scheduledAt?: string | null;
}>;

const isFuture = (scheduledAt: string | null, now: Date): boolean =>
  scheduledAt !== null && Date.parse(scheduledAt) > now.getTime();

export const createJob = ({
  projectId,
  queueId,
  type = "default",
  payload,
  options = {},
  scheduledAt = null,
}: CreateJobInput): Job => {
  const now = new Date();

  return {
    id: createId("job"),
    projectId,
    queueId,
    type,
    payload,
    options,
    status: isFuture(scheduledAt, now) ? JobStatus.SCHEDULED : JobStatus.PENDING,
    scheduledAt,
    nextAttemptAt: null,
    createdAt: now.toISOString(),
  };
};
