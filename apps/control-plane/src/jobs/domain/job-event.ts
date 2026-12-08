import type { JsonValue } from "@jobs-architecture/protocol";
import { createId } from "../../shared/ids/id.js";

export const JobEventType = {
  JOB_QUEUED: "JOB_QUEUED",
  EXECUTION_REDELIVERED: "EXECUTION_REDELIVERED",
  EXECUTION_STARTED: "EXECUTION_STARTED",
  EXECUTION_START_REJECTED: "EXECUTION_START_REJECTED",
  EXECUTION_FAILED: "EXECUTION_FAILED",
  EXECUTION_ABANDONED: "EXECUTION_ABANDONED",
  RETRY_SCHEDULED: "RETRY_SCHEDULED",
  EXECUTION_SUCCEEDED: "EXECUTION_SUCCEEDED",
  EXECUTION_TERMINAL_CONFLICT: "EXECUTION_TERMINAL_CONFLICT",
  JOB_DEAD: "JOB_DEAD",
} as const;

export type JobEventType = (typeof JobEventType)[keyof typeof JobEventType];

export type JobEvent = Readonly<{
  id: string;
  projectId: string;
  jobId: string;
  executionId: string | null;
  type: JobEventType;
  metadata: JsonValue;
  occurredAt: string;
}>;

export type CreateJobEventInput = Readonly<{
  projectId: string;
  jobId: string;
  executionId?: string | null;
  type: JobEventType;
  metadata?: JsonValue;
  occurredAt?: string;
}>;

export const createJobEvent = ({
  projectId,
  jobId,
  executionId = null,
  type,
  metadata = null,
  occurredAt = new Date().toISOString(),
}: CreateJobEventInput): JobEvent => ({
  id: createId("evt"),
  projectId,
  jobId,
  executionId,
  type,
  metadata,
  occurredAt,
});
