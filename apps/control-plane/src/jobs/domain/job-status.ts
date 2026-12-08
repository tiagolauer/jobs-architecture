export const JobStatus = {
  SCHEDULED: "scheduled",
  PENDING: "pending",
  QUEUED: "queued",
  RUNNING: "running",
  CANCELLING: "cancelling",
  RETRYING: "retrying",
  SUCCEEDED: "succeeded",
  FAILED: "failed",
  DEAD: "dead",
  CANCELLED: "cancelled",
} as const;

export type JobStatus = (typeof JobStatus)[keyof typeof JobStatus];

export const JOB_STATUSES = Object.values(JobStatus) as readonly JobStatus[];

export const TERMINAL_JOB_STATUSES: readonly JobStatus[] = [
  JobStatus.SUCCEEDED,
  JobStatus.FAILED,
  JobStatus.DEAD,
  JobStatus.CANCELLED,
];

export const SLOT_HOLDING_JOB_STATUSES: readonly JobStatus[] = [
  JobStatus.QUEUED,
  JobStatus.RUNNING,
  JobStatus.CANCELLING,
];
