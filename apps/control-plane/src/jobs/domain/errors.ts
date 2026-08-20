import type { JobStatus } from "./job-status.js";

export const INVALID_JOB_STATE_TRANSITION = "INVALID_JOB_STATE_TRANSITION" as const;

export class InvalidJobStateTransitionError extends Error {
  readonly code = INVALID_JOB_STATE_TRANSITION;
  readonly from: JobStatus;
  readonly to: JobStatus;

  constructor(from: JobStatus, to: JobStatus) {
    super(`${INVALID_JOB_STATE_TRANSITION}: ${from} -> ${to}`);
    this.name = "InvalidJobStateTransitionError";
    this.from = from;
    this.to = to;
  }
}
