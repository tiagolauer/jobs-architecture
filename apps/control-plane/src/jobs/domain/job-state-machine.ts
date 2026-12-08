import { InvalidJobStateTransitionError } from "./errors.js";
import { JobStatus, type JobStatus as JobStatusValue } from "./job-status.js";

export const JOB_STATE_TRANSITIONS: Readonly<Record<JobStatusValue, readonly JobStatusValue[]>> = {
  [JobStatus.SCHEDULED]: [JobStatus.PENDING, JobStatus.CANCELLED],
  [JobStatus.PENDING]: [JobStatus.QUEUED, JobStatus.CANCELLED],
  [JobStatus.QUEUED]: [JobStatus.RUNNING, JobStatus.DEAD, JobStatus.CANCELLED],
  [JobStatus.RUNNING]: [
    JobStatus.CANCELLING,
    JobStatus.RETRYING,
    JobStatus.SUCCEEDED,
    JobStatus.FAILED,
    JobStatus.DEAD,
  ],
  [JobStatus.CANCELLING]: [
    JobStatus.SUCCEEDED,
    JobStatus.RETRYING,
    JobStatus.DEAD,
    JobStatus.CANCELLED,
  ],
  [JobStatus.RETRYING]: [JobStatus.QUEUED, JobStatus.CANCELLED],
  [JobStatus.SUCCEEDED]: [],
  [JobStatus.FAILED]: [],
  [JobStatus.DEAD]: [],
  [JobStatus.CANCELLED]: [],
};

export const canTransitionJob = (from: JobStatusValue, to: JobStatusValue): boolean =>
  JOB_STATE_TRANSITIONS[from].includes(to);

export const transitionJob = (from: JobStatusValue, to: JobStatusValue): JobStatusValue => {
  if (!canTransitionJob(from, to)) {
    throw new InvalidJobStateTransitionError(from, to);
  }

  return to;
};
