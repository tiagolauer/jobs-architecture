import type { Job } from "../../jobs/domain/job.js";
import { transitionJob } from "../../jobs/domain/job-state-machine.js";
import { JobStatus } from "../../jobs/domain/job-status.js";

export const promoteDueScheduledJob = (job: Job, now: Date): Job => {
  if (
    job.status !== JobStatus.SCHEDULED ||
    job.scheduledAt === null ||
    job.scheduledAt.getTime() > now.getTime()
  ) {
    throw new Error(`Job is not due: ${job.id}`);
  }

  return { ...job, status: transitionJob(job.status, JobStatus.PENDING) };
};
