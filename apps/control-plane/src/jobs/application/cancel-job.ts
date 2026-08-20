import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Job } from "../domain/job.js";
import { transitionJob } from "../domain/job-state-machine.js";
import { JobStatus } from "../domain/job-status.js";
import type { JobRepository } from "./job-repository.js";

export type CancelJobResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "JOB_NOT_FOUND" | "JOB_NOT_CANCELLABLE" }>
  | Readonly<{ ok: true; job: Job }>;

export type CancelJobInput = Readonly<{
  projectLookup: ProjectLookup;
  jobRepository: Pick<JobRepository, "findById" | "save">;
  projectId: string;
  jobId: string;
}>;

export const cancelJob = async ({
  projectLookup,
  jobRepository,
  projectId,
  jobId,
}: CancelJobInput): Promise<CancelJobResult> => {
  const project = await projectLookup.getById(projectId);

  if (!project) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const job = await jobRepository.findById(projectId, jobId);

  if (!job) {
    return { ok: false, error: "JOB_NOT_FOUND" };
  }

  if (job.status === JobStatus.CANCELLED) {
    return { ok: true, job };
  }

  if (job.status !== JobStatus.PENDING && job.status !== JobStatus.SCHEDULED) {
    return { ok: false, error: "JOB_NOT_CANCELLABLE" };
  }

  const cancelledJob = { ...job, status: transitionJob(job.status, JobStatus.CANCELLED) };
  await jobRepository.save(cancelledJob);

  return { ok: true, job: cancelledJob };
};
