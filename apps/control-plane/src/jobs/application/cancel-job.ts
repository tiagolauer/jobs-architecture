import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Job } from "../domain/job.js";
import { JobStatus } from "../domain/job-status.js";
import type { JobRepository } from "./job-repository.js";

export type CancelJobResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "JOB_NOT_FOUND" | "JOB_NOT_CANCELLABLE" }>
  | Readonly<{ ok: true; job: Job }>;

export type CancelJobInput = Readonly<{
  projectLookup: ProjectLookup;
  jobRepository: Pick<JobRepository, "findById" | "transitionStatus">;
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

  const cancelledJob = await jobRepository.transitionStatus(
    projectId,
    jobId,
    [JobStatus.PENDING, JobStatus.SCHEDULED],
    JobStatus.CANCELLED,
  );

  if (cancelledJob) {
    return { ok: true, job: cancelledJob };
  }

  const job = await jobRepository.findById(projectId, jobId);

  if (!job) {
    return { ok: false, error: "JOB_NOT_FOUND" };
  }

  if (job.status === JobStatus.CANCELLED) {
    return { ok: true, job };
  }

  return { ok: false, error: "JOB_NOT_CANCELLABLE" };
};
