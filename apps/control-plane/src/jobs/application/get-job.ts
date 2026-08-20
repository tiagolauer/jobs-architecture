import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { QueueLookup } from "../../queues/application/queue-lookup.js";
import type { Job } from "../domain/job.js";
import type { JobRepository } from "./job-repository.js";

export type GetJobResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "JOB_NOT_FOUND" }>
  | Readonly<{ ok: true; job: Job; queueName: string; maxAttempts: number }>;

export type GetJobInput = Readonly<{
  projectLookup: ProjectLookup;
  queueLookup: QueueLookup;
  jobRepository: JobRepository;
  projectId: string;
  jobId: string;
}>;

export const getJob = async ({
  projectLookup,
  queueLookup,
  jobRepository,
  projectId,
  jobId,
}: GetJobInput): Promise<GetJobResult> => {
  const project = await projectLookup.getById(projectId);

  if (!project) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const job = await jobRepository.findById(projectId, jobId);

  if (!job) {
    return { ok: false, error: "JOB_NOT_FOUND" };
  }

  const queue = await queueLookup.getById(projectId, job.queueId);

  if (!queue) {
    return { ok: false, error: "JOB_NOT_FOUND" };
  }

  return { ok: true, job, queueName: queue.name, maxAttempts: job.options.maxAttempts ?? queue.maxAttempts };
};
