import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Queue } from "../../queues/domain/queue.js";
import type { Job } from "../domain/job.js";
import type { JobStatus } from "../domain/job-status.js";
import type { JobListCursor, JobRepository } from "./job-repository.js";

export type ListedJob = Readonly<{
  job: Job;
  queueName: string;
}>;

export type ListJobsResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "QUEUE_NOT_FOUND" }>
  | Readonly<{ ok: true; jobs: readonly ListedJob[]; nextCursor: JobListCursor | undefined }>;

export type ListJobsInput = Readonly<{
  projectLookup: ProjectLookup;
  listQueues: (projectId: string) => Promise<readonly Queue[]>;
  jobRepository: Pick<JobRepository, "list">;
  projectId: string;
  status?: JobStatus;
  queueName?: string;
  after?: JobListCursor;
  limit: number;
}>;

const UNKNOWN_QUEUE_NAME = "";

export const listJobs = async ({
  projectLookup,
  listQueues,
  jobRepository,
  projectId,
  status,
  queueName,
  after,
  limit,
}: ListJobsInput): Promise<ListJobsResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const queues = await listQueues(projectId);
  const queue = queueName === undefined ? undefined : queues.find(({ name }) => name === queueName);

  if (queueName !== undefined && !queue) {
    return { ok: false, error: "QUEUE_NOT_FOUND" };
  }

  const page = await jobRepository.list({ projectId, status, queueId: queue?.id, after, limit: limit + 1 });
  const jobs = page.slice(0, limit);
  const lastJob = jobs.at(-1);
  const queueNames = new Map(queues.map(({ id, name }) => [id, name]));

  return {
    ok: true,
    jobs: jobs.map((job) => ({ job, queueName: queueNames.get(job.queueId) ?? UNKNOWN_QUEUE_NAME })),
    nextCursor: page.length > limit && lastJob ? { createdAt: lastJob.createdAt, id: lastJob.id } : undefined,
  };
};
