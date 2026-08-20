import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Execution } from "../domain/execution.js";
import type { ExecutionRepository } from "./execution-repository.js";

export type ListJobExecutionsResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "JOB_NOT_FOUND" }>
  | Readonly<{ ok: true; executions: readonly Execution[] }>;

export type ListJobExecutionsInput = Readonly<{
  projectLookup: ProjectLookup;
  jobRepository: JobRepository;
  executionRepository: ExecutionRepository;
  projectId: string;
  jobId: string;
}>;

export const listJobExecutions = async ({
  projectLookup,
  jobRepository,
  executionRepository,
  projectId,
  jobId,
}: ListJobExecutionsInput): Promise<ListJobExecutionsResult> => {
  if (!(await projectLookup.getById(projectId))) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  if (!(await jobRepository.findById(projectId, jobId))) {
    return { ok: false, error: "JOB_NOT_FOUND" };
  }

  return { ok: true, executions: await executionRepository.listByJob(jobId) };
};
