import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Execution } from "../domain/execution.js";
import type { ExecutionRepository } from "./execution-repository.js";

export type GetExecutionResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "EXECUTION_NOT_FOUND" }>
  | Readonly<{ ok: true; execution: Execution }>;

export type GetExecutionInput = Readonly<{
  projectLookup: ProjectLookup;
  jobRepository: JobRepository;
  executionRepository: ExecutionRepository;
  projectId: string;
  executionId: string;
}>;

export const getExecution = async ({
  projectLookup,
  jobRepository,
  executionRepository,
  projectId,
  executionId,
}: GetExecutionInput): Promise<GetExecutionResult> => {
  if (!(await projectLookup.getById(projectId))) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const execution = await executionRepository.findById(executionId);

  if (!execution || !(await jobRepository.findById(projectId, execution.jobId))) {
    return { ok: false, error: "EXECUTION_NOT_FOUND" };
  }

  return { ok: true, execution };
};
