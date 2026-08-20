import type { FastifyInstance } from "fastify";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { isResourceId } from "../../shared/ids/id.js";
import { sendError } from "../../shared/http/error-handler.js";
import { getExecution } from "../application/get-execution.js";
import type { ExecutionRepository } from "../application/execution-repository.js";
import { listJobExecutions } from "../application/list-job-executions.js";
import type { Execution } from "../domain/execution.js";

type ExecutionParams = Readonly<{
  projectId: string;
  jobId?: string;
  executionId?: string;
}>;

type RegisterExecutionRoutesDependencies = Readonly<{
  projectLookup: ProjectLookup;
  jobRepository: JobRepository;
  executionRepository: ExecutionRepository;
}>;

const toResponse = (execution: Execution) => ({
  id: execution.id,
  jobId: execution.jobId,
  workerId: execution.workerId,
  attempt: execution.attempt,
  status: execution.status,
  startedAt: execution.startedAt,
  finishedAt: execution.finishedAt,
  leaseExpiresAt: execution.leaseExpiresAt,
  result: execution.result,
});

export const registerExecutionRoutes = (
  app: FastifyInstance,
  { projectLookup, jobRepository, executionRepository }: RegisterExecutionRoutesDependencies,
): void => {
  app.get<{ Params: ExecutionParams }>("/api/v1/projects/:projectId/jobs/:jobId/executions", async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    if (!request.params.jobId || !isResourceId(request.params.jobId, "job")) {
      return sendError(request, reply, 404, "JOB_NOT_FOUND");
    }

    const result = await listJobExecutions({
      projectLookup,
      jobRepository,
      executionRepository,
      projectId: request.params.projectId,
      jobId: request.params.jobId,
    });

    if (!result.ok) {
      return sendError(request, reply, 404, result.error);
    }

    return result.executions.map(toResponse);
  });

  app.get<{ Params: ExecutionParams }>("/api/v1/projects/:projectId/executions/:executionId", async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    if (!request.params.executionId || !isResourceId(request.params.executionId, "exe")) {
      return sendError(request, reply, 404, "EXECUTION_NOT_FOUND");
    }

    const result = await getExecution({
      projectLookup,
      jobRepository,
      executionRepository,
      projectId: request.params.projectId,
      executionId: request.params.executionId,
    });

    if (!result.ok) {
      return sendError(request, reply, 404, result.error);
    }

    return toResponse(result.execution);
  });
};
