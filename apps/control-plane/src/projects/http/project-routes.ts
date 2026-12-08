import type { FastifyInstance } from "fastify";
import { createProject } from "../application/create-project.js";
import { getProject } from "../application/get-project.js";
import { ApiKeyIssueMode, issueProjectApiKey } from "../application/issue-project-api-key.js";
import { listProjectApiKeys, revokeProjectApiKey } from "../application/manage-project-api-keys.js";
import type { ProjectApiKeyRepository } from "../application/project-api-key-repository.js";
import { createProjectLookup } from "../application/project-lookup.js";
import type { ProjectRepository } from "../application/project-repository.js";
import { isResourceId } from "../../shared/ids/id.js";
import { sendError } from "../../shared/http/error-handler.js";
import { pageSizeQuerySchema, parsePageSize } from "../../shared/http/pagination.js";

type CreateProjectBody = Readonly<{
  slug: string;
}>;

type ProjectParams = Readonly<{
  projectId: string;
}>;

type ApiKeyParams = ProjectParams & Readonly<{ keyId: string }>;

type CreateApiKeyBody = Readonly<{
  name: string;
}>;

const apiKeyBodySchema = {
  type: "object",
  required: ["name"],
  additionalProperties: false,
  properties: {
    name: { type: "string", minLength: 1, maxLength: 100 },
  },
};

type ListProjectsQuery = Readonly<{
  limit?: string;
}>;

type RegisterProjectRoutesDependencies = Readonly<{
  projectRepository: ProjectRepository;
  projectApiKeyRepository?: ProjectApiKeyRepository;
}>;

const projectBodySchema = {
  type: "object",
  required: ["slug"],
  additionalProperties: false,
  properties: {
    slug: { type: "string", minLength: 1 },
  },
};

const listProjectsQuerySchema = {
  type: "object",
  additionalProperties: false,
  properties: {
    limit: pageSizeQuerySchema,
  },
};

export const registerProjectRoutes = (
  app: FastifyInstance,
  { projectRepository, projectApiKeyRepository }: RegisterProjectRoutesDependencies,
): void => {
  const projectLookup = createProjectLookup(projectRepository);

  app.post<{ Body: CreateProjectBody }>(
    "/api/v1/projects",
    { schema: { body: projectBodySchema } },
    async (request, reply) => {
      const result = await createProject({ projectRepository, slug: request.body.slug });

      if (!result.ok) {
        return sendError(request, reply, 409, result.error);
      }

      if (!projectApiKeyRepository) {
        return reply.code(201).send(result.project);
      }

      const issued = await issueProjectApiKey({
        projectLookup,
        projectApiKeyRepository,
        projectId: result.project.id,
      });

      if (!issued.ok) {
        return sendError(request, reply, 404, issued.error);
      }

      return reply.code(201).send({ ...result.project, apiKey: issued.apiKey });
    },
  );

  app.get<{ Querystring: ListProjectsQuery }>(
    "/api/v1/projects",
    { schema: { querystring: listProjectsQuerySchema } },
    async (request, reply) => {
      const pageSize = parsePageSize(request.query.limit);

      if (!pageSize.ok) {
        return sendError(request, reply, 400, "VALIDATION_ERROR");
      }

      return { items: await projectRepository.list(pageSize.limit) };
    },
  );

  app.get<{ Params: ProjectParams }>("/api/v1/projects/:projectId", async (request, reply) => {
    if (!isResourceId(request.params.projectId, "prj")) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    const project = await getProject({ projectRepository, projectId: request.params.projectId });

    if (!project) {
      return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
    }

    return project;
  });

  if (projectApiKeyRepository) {
    app.post<{ Params: ProjectParams }>("/api/v1/projects/:projectId/api-key", async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      const issued = await issueProjectApiKey({
        projectLookup,
        projectApiKeyRepository,
        projectId: request.params.projectId,
      });

      if (!issued.ok) {
        return sendError(request, reply, 404, issued.error);
      }

      return reply.code(201).send({ apiKey: issued.apiKey });
    });

    app.get<{ Params: ProjectParams }>("/api/v1/projects/:projectId/api-keys", async (request, reply) => {
      if (!isResourceId(request.params.projectId, "prj")) {
        return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
      }

      const result = await listProjectApiKeys({
        projectLookup,
        projectApiKeyRepository,
        projectId: request.params.projectId,
      });

      if (!result.ok) {
        return sendError(request, reply, 404, result.error);
      }

      return { items: result.keys };
    });

    app.post<{ Params: ProjectParams; Body: CreateApiKeyBody }>(
      "/api/v1/projects/:projectId/api-keys",
      { schema: { body: apiKeyBodySchema } },
      async (request, reply) => {
        if (!isResourceId(request.params.projectId, "prj")) {
          return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
        }

        const issued = await issueProjectApiKey({
          projectLookup,
          projectApiKeyRepository,
          projectId: request.params.projectId,
          name: request.body.name,
          mode: ApiKeyIssueMode.ADD,
        });

        if (!issued.ok) {
          return sendError(request, reply, 404, issued.error);
        }

        return reply.code(201).send({
          id: issued.id,
          name: issued.name,
          createdAt: issued.createdAt,
          apiKey: issued.apiKey,
        });
      },
    );

    app.delete<{ Params: ApiKeyParams }>(
      "/api/v1/projects/:projectId/api-keys/:keyId",
      async (request, reply) => {
        if (!isResourceId(request.params.projectId, "prj")) {
          return sendError(request, reply, 404, "PROJECT_NOT_FOUND");
        }

        if (!isResourceId(request.params.keyId, "key")) {
          return sendError(request, reply, 404, "API_KEY_NOT_FOUND");
        }

        const result = await revokeProjectApiKey({
          projectLookup,
          projectApiKeyRepository,
          projectId: request.params.projectId,
          keyId: request.params.keyId,
        });

        if (!result.ok) {
          return sendError(request, reply, 404, result.error);
        }

        return reply.code(204).send();
      },
    );
  }
};
