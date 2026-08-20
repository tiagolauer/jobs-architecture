import type { FastifyInstance } from "fastify";
import { createProject } from "../application/create-project.js";
import { getProject } from "../application/get-project.js";
import type { ProjectRepository } from "../application/project-repository.js";
import { isResourceId } from "../../shared/ids/id.js";
import { sendError } from "../../shared/http/error-handler.js";

type CreateProjectBody = Readonly<{
  slug: string;
}>;

type ProjectParams = Readonly<{
  projectId: string;
}>;

const projectBodySchema = {
  type: "object",
  required: ["slug"],
  additionalProperties: false,
  properties: {
    slug: { type: "string", minLength: 1 },
  },
};

export const registerProjectRoutes = (app: FastifyInstance, projectRepository: ProjectRepository): void => {
  app.post<{ Body: CreateProjectBody }>(
    "/api/v1/projects",
    { schema: { body: projectBodySchema } },
    async (request, reply) => {
      const result = await createProject({ projectRepository, slug: request.body.slug });

      if (!result.ok) {
        return sendError(request, reply, 409, result.error);
      }

      return reply.code(201).send(result.project);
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
};
