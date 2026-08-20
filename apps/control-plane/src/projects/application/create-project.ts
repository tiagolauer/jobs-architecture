import { createProject as createProjectEntity } from "../domain/project.js";
import type { Project } from "../domain/project.js";
import type { ProjectRepository, ProjectSlugAlreadyExistsError } from "./project-repository.js";

export type CreateProjectResult = ProjectSlugAlreadyExistsError | Readonly<{ ok: true; project: Project }>;

export type CreateProjectServiceInput = Readonly<{
  projectRepository: ProjectRepository;
  slug: string;
}>;

export const createProject = async ({
  projectRepository,
  slug,
}: CreateProjectServiceInput): Promise<CreateProjectResult> => {
  const project = createProjectEntity({ slug });
  const result = await projectRepository.create(project);

  if (!result.ok) {
    return result;
  }

  return { ok: true, project };
};
