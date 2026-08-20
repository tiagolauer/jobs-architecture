import type { Project } from "../domain/project.js";
import { getProject } from "./get-project.js";
import type { ProjectRepository } from "./project-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export interface ProjectLookup {
  getById(projectId: string, database?: DatabaseSession): Promise<Project | undefined>;
}

export const createProjectLookup = (projectRepository: ProjectRepository): ProjectLookup => ({
  getById: (projectId, database) => getProject({ projectRepository, projectId, database }),
});
