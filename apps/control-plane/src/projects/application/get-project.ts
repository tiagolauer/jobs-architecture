import type { Project } from "../domain/project.js";
import type { ProjectRepository } from "./project-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export type GetProjectInput = Readonly<{
  projectRepository: ProjectRepository;
  projectId: string;
  database?: DatabaseSession;
}>;

export const getProject = ({ projectRepository, projectId, database }: GetProjectInput): Promise<Project | undefined> =>
  projectRepository.findById(projectId, database);
