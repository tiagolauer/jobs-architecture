import type { Project } from "../domain/project.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export type ProjectSlugAlreadyExistsError = Readonly<{
  ok: false;
  error: "PROJECT_SLUG_ALREADY_EXISTS";
}>;

export type CreateProjectRepositoryResult = Readonly<{ ok: true }> | ProjectSlugAlreadyExistsError;

export interface ProjectRepository {
  create(project: Project): Promise<CreateProjectRepositoryResult>;
  findById(id: string, database?: DatabaseSession): Promise<Project | undefined>;
  list(limit: number): Promise<readonly Project[]>;
}
