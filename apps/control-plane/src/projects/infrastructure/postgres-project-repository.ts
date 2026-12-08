import type { Database, DatabaseSession } from "../../shared/database/types.js";
import type { Project } from "../domain/project.js";
import type { CreateProjectRepositoryResult, ProjectRepository } from "../application/project-repository.js";
import { PROJECTS_SLUG_UNIQUE_CONSTRAINT, PROJECTS_TABLE } from "./projects-migration.js";

type ProjectRow = Readonly<{
  id: string;
  slug: string;
}>;

const isDuplicateSlugError = (error: unknown): boolean =>
  typeof error === "object" &&
  error !== null &&
  "code" in error &&
  error.code === "23505" &&
  "constraint" in error &&
  error.constraint === PROJECTS_SLUG_UNIQUE_CONSTRAINT;

export class PostgresProjectRepository implements ProjectRepository {
  constructor(private readonly database: Database) {}

  async create(project: Project): Promise<CreateProjectRepositoryResult> {
    try {
      await this.database.query(`INSERT INTO ${PROJECTS_TABLE} (id, slug) VALUES ($1, $2)`, [project.id, project.slug]);
    } catch (error) {
      if (isDuplicateSlugError(error)) {
        return { ok: false, error: "PROJECT_SLUG_ALREADY_EXISTS" };
      }

      throw error;
    }

    return { ok: true };
  }

  async findById(id: string, database: DatabaseSession = this.database): Promise<Project | undefined> {
    const { rows } = await database.query<ProjectRow>(
      `SELECT id, slug FROM ${PROJECTS_TABLE} WHERE id = $1`,
      [id],
    );

    return rows[0];
  }

  async list(limit: number): Promise<readonly Project[]> {
    const { rows } = await this.database.query<ProjectRow>(
      `SELECT id, slug FROM ${PROJECTS_TABLE} ORDER BY slug LIMIT $1`,
      [limit],
    );

    return rows;
  }
}
