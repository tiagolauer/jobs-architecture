import type { Database } from "../../shared/database/types.js";
import type { ProjectApiKeyRepository } from "../application/project-api-key-repository.js";
import { PROJECT_API_KEYS_TABLE } from "./project-api-keys-migration.js";

type ProjectApiKeyRow = Readonly<{
  project_id: string;
}>;

export class PostgresProjectApiKeyRepository implements ProjectApiKeyRepository {
  constructor(private readonly database: Database) {}

  async save(projectId: string, keyHash: string, createdAt: string): Promise<void> {
    await this.database.query(
      `INSERT INTO ${PROJECT_API_KEYS_TABLE} (project_id, key_hash, created_at)
      VALUES ($1, $2, $3)
      ON CONFLICT (project_id) DO UPDATE SET key_hash = EXCLUDED.key_hash, created_at = EXCLUDED.created_at`,
      [projectId, keyHash, createdAt],
    );
  }

  async findProjectIdByHash(keyHash: string): Promise<string | undefined> {
    const { rows } = await this.database.query<ProjectApiKeyRow>(
      `SELECT project_id FROM ${PROJECT_API_KEYS_TABLE} WHERE key_hash = $1`,
      [keyHash],
    );

    return rows[0]?.project_id;
  }
}
