import type { Database } from "../../shared/database/types.js";
import type { ProjectApiKeyRepository } from "../application/project-api-key-repository.js";
import type { ProjectApiKey } from "../domain/api-key.js";
import { PROJECT_API_KEYS_TABLE } from "./project-api-keys-migration.js";

type ProjectApiKeyRow = Readonly<{
  id: string;
  project_id: string;
  name: string;
  key_hash: string;
  created_at: Date;
}>;

const toProjectApiKey = (row: ProjectApiKeyRow): ProjectApiKey => ({
  id: row.id,
  projectId: row.project_id,
  name: row.name,
  keyHash: row.key_hash,
  createdAt: row.created_at.toISOString(),
});

const INSERT_KEY = `INSERT INTO ${PROJECT_API_KEYS_TABLE} (id, project_id, name, key_hash, created_at)
  VALUES ($1, $2, $3, $4, $5)`;

const toInsertValues = (key: ProjectApiKey): readonly string[] =>
  [key.id, key.projectId, key.name, key.keyHash, key.createdAt];

export class PostgresProjectApiKeyRepository implements ProjectApiKeyRepository {
  constructor(private readonly database: Database) {}

  async add(key: ProjectApiKey): Promise<void> {
    await this.database.query(INSERT_KEY, [...toInsertValues(key)]);
  }

  async replaceAll(key: ProjectApiKey): Promise<void> {
    const client = await this.database.connect();

    try {
      await client.query("BEGIN");
      await client.query(`DELETE FROM ${PROJECT_API_KEYS_TABLE} WHERE project_id = $1`, [key.projectId]);
      await client.query(INSERT_KEY, [...toInsertValues(key)]);
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }

  async listByProject(projectId: string): Promise<readonly ProjectApiKey[]> {
    const { rows } = await this.database.query<ProjectApiKeyRow>(
      `SELECT id, project_id, name, key_hash, created_at
      FROM ${PROJECT_API_KEYS_TABLE}
      WHERE project_id = $1
      ORDER BY created_at, id`,
      [projectId],
    );

    return rows.map(toProjectApiKey);
  }

  async remove(projectId: string, keyId: string): Promise<boolean> {
    const { rowCount } = await this.database.query(
      `DELETE FROM ${PROJECT_API_KEYS_TABLE} WHERE project_id = $1 AND id = $2`,
      [projectId, keyId],
    );

    return rowCount === 1;
  }

  async findProjectIdByHash(keyHash: string): Promise<string | undefined> {
    const { rows } = await this.database.query<Pick<ProjectApiKeyRow, "project_id">>(
      `SELECT project_id FROM ${PROJECT_API_KEYS_TABLE} WHERE key_hash = $1`,
      [keyHash],
    );

    return rows[0]?.project_id;
  }
}
