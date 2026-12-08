import type { Database } from "../../shared/database/types.js";
import type { WorkerKeyRepository, WorkerKeyRotation } from "../application/worker-key-repository.js";
import { NO_WORKER_KEY_VERSION } from "../domain/worker-key.js";
import { WORKER_KEYS_TABLE } from "./worker-keys-migration.js";

type WorkerKeyRow = Readonly<{
  version: number;
  rotated_at: Date;
}>;

export class PostgresWorkerKeyRepository implements WorkerKeyRepository {
  constructor(private readonly database: Database) {}

  async getVersion(projectId: string): Promise<number> {
    const { rows } = await this.database.query<Pick<WorkerKeyRow, "version">>(
      `SELECT version FROM ${WORKER_KEYS_TABLE} WHERE project_id = $1`,
      [projectId],
    );

    return rows[0]?.version ?? NO_WORKER_KEY_VERSION;
  }

  async rotate(projectId: string, rotatedAt: Date): Promise<WorkerKeyRotation> {
    const { rows } = await this.database.query<WorkerKeyRow>(
      `INSERT INTO ${WORKER_KEYS_TABLE} (project_id, version, rotated_at)
      VALUES ($1, 1, $2)
      ON CONFLICT (project_id) DO UPDATE
      SET version = ${WORKER_KEYS_TABLE}.version + 1, rotated_at = EXCLUDED.rotated_at
      RETURNING version, rotated_at`,
      [projectId, rotatedAt.toISOString()],
    );
    const row = rows[0];

    if (!row) {
      throw new Error(`Worker key rotation returned no row for project ${projectId}`);
    }

    return { version: row.version, rotatedAt: row.rotated_at.toISOString() };
  }
}
