import type { Migration } from "../../shared/database/types.js";
import { PROJECTS_TABLE } from "../../projects/infrastructure/projects-migration.js";
import { JOBS_TABLE } from "./jobs-migration.js";

export const IDEMPOTENCY_KEYS_TABLE = "jobs_idempotency_keys";
export const IDEMPOTENCY_KEYS_PROJECT_ID_KEY_UNIQUE_CONSTRAINT = "jobs_idempotency_keys_project_id_key_key";

export const idempotencyMigration: Migration = {
  name: "create_jobs_idempotency_keys",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${IDEMPOTENCY_KEYS_TABLE} (
        project_id text NOT NULL REFERENCES ${PROJECTS_TABLE}(id),
        key text NOT NULL,
        job_id text NOT NULL REFERENCES ${JOBS_TABLE}(id),
        request_hash text NOT NULL,
        created_at timestamptz NOT NULL,
        CONSTRAINT ${IDEMPOTENCY_KEYS_PROJECT_ID_KEY_UNIQUE_CONSTRAINT} UNIQUE (project_id, key)
      )
    `);
  },
};
