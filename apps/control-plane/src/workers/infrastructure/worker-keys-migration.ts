import { PROJECTS_TABLE } from "../../projects/infrastructure/projects-migration.js";
import type { Migration } from "../../shared/database/types.js";

export const WORKER_KEYS_TABLE = "project_worker_keys";

export const workerKeysMigration: Migration = {
  name: "040_project_worker_keys",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${WORKER_KEYS_TABLE} (
        project_id text PRIMARY KEY REFERENCES ${PROJECTS_TABLE}(id),
        version integer NOT NULL CHECK (version > 0),
        rotated_at timestamptz NOT NULL
      )
    `);
  },
};
