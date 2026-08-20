import type { Migration } from "../../shared/database/types.js";
import { PROJECTS_TABLE } from "../../projects/infrastructure/projects-migration.js";

export const WORKERS_TABLE = "workers_workers";

export const workersMigration: Migration = {
  name: "create_workers_workers",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${WORKERS_TABLE} (
        id text PRIMARY KEY,
        project_id text NOT NULL REFERENCES ${PROJECTS_TABLE}(id),
        name text NOT NULL CHECK (char_length(btrim(name)) > 0),
        queues text[] NOT NULL CHECK (cardinality(queues) > 0),
        capabilities text[] NOT NULL,
        runtime_version text NOT NULL CHECK (char_length(btrim(runtime_version)) > 0),
        registered_at timestamptz NOT NULL
      )
    `);
  },
};
