import type { Migration } from "../../shared/database/types.js";
import { PROJECTS_TABLE } from "./projects-migration.js";

export const PROJECT_API_KEYS_TABLE = "projects_api_keys";
export const PROJECT_API_KEYS_HASH_UNIQUE_CONSTRAINT = "projects_api_keys_key_hash_key";

export const projectApiKeysMigration: Migration = {
  name: "028_project_api_keys",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${PROJECT_API_KEYS_TABLE} (
        project_id text PRIMARY KEY REFERENCES ${PROJECTS_TABLE}(id),
        key_hash text NOT NULL,
        created_at timestamptz NOT NULL,
        CONSTRAINT ${PROJECT_API_KEYS_HASH_UNIQUE_CONSTRAINT} UNIQUE (key_hash)
      )
    `);
  },
};
