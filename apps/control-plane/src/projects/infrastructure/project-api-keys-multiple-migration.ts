import type { Migration } from "../../shared/database/types.js";
import { PROJECT_API_KEYS_TABLE } from "./project-api-keys-migration.js";

export const PROJECT_API_KEYS_PROJECT_INDEX = "projects_api_keys_project_id_idx";

export const projectApiKeysMultipleMigration: Migration = {
  name: "034_project_api_keys_multiple",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${PROJECT_API_KEYS_TABLE}
      DROP CONSTRAINT projects_api_keys_pkey,
      ADD COLUMN id text,
      ADD COLUMN name text NOT NULL DEFAULT 'default'
    `);
    await database.query(`UPDATE ${PROJECT_API_KEYS_TABLE} SET id = 'key_' || gen_random_uuid()`);
    await database.query(`
      ALTER TABLE ${PROJECT_API_KEYS_TABLE}
      ALTER COLUMN id SET NOT NULL,
      ADD PRIMARY KEY (id)
    `);
    await database.query(`
      CREATE INDEX ${PROJECT_API_KEYS_PROJECT_INDEX}
      ON ${PROJECT_API_KEYS_TABLE} (project_id)
    `);
  },
};
