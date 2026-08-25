import type { Migration } from "../../shared/database/types.js";
import { PROJECTS_TABLE } from "../../projects/infrastructure/projects-migration.js";

export const QUEUES_TABLE = "queues_queues";
export const QUEUES_PROJECT_NAME_UNIQUE_CONSTRAINT = "queues_queues_project_id_name_key";

export const queuesMigration: Migration = {
  name: "create_queues_queues",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${QUEUES_TABLE} (
        id text PRIMARY KEY,
        project_id text NOT NULL REFERENCES ${PROJECTS_TABLE}(id),
        name text NOT NULL CHECK (char_length(name) > 0),
        concurrency integer NOT NULL CHECK (concurrency >= 1),
        max_attempts integer NOT NULL CHECK (max_attempts >= 1),
        timeout_ms integer NOT NULL CHECK (timeout_ms >= 1),
        retry_strategy text NOT NULL CHECK (retry_strategy IN ('fixed', 'exponential')),
        retry_base_delay_ms integer NOT NULL CHECK (retry_base_delay_ms >= 0),
        enabled boolean NOT NULL,
        status text GENERATED ALWAYS AS (CASE WHEN enabled THEN 'ACTIVE' ELSE 'PAUSED' END) STORED,
        created_at timestamptz NOT NULL,
        CONSTRAINT ${QUEUES_PROJECT_NAME_UNIQUE_CONSTRAINT} UNIQUE (project_id, name)
      )
    `);
  },
};
