import { PROJECTS_TABLE } from "../../projects/infrastructure/projects-migration.js";
import { QUEUES_TABLE } from "../../queues/infrastructure/queues-migration.js";
import type { Migration } from "../../shared/database/types.js";

export const SCHEDULES_TABLE = "job_schedules";
export const SCHEDULES_PROJECT_ID_NAME_UNIQUE_CONSTRAINT = "job_schedules_project_id_name_key";

export const schedulesMigration: Migration = {
  name: "039_job_schedules",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${SCHEDULES_TABLE} (
        id text PRIMARY KEY,
        project_id text NOT NULL REFERENCES ${PROJECTS_TABLE}(id),
        queue_id text NOT NULL REFERENCES ${QUEUES_TABLE}(id),
        name text NOT NULL CHECK (char_length(btrim(name)) > 0),
        cron text NOT NULL,
        job_type text NOT NULL,
        payload jsonb NOT NULL,
        options jsonb NOT NULL,
        enabled boolean NOT NULL DEFAULT true,
        next_run_at timestamptz NOT NULL,
        last_run_at timestamptz,
        created_at timestamptz NOT NULL,
        CONSTRAINT ${SCHEDULES_PROJECT_ID_NAME_UNIQUE_CONSTRAINT} UNIQUE (project_id, name)
      )
    `);
    await database.query(`
      CREATE INDEX job_schedules_due_idx ON ${SCHEDULES_TABLE} (next_run_at) WHERE enabled
    `);
  },
};
