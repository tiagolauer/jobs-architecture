import type { Migration } from "../../shared/database/types.js";
import { PROJECTS_TABLE } from "../../projects/infrastructure/projects-migration.js";
import { QUEUES_TABLE } from "../../queues/infrastructure/queues-migration.js";

export const JOBS_TABLE = "jobs_jobs";
export const JOBS_PROJECT_ID_ID_INDEX = "jobs_jobs_project_id_id_idx";
export const JOBS_QUEUE_ID_STATUS_SCHEDULED_AT_INDEX = "jobs_jobs_queue_id_status_scheduled_at_idx";

export const jobsMigration: Migration = {
  name: "create_jobs_jobs",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${JOBS_TABLE} (
        id text PRIMARY KEY,
        project_id text NOT NULL REFERENCES ${PROJECTS_TABLE}(id),
        queue_id text NOT NULL REFERENCES ${QUEUES_TABLE}(id),
        type text NOT NULL,
        payload jsonb NOT NULL,
        options jsonb NOT NULL,
        status text NOT NULL CHECK (status IN ('scheduled', 'pending', 'queued', 'running', 'succeeded', 'failed', 'cancelled')),
        scheduled_at timestamptz,
        created_at timestamptz NOT NULL
      )
    `);
    await database.query(`CREATE INDEX ${JOBS_PROJECT_ID_ID_INDEX} ON ${JOBS_TABLE} (project_id, id)`);
    await database.query(
      `CREATE INDEX ${JOBS_QUEUE_ID_STATUS_SCHEDULED_AT_INDEX} ON ${JOBS_TABLE} (queue_id, status, scheduled_at)`,
    );
  },
};
