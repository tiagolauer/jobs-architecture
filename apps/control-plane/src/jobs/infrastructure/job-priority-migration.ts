import type { Migration } from "../../shared/database/types.js";
import { JOBS_TABLE } from "./jobs-migration.js";

export const JOBS_PENDING_PRIORITY_INDEX = "jobs_jobs_pending_priority_idx";

export const jobPriorityMigration: Migration = {
  name: "037_job_priority",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOBS_TABLE}
      ADD COLUMN priority integer
      GENERATED ALWAYS AS (COALESCE((options->>'priority')::integer, 0)) STORED
    `);
    await database.query(`
      CREATE INDEX ${JOBS_PENDING_PRIORITY_INDEX}
      ON ${JOBS_TABLE} (queue_id, priority DESC, created_at, id)
      WHERE status = 'pending'
    `);
  },
};
