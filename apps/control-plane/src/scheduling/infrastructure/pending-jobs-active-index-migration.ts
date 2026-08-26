import { JOBS_TABLE } from "../../jobs/infrastructure/jobs-migration.js";
import type { Migration } from "../../shared/database/types.js";

export const PENDING_JOBS_ACTIVE_INDEX = "jobs_jobs_pending_active_idx";

export const pendingJobsActiveIndexMigration: Migration = {
  name: "022_pending_jobs_active_index",
  up: async (database) => {
    await database.query(`
      CREATE INDEX ${PENDING_JOBS_ACTIVE_INDEX}
      ON ${JOBS_TABLE} (created_at, id)
      WHERE status = 'pending'
    `);
  },
};
