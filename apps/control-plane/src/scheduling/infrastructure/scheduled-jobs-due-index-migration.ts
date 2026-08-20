import { JOBS_TABLE } from "../../jobs/infrastructure/jobs-migration.js";
import type { Migration } from "../../shared/database/types.js";

export const SCHEDULED_JOBS_DUE_INDEX = "jobs_jobs_scheduled_due_idx";

export const scheduledJobsDueIndexMigration: Migration = {
  name: "013_scheduled_jobs_due_index",
  up: async (database) => {
    await database.query(`
      CREATE INDEX ${SCHEDULED_JOBS_DUE_INDEX}
      ON ${JOBS_TABLE} (scheduled_at, id)
      WHERE status = 'scheduled'
    `);
  },
};
