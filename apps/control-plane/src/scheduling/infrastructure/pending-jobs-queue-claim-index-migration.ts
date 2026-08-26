import { JOBS_TABLE } from "../../jobs/infrastructure/jobs-migration.js";
import type { Migration } from "../../shared/database/types.js";
import { PENDING_JOBS_ACTIVE_INDEX } from "./pending-jobs-active-index-migration.js";

export const pendingJobsQueueClaimIndexMigration: Migration = {
  name: "023_pending_jobs_queue_claim_index",
  up: async (database) => {
    await database.query(`DROP INDEX IF EXISTS ${PENDING_JOBS_ACTIVE_INDEX}`);
    await database.query(`
      CREATE INDEX ${PENDING_JOBS_ACTIVE_INDEX}
      ON ${JOBS_TABLE} (queue_id, created_at, id)
      WHERE status = 'pending'
    `);
  },
};
