import type { Migration } from "../../shared/database/types.js";
import { JOBS_TABLE } from "./jobs-migration.js";

const JOBS_STATUS_CHECK_CONSTRAINT = "jobs_jobs_status_check";

export const jobRetryLifecycleMigration: Migration = {
  name: "010_job_retry_lifecycle",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOBS_TABLE}
      ADD COLUMN next_attempt_at timestamptz,
      DROP CONSTRAINT ${JOBS_STATUS_CHECK_CONSTRAINT},
      ADD CONSTRAINT ${JOBS_STATUS_CHECK_CONSTRAINT}
      CHECK (status IN ('scheduled', 'pending', 'queued', 'running', 'retrying', 'succeeded', 'failed', 'dead', 'cancelled'))
    `);
  },
};
