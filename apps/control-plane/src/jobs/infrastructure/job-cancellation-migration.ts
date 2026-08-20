import type { Migration } from "../../shared/database/types.js";
import { JOBS_TABLE } from "./jobs-migration.js";

const JOBS_STATUS_CHECK_CONSTRAINT = "jobs_jobs_status_check";
export const JOB_CANCELLATION_STATUS_CHECK_CONSTRAINT = "jobs_jobs_status_check_v2";

export const jobCancellationMigration: Migration = {
  name: "014_job_cancellation",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOBS_TABLE}
      ADD CONSTRAINT ${JOB_CANCELLATION_STATUS_CHECK_CONSTRAINT}
      CHECK (status IN ('scheduled', 'pending', 'queued', 'running', 'cancelling', 'retrying', 'succeeded', 'failed', 'dead', 'cancelled'))
      NOT VALID
    `);
    await database.query(`ALTER TABLE ${JOBS_TABLE} DROP CONSTRAINT ${JOBS_STATUS_CHECK_CONSTRAINT}`);
  },
};
