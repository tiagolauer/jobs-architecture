import type { Migration } from "../../shared/database/types.js";
import { TERMINAL_JOB_STATUSES } from "../domain/job-status.js";
import { JOB_EVENTS_TABLE } from "./job-events-migration.js";
import { JOBS_TABLE } from "./jobs-migration.js";

export const JOBS_FINISHED_AT_INDEX = "jobs_jobs_finished_at_idx";

export const jobFinishedAtMigration: Migration = {
  name: "038_job_finished_at",
  up: async (database) => {
    await database.query(`ALTER TABLE ${JOBS_TABLE} ADD COLUMN finished_at timestamptz`);
    await database.query(
      `UPDATE ${JOBS_TABLE} AS jobs
      SET finished_at = COALESCE(
        (SELECT max(events.occurred_at) FROM ${JOB_EVENTS_TABLE} AS events WHERE events.job_id = jobs.id),
        jobs.created_at
      )
      WHERE jobs.status = ANY($1::text[])`,
      [TERMINAL_JOB_STATUSES],
    );
    await database.query(`
      CREATE INDEX ${JOBS_FINISHED_AT_INDEX}
      ON ${JOBS_TABLE} (finished_at)
      WHERE finished_at IS NOT NULL
    `);
  },
};
