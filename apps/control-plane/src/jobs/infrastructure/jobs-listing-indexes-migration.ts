import type { Migration } from "../../shared/database/types.js";
import { TERMINAL_JOB_STATUSES } from "../domain/job-status.js";
import { JOBS_TABLE } from "./jobs-migration.js";

export const JOBS_PROJECT_CREATED_AT_INDEX = "jobs_jobs_project_created_at_idx";
export const JOBS_UNFINISHED_INDEX = "jobs_jobs_unfinished_idx";

const TERMINAL_STATUS_LIST = TERMINAL_JOB_STATUSES.map((status) => `'${status}'`).join(", ");

export const jobsListingIndexesMigration: Migration = {
  name: "027_jobs_listing_indexes",
  up: async (database) => {
    await database.query(`
      CREATE INDEX ${JOBS_PROJECT_CREATED_AT_INDEX}
      ON ${JOBS_TABLE} (project_id, created_at DESC, id DESC)
    `);
    await database.query(`
      CREATE INDEX ${JOBS_UNFINISHED_INDEX}
      ON ${JOBS_TABLE} (queue_id, status)
      WHERE status NOT IN (${TERMINAL_STATUS_LIST})
    `);
  },
};
