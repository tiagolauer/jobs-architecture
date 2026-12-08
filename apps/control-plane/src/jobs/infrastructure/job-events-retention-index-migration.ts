import type { Migration } from "../../shared/database/types.js";
import { JOB_EVENTS_TABLE } from "./job-events-migration.js";

export const JOB_EVENTS_OCCURRED_AT_INDEX = "job_events_occurred_at_idx";

export const jobEventsRetentionIndexMigration: Migration = {
  name: "026_job_events_retention_index",
  up: async (database) => {
    await database.query(`
      CREATE INDEX ${JOB_EVENTS_OCCURRED_AT_INDEX}
      ON ${JOB_EVENTS_TABLE} (occurred_at)
    `);
  },
};
