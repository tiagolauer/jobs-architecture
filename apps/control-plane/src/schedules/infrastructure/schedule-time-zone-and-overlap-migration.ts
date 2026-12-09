import type { Migration } from "../../shared/database/types.js";
import { SCHEDULES_TABLE } from "./schedules-migration.js";

export const scheduleTimeZoneAndOverlapMigration: Migration = {
  name: "043_schedule_time_zone_and_overlap",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${SCHEDULES_TABLE}
      ADD COLUMN time_zone text NOT NULL DEFAULT 'UTC',
      ADD COLUMN overlap_policy text NOT NULL DEFAULT 'allow' CHECK (overlap_policy IN ('allow', 'skip')),
      ADD COLUMN last_job_id text,
      ADD COLUMN last_skipped_at timestamptz(3)
    `);
  },
};
