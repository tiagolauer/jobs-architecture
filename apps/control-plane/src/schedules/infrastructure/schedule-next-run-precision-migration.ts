import type { Migration } from "../../shared/database/types.js";
import { SCHEDULES_TABLE } from "./schedules-migration.js";

export const scheduleNextRunPrecisionMigration: Migration = {
  name: "041_schedule_next_run_millisecond_precision",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${SCHEDULES_TABLE}
      ALTER COLUMN next_run_at TYPE timestamptz(3)
    `);
  },
};
