import type { Migration } from "../../shared/database/types.js";
import { JOB_EVENTS_TERMINAL_CONFLICT_CHECK_CONSTRAINT } from "./job-event-terminal-conflict-migration.js";
import { JOB_EVENTS_TABLE } from "./job-events-migration.js";

export const jobEventTerminalConflictValidationMigration: Migration = {
  name: "019_validate_job_event_terminal_conflict",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOB_EVENTS_TABLE}
      VALIDATE CONSTRAINT ${JOB_EVENTS_TERMINAL_CONFLICT_CHECK_CONSTRAINT}
    `);
  },
};
