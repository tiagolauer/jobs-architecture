import type { Migration } from "../../shared/database/types.js";
import { JOB_EVENTS_TABLE, JOB_EVENTS_TYPE_CHECK_CONSTRAINT } from "./job-events-migration.js";

export const JOB_EVENTS_TERMINAL_CONFLICT_CHECK_CONSTRAINT = "job_events_type_check_v2";

export const jobEventTerminalConflictMigration: Migration = {
  name: "018_job_event_terminal_conflict",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOB_EVENTS_TABLE}
      ADD CONSTRAINT ${JOB_EVENTS_TERMINAL_CONFLICT_CHECK_CONSTRAINT}
      CHECK (type IN (
        'JOB_QUEUED',
        'EXECUTION_STARTED',
        'EXECUTION_FAILED',
        'EXECUTION_ABANDONED',
        'RETRY_SCHEDULED',
        'EXECUTION_SUCCEEDED',
        'EXECUTION_TERMINAL_CONFLICT',
        'JOB_DEAD'
      ))
      NOT VALID
    `);
    await database.query(`
      ALTER TABLE ${JOB_EVENTS_TABLE}
      DROP CONSTRAINT ${JOB_EVENTS_TYPE_CHECK_CONSTRAINT}
    `);
  },
};
