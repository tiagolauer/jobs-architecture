import type { Migration } from "../../shared/database/types.js";
import { JOB_EVENTS_TERMINAL_CONFLICT_CHECK_CONSTRAINT } from "./job-event-terminal-conflict-migration.js";
import { JOB_EVENTS_TABLE } from "./job-events-migration.js";

export const JOB_EVENTS_EXECUTION_REDELIVERED_CHECK_CONSTRAINT = "job_events_type_check_v3";

export const jobEventExecutionRedeliveredMigration: Migration = {
  name: "030_job_event_execution_redelivered",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOB_EVENTS_TABLE}
      ADD CONSTRAINT ${JOB_EVENTS_EXECUTION_REDELIVERED_CHECK_CONSTRAINT}
      CHECK (type IN (
        'JOB_QUEUED',
        'EXECUTION_REDELIVERED',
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
      DROP CONSTRAINT ${JOB_EVENTS_TERMINAL_CONFLICT_CHECK_CONSTRAINT}
    `);
  },
};

export const jobEventExecutionRedeliveredValidationMigration: Migration = {
  name: "031_validate_job_event_execution_redelivered",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOB_EVENTS_TABLE}
      VALIDATE CONSTRAINT ${JOB_EVENTS_EXECUTION_REDELIVERED_CHECK_CONSTRAINT}
    `);
  },
};
