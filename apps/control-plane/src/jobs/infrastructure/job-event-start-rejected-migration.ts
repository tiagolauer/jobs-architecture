import type { Migration } from "../../shared/database/types.js";
import { JOB_EVENTS_EXECUTION_REDELIVERED_CHECK_CONSTRAINT } from "./job-event-execution-redelivered-migration.js";
import { JOB_EVENTS_TABLE } from "./job-events-migration.js";

export const JOB_EVENTS_START_REJECTED_CHECK_CONSTRAINT = "job_events_type_check_v4";

export const jobEventStartRejectedMigration: Migration = {
  name: "032_job_event_start_rejected",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOB_EVENTS_TABLE}
      ADD CONSTRAINT ${JOB_EVENTS_START_REJECTED_CHECK_CONSTRAINT}
      CHECK (type IN (
        'JOB_QUEUED',
        'EXECUTION_REDELIVERED',
        'EXECUTION_STARTED',
        'EXECUTION_START_REJECTED',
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
      DROP CONSTRAINT ${JOB_EVENTS_EXECUTION_REDELIVERED_CHECK_CONSTRAINT}
    `);
  },
};

export const jobEventStartRejectedValidationMigration: Migration = {
  name: "033_validate_job_event_start_rejected",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOB_EVENTS_TABLE}
      VALIDATE CONSTRAINT ${JOB_EVENTS_START_REJECTED_CHECK_CONSTRAINT}
    `);
  },
};
