import type { Migration } from "../../shared/database/types.js";
import { EXECUTION_CANCELLATION_STATUS_CHECK_CONSTRAINT } from "./execution-cancellation-migration.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

export const EXECUTION_TIMEOUT_STATUS_CHECK_CONSTRAINT = "executions_executions_status_check_v3";

export const executionTimeoutMigration: Migration = {
  name: "020_execution_timeout",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      ADD CONSTRAINT ${EXECUTION_TIMEOUT_STATUS_CHECK_CONSTRAINT}
      CHECK (status IN ('created', 'dispatched', 'running', 'succeeded', 'failed', 'timed_out', 'abandoned', 'cancelled'))
      NOT VALID
    `);
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      DROP CONSTRAINT ${EXECUTION_CANCELLATION_STATUS_CHECK_CONSTRAINT}
    `);
  },
};
