import type { Migration } from "../../shared/database/types.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

const EXECUTIONS_STATUS_CHECK_CONSTRAINT = "executions_executions_status_check";
export const EXECUTION_CANCELLATION_STATUS_CHECK_CONSTRAINT = "executions_executions_status_check_v2";

export const executionCancellationMigration: Migration = {
  name: "016_execution_cancellation",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      ADD CONSTRAINT ${EXECUTION_CANCELLATION_STATUS_CHECK_CONSTRAINT}
      CHECK (status IN ('created', 'dispatched', 'running', 'succeeded', 'failed', 'abandoned', 'cancelled'))
      NOT VALID
    `);
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      DROP CONSTRAINT ${EXECUTIONS_STATUS_CHECK_CONSTRAINT}
    `);
  },
};
