import type { Migration } from "../../shared/database/types.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

const ATTEMPT_CHECK_CONSTRAINT = "executions_executions_attempt_check";
const POSITIVE_ATTEMPT_CHECK_CONSTRAINT = "executions_executions_attempt_positive_check";

export const executionAttemptsMigration: Migration = {
  name: "011_execution_attempts",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      DROP CONSTRAINT IF EXISTS ${ATTEMPT_CHECK_CONSTRAINT},
      ADD CONSTRAINT ${POSITIVE_ATTEMPT_CHECK_CONSTRAINT} CHECK (attempt > 0)
    `);
  },
};
