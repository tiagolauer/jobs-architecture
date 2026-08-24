import type { Migration } from "../../shared/database/types.js";
import { EXECUTION_CANCELLATION_STATUS_CHECK_CONSTRAINT } from "./execution-cancellation-migration.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

export const executionCancellationValidationMigration: Migration = {
  name: "017_validate_execution_cancellation",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      VALIDATE CONSTRAINT ${EXECUTION_CANCELLATION_STATUS_CHECK_CONSTRAINT}
    `);
  },
};
