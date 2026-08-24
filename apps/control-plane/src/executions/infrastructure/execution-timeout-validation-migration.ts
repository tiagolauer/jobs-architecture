import type { Migration } from "../../shared/database/types.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";
import { EXECUTION_TIMEOUT_STATUS_CHECK_CONSTRAINT } from "./execution-timeout-migration.js";

export const executionTimeoutValidationMigration: Migration = {
  name: "021_validate_execution_timeout",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      VALIDATE CONSTRAINT ${EXECUTION_TIMEOUT_STATUS_CHECK_CONSTRAINT}
    `);
  },
};
