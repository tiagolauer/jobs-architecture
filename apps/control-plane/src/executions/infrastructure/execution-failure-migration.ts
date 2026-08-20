import type { Migration } from "../../shared/database/types.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

export const executionFailureMigration: Migration = {
  name: "add_executions_executions_failure",
  up: async (database) => {
    await database.query(`ALTER TABLE ${EXECUTIONS_TABLE} ADD COLUMN error jsonb`);
  },
};
