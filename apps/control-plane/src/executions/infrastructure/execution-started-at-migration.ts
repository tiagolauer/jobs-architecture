import type { Migration } from "../../shared/database/types.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

export const executionStartedAtMigration: Migration = {
  name: "add_executions_executions_started_at",
  up: async (database) => {
    await database.query(`ALTER TABLE ${EXECUTIONS_TABLE} ADD COLUMN started_at timestamptz`);
  },
};
