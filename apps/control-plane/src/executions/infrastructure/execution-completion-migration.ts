import type { Migration } from "../../shared/database/types.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

export const executionCompletionMigration: Migration = {
  name: "add_executions_executions_completion",
  up: async (database) => {
    await database.query(`ALTER TABLE ${EXECUTIONS_TABLE} ADD COLUMN finished_at timestamptz, ADD COLUMN result jsonb`);
  },
};
