import type { Migration } from "../../shared/database/types.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

export const EXECUTIONS_STALE_DISPATCH_INDEX = "executions_stale_dispatch_idx";

export const executionDispatchRequestedAtMigration: Migration = {
  name: "029_execution_dispatch_requested_at",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      ADD COLUMN dispatch_requested_at timestamptz NOT NULL DEFAULT now()
    `);
    await database.query(`
      CREATE INDEX ${EXECUTIONS_STALE_DISPATCH_INDEX}
      ON ${EXECUTIONS_TABLE} (dispatch_requested_at, id)
      WHERE status = 'dispatched'
    `);
  },
};
