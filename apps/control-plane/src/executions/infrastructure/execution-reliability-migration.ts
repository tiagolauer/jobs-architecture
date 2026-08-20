import type { Migration } from "../../shared/database/types.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

const EXECUTIONS_STATUS_CHECK_CONSTRAINT = "executions_executions_status_check";

export const executionReliabilityMigration: Migration = {
  name: "007_execution_reliability",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      DROP CONSTRAINT ${EXECUTIONS_STATUS_CHECK_CONSTRAINT},
      ADD CONSTRAINT ${EXECUTIONS_STATUS_CHECK_CONSTRAINT}
      CHECK (status IN ('created', 'dispatched', 'running', 'succeeded', 'failed', 'abandoned'))
    `);
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      ADD COLUMN lease_id text,
      ADD COLUMN lease_expires_at timestamptz,
      ADD COLUMN fencing_token integer
    `);
    await database.query(`
      UPDATE ${EXECUTIONS_TABLE}
      SET lease_id = CONCAT('lease_', SUBSTRING(id FROM 5)),
          fencing_token = attempt
    `);
    await database.query(`
      ALTER TABLE ${EXECUTIONS_TABLE}
      ALTER COLUMN lease_id SET NOT NULL,
      ALTER COLUMN fencing_token SET NOT NULL
    `);
  },
};
