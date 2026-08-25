import type { Migration } from "../../shared/database/types.js";
import { QUEUES_TABLE } from "./queues-migration.js";

export const QUEUE_STATUS_CHECK_CONSTRAINT = "queues_queues_status_check";

export const queueStatusMigration: Migration = {
  name: "add_queue_operational_status",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${QUEUES_TABLE} ADD COLUMN IF NOT EXISTS status text;
      UPDATE ${QUEUES_TABLE}
      SET status = CASE WHEN enabled THEN 'ACTIVE' ELSE 'PAUSED' END
      WHERE status IS NULL;
      ALTER TABLE ${QUEUES_TABLE} ALTER COLUMN status SET NOT NULL;
      ALTER TABLE ${QUEUES_TABLE} DROP CONSTRAINT IF EXISTS ${QUEUE_STATUS_CHECK_CONSTRAINT};
      ALTER TABLE ${QUEUES_TABLE}
        ADD CONSTRAINT ${QUEUE_STATUS_CHECK_CONSTRAINT}
        CHECK (status IN ('ACTIVE', 'PAUSED')) NOT VALID;
      ALTER TABLE ${QUEUES_TABLE} DROP COLUMN enabled;
      ALTER TABLE ${QUEUES_TABLE}
        ADD COLUMN enabled boolean GENERATED ALWAYS AS (status = 'ACTIVE') STORED;
    `);
  },
};
