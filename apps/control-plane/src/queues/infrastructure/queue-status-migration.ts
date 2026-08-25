import type { Migration } from "../../shared/database/types.js";
import { QUEUES_TABLE } from "./queues-migration.js";

export const queueStatusMigration: Migration = {
  name: "add_queue_operational_status",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${QUEUES_TABLE}
        ADD COLUMN IF NOT EXISTS status text
        GENERATED ALWAYS AS (CASE WHEN enabled THEN 'ACTIVE' ELSE 'PAUSED' END) STORED;
    `);
  },
};
