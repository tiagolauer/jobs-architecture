import type { Migration } from "../../shared/database/types.js";
import { WORKERS_TABLE } from "./workers-migration.js";

export const workerProtocolRevisionMigration: Migration = {
  name: "035_worker_protocol_revision",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${WORKERS_TABLE}
      ADD COLUMN protocol_revision integer CHECK (protocol_revision IS NULL OR protocol_revision > 0)
    `);
  },
};
