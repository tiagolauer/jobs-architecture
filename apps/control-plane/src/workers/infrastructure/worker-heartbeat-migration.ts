import type { Migration } from "../../shared/database/types.js";
import { WORKERS_TABLE } from "./workers-migration.js";

export const workerHeartbeatMigration: Migration = {
  name: "012_worker_heartbeat",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${WORKERS_TABLE}
      ADD COLUMN last_heartbeat timestamptz
    `);
  },
};
