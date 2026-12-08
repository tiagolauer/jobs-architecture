import type { Migration } from "../../database/types.js";
import { EVENTS_OUTBOX_TABLE } from "./events-outbox-migration.js";

export const OUTBOX_PENDING_INDEX = "events_outbox_pending_idx";
export const OUTBOX_PUBLISHED_AT_INDEX = "events_outbox_published_at_idx";

export const outboxRetentionIndexesMigration: Migration = {
  name: "024_outbox_retention_indexes",
  up: async (database) => {
    await database.query(`
      CREATE INDEX ${OUTBOX_PENDING_INDEX}
      ON ${EVENTS_OUTBOX_TABLE} (created_at, id)
      WHERE published_at IS NULL
    `);
    await database.query(`
      CREATE INDEX ${OUTBOX_PUBLISHED_AT_INDEX}
      ON ${EVENTS_OUTBOX_TABLE} (published_at)
      WHERE published_at IS NOT NULL
    `);
  },
};
