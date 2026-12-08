import type { Database } from "../database/types.js";
import type { Migration } from "../database/types.js";
import { MESSAGING_INBOX_TABLE } from "./messaging-inbox-migration.js";

export const INBOX_PROCESSED_AT_INDEX = "messaging_inbox_processed_at_idx";

export const inboxRetentionIndexMigration: Migration = {
  name: "025_inbox_retention_index",
  up: async (database) => {
    await database.query(`
      CREATE INDEX ${INBOX_PROCESSED_AT_INDEX}
      ON ${MESSAGING_INBOX_TABLE} (processed_at)
      WHERE processed_at IS NOT NULL
    `);
  },
};

export const deleteProcessedInboxMessagesBefore = async (
  database: Database,
  cutoff: Date,
  limit: number,
): Promise<number> => {
  const { rowCount } = await database.query(
    `DELETE FROM ${MESSAGING_INBOX_TABLE}
    WHERE message_id IN (
      SELECT message_id
      FROM ${MESSAGING_INBOX_TABLE}
      WHERE processed_at IS NOT NULL AND processed_at < $1
      ORDER BY processed_at
      LIMIT $2
      FOR UPDATE SKIP LOCKED
    )`,
    [cutoff.toISOString(), limit],
  );

  return rowCount ?? 0;
};
