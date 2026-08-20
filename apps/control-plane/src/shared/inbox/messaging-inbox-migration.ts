import type { Migration } from "../database/types.js";

export const MESSAGING_INBOX_TABLE = "messaging_inbox";

export const messagingInboxMigration: Migration = {
  name: "009_messaging_inbox",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${MESSAGING_INBOX_TABLE} (
        message_id text PRIMARY KEY,
        message_type text NOT NULL,
        received_at timestamptz NOT NULL DEFAULT now(),
        processed_at timestamptz
      )
    `);
  },
};
