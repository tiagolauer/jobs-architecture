import type { Migration } from "../../shared/database/types.js";

export const DEAD_LETTERS_TABLE = "dead_letters";

export const deadLettersMigration: Migration = {
  name: "036_dead_letters",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${DEAD_LETTERS_TABLE} (
        id text PRIMARY KEY,
        routing_key text NOT NULL,
        message_type text,
        message_id text,
        reason text,
        source_queue text,
        dead_lettered_at timestamptz,
        received_at timestamptz NOT NULL,
        body text NOT NULL,
        body_truncated boolean NOT NULL
      )
    `);
    await database.query(`
      CREATE INDEX dead_letters_received_at_idx ON ${DEAD_LETTERS_TABLE} (received_at DESC, id)
    `);
  },
};
