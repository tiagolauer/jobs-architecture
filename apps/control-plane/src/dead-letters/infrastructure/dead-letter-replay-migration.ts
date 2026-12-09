import type { Migration } from "../../shared/database/types.js";
import { DEAD_LETTERS_TABLE } from "./dead-letters-migration.js";

export const deadLetterReplayMigration: Migration = {
  name: "044_dead_letter_replay",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${DEAD_LETTERS_TABLE}
      ADD COLUMN signature text,
      ADD COLUMN replayed_at timestamptz(3)
    `);
    await database.query(`
      CREATE INDEX dead_letters_reason_received_at_idx ON ${DEAD_LETTERS_TABLE} (reason, received_at DESC, id)
    `);
  },
};
