import type { Database, DatabaseSession } from "../database/types.js";
import { MESSAGING_INBOX_TABLE } from "./messaging-inbox-migration.js";

export type ProcessInboxMessageInput = Readonly<{
  database: Database;
  messageId: string;
  messageType: string;
  handler: (database: DatabaseSession) => Promise<unknown>;
}>;

export const processInboxMessage = async ({
  database,
  messageId,
  messageType,
  handler,
}: ProcessInboxMessageInput): Promise<boolean> => {
  const client = await database.connect();

  try {
    await client.query("BEGIN");
    const inserted = await client.query(
      `INSERT INTO ${MESSAGING_INBOX_TABLE} (message_id, message_type)
      VALUES ($1, $2)
      ON CONFLICT (message_id) DO NOTHING`,
      [messageId, messageType],
    );

    if (inserted.rowCount === 0) {
      await client.query("COMMIT");
      return false;
    }

    await handler(client);
    await client.query(
      `UPDATE ${MESSAGING_INBOX_TABLE}
      SET processed_at = now()
      WHERE message_id = $1`,
      [messageId],
    );
    await client.query("COMMIT");
    return true;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
};
