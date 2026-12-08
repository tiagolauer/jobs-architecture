import type { Database, DatabaseSession } from "../../shared/database/types.js";
import type { DeadLetterRepository } from "../application/dead-letter-repository.js";
import type { DeadLetter } from "../domain/dead-letter.js";
import { DEAD_LETTERS_TABLE } from "./dead-letters-migration.js";

type DeadLetterRow = Readonly<{
  id: string;
  routing_key: string;
  message_type: string | null;
  message_id: string | null;
  reason: string | null;
  source_queue: string | null;
  dead_lettered_at: Date | null;
  received_at: Date;
  body: string;
  body_truncated: boolean;
}>;

const toDeadLetter = (row: DeadLetterRow): DeadLetter => ({
  id: row.id,
  routingKey: row.routing_key,
  messageType: row.message_type,
  messageId: row.message_id,
  reason: row.reason,
  sourceQueue: row.source_queue,
  deadLetteredAt: row.dead_lettered_at?.toISOString() ?? null,
  receivedAt: row.received_at.toISOString(),
  body: row.body,
  bodyTruncated: row.body_truncated,
});

export class PostgresDeadLetterRepository implements DeadLetterRepository {
  constructor(private readonly database: Database) {}

  async add(deadLetter: DeadLetter, database: DatabaseSession = this.database): Promise<void> {
    await database.query(
      `INSERT INTO ${DEAD_LETTERS_TABLE} (
        id, routing_key, message_type, message_id, reason, source_queue,
        dead_lettered_at, received_at, body, body_truncated
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
      [
        deadLetter.id,
        deadLetter.routingKey,
        deadLetter.messageType,
        deadLetter.messageId,
        deadLetter.reason,
        deadLetter.sourceQueue,
        deadLetter.deadLetteredAt,
        deadLetter.receivedAt,
        deadLetter.body,
        deadLetter.bodyTruncated,
      ],
    );
  }

  async listRecent(limit: number): Promise<readonly DeadLetter[]> {
    const { rows } = await this.database.query<DeadLetterRow>(
      `SELECT id, routing_key, message_type, message_id, reason, source_queue,
        dead_lettered_at, received_at, body, body_truncated
      FROM ${DEAD_LETTERS_TABLE}
      ORDER BY received_at DESC, id
      LIMIT $1`,
      [limit],
    );

    return rows.map(toDeadLetter);
  }

  async deleteReceivedBefore(cutoff: Date, limit: number): Promise<number> {
    const { rowCount } = await this.database.query(
      `DELETE FROM ${DEAD_LETTERS_TABLE}
      WHERE id IN (
        SELECT id
        FROM ${DEAD_LETTERS_TABLE}
        WHERE received_at < $1
        ORDER BY received_at
        LIMIT $2
        FOR UPDATE SKIP LOCKED
      )`,
      [cutoff.toISOString(), limit],
    );

    return rowCount ?? 0;
  }
}
