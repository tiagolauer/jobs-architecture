import type { Database, DatabaseSession } from "../../shared/database/types.js";
import type { DeadLetterRepository } from "../application/dead-letter-repository.js";
import { projectRoutingKeyPrefix, type DeadLetter, type DeadLetterFilter } from "../domain/dead-letter.js";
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
  signature: string | null;
  replayed_at: Date | null;
}>;

const COLUMNS = `id, routing_key, message_type, message_id, reason, source_queue,
        dead_lettered_at, received_at, body, body_truncated, signature, replayed_at`;
const LIKE_SPECIAL_CHARACTERS = /[\\%_]/g;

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
  signature: row.signature,
  replayedAt: row.replayed_at?.toISOString() ?? null,
});

const escapeLike = (value: string): string => value.replace(LIKE_SPECIAL_CHARACTERS, (character) => `\\${character}`);

export class PostgresDeadLetterRepository implements DeadLetterRepository {
  constructor(private readonly database: Database) {}

  async add(deadLetter: DeadLetter, database: DatabaseSession = this.database): Promise<void> {
    await database.query(
      `INSERT INTO ${DEAD_LETTERS_TABLE} (${COLUMNS})
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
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
        deadLetter.signature,
        deadLetter.replayedAt,
      ],
    );
  }

  async list({ reason, messageType, projectId, receivedSince, limit }: DeadLetterFilter): Promise<readonly DeadLetter[]> {
    const { rows } = await this.database.query<DeadLetterRow>(
      `SELECT ${COLUMNS}
      FROM ${DEAD_LETTERS_TABLE}
      WHERE ($1::text IS NULL OR reason = $1)
        AND ($2::text IS NULL OR message_type = $2)
        AND ($3::text IS NULL OR routing_key LIKE $3)
        AND ($4::timestamptz IS NULL OR received_at >= $4)
      ORDER BY received_at DESC, id
      LIMIT $5`,
      [
        reason ?? null,
        messageType ?? null,
        projectId === undefined ? null : `${escapeLike(projectRoutingKeyPrefix(projectId))}%`,
        receivedSince ?? null,
        limit,
      ],
    );

    return rows.map(toDeadLetter);
  }

  async findById(id: string): Promise<DeadLetter | undefined> {
    const { rows } = await this.database.query<DeadLetterRow>(
      `SELECT ${COLUMNS} FROM ${DEAD_LETTERS_TABLE} WHERE id = $1`,
      [id],
    );

    return rows[0] ? toDeadLetter(rows[0]) : undefined;
  }

  async markReplayed(id: string, replayedAt: string): Promise<DeadLetter | undefined> {
    const { rows } = await this.database.query<DeadLetterRow>(
      `UPDATE ${DEAD_LETTERS_TABLE} SET replayed_at = $2 WHERE id = $1 RETURNING ${COLUMNS}`,
      [id, replayedAt],
    );

    return rows[0] ? toDeadLetter(rows[0]) : undefined;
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
