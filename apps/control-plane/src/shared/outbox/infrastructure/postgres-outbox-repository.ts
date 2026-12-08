import type { JsonValue } from "@jobs-architecture/protocol";
import type { OutboxPublisherRepository, OutboxPublishResult, OutboxRepository } from "../application/outbox-repository.js";
import type { OutboxEvent } from "../domain/outbox-event.js";
import type { Database, DatabaseSession } from "../../database/types.js";
import { EVENTS_OUTBOX_TABLE } from "./events-outbox-migration.js";

type OutboxEventRow = Readonly<{
  id: string;
  event_type: string;
  aggregate_type: string;
  aggregate_id: string;
  project_id: string;
  payload: JsonValue;
  created_at: Date;
  published_at: Date | null;
  publish_attempts: number;
  last_error: string | null;
}>;

export const toOutboxEvent = (row: OutboxEventRow): OutboxEvent => ({
  id: row.id,
  eventType: row.event_type,
  aggregateType: row.aggregate_type,
  aggregateId: row.aggregate_id,
  projectId: row.project_id,
  payload: row.payload,
  createdAt: row.created_at.toISOString(),
  publishedAt: row.published_at?.toISOString() ?? null,
  publishAttempts: row.publish_attempts,
  lastError: row.last_error,
});

const toErrorMessage = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

export class PostgresOutboxRepository implements OutboxRepository, OutboxPublisherRepository {
  constructor(private readonly database: Database) {}

  async create(event: OutboxEvent, database: DatabaseSession = this.database): Promise<void> {
    await database.query(
      `INSERT INTO ${EVENTS_OUTBOX_TABLE} (id, event_type, aggregate_type, aggregate_id, project_id, payload, created_at, published_at, publish_attempts, last_error)
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
      [
        event.id,
        event.eventType,
        event.aggregateType,
        event.aggregateId,
        event.projectId,
        JSON.stringify(event.payload),
        event.createdAt,
        event.publishedAt,
        event.publishAttempts,
        event.lastError,
      ],
    );
  }

  async deletePublishedBefore(cutoff: Date, limit: number): Promise<number> {
    const { rowCount } = await this.database.query(
      `DELETE FROM ${EVENTS_OUTBOX_TABLE}
      WHERE id IN (
        SELECT id
        FROM ${EVENTS_OUTBOX_TABLE}
        WHERE published_at IS NOT NULL AND published_at < $1
        ORDER BY published_at
        LIMIT $2
        FOR UPDATE SKIP LOCKED
      )`,
      [cutoff.toISOString(), limit],
    );

    return rowCount ?? 0;
  }

  async publishBatch(
    limit: number,
    publish: (event: OutboxEvent) => Promise<void>,
  ): Promise<OutboxPublishResult> {
    const client = await this.database.connect();

    try {
      await client.query("BEGIN");
      const { rows } = await client.query<OutboxEventRow>(
        `SELECT id, event_type, aggregate_type, aggregate_id, project_id, payload, created_at, published_at, publish_attempts, last_error
        FROM ${EVENTS_OUTBOX_TABLE}
        WHERE published_at IS NULL
        ORDER BY created_at, id
        FOR UPDATE SKIP LOCKED
        LIMIT $1`,
        [limit],
      );
      let published = 0;
      let failed = 0;

      for (const row of rows) {
        const event = toOutboxEvent(row);

        try {
          await publish(event);
          await client.query(
            `UPDATE ${EVENTS_OUTBOX_TABLE} SET published_at = now(), last_error = NULL WHERE id = $1`,
            [event.id],
          );
          published += 1;
        } catch (error) {
          await client.query(
            `UPDATE ${EVENTS_OUTBOX_TABLE}
            SET publish_attempts = publish_attempts + 1, last_error = $2
            WHERE id = $1`,
            [event.id, toErrorMessage(error)],
          );
          failed += 1;
        }
      }

      await client.query("COMMIT");

      return { claimed: rows.length, published, failed };
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }
}
