import type { DatabaseSession } from "../../database/types.js";
import type { OutboxEvent } from "../domain/outbox-event.js";

export interface OutboxRepository {
  create(event: OutboxEvent, database?: DatabaseSession): Promise<void>;
}

export type OutboxPublishResult = Readonly<{
  claimed: number;
  published: number;
  failed: number;
}>;

export interface OutboxPublisherRepository {
  publishBatch(
    limit: number,
    publish: (event: OutboxEvent) => Promise<void>,
  ): Promise<OutboxPublishResult>;
}
