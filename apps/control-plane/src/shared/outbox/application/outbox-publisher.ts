import { executionRequestedSchema, type MessageBus } from "@jobs-architecture/protocol";
import type { OutboxPublisherRepository, OutboxPublishResult } from "./outbox-repository.js";
import type { OutboxEvent } from "../domain/outbox-event.js";

const BATCH_LIMIT = 100;
const POLL_INTERVAL_MS = 1_000;

const executionRoutingKey = (projectId: string, queueName: string): string =>
  `project.${projectId}.queue.${queueName}`;

const toPublication = (event: OutboxEvent) => {
  if (event.eventType !== "execution.requested") {
    throw new Error(`Unsupported outbox event type: ${event.eventType}`);
  }

  const message = executionRequestedSchema.parse(event.payload);

  return {
    routingKey: executionRoutingKey(event.projectId, message.payload.queue),
    message,
  };
};

export class OutboxPublisher {
  private interval: ReturnType<typeof setInterval> | undefined;
  private activeBatch: Promise<OutboxPublishResult> | undefined;

  constructor(
    private readonly outboxRepository: OutboxPublisherRepository,
    private readonly messageBus: MessageBus,
  ) {}

  start(): void {
    if (this.interval) {
      return;
    }

    this.scheduleBatch();
    this.interval = setInterval(() => this.scheduleBatch(), POLL_INTERVAL_MS);
  }

  async stop(): Promise<void> {
    if (!this.interval) {
      return;
    }

    clearInterval(this.interval);
    this.interval = undefined;
    await this.activeBatch;
  }

  publishBatch(): Promise<OutboxPublishResult> {
    return this.outboxRepository.publishBatch(BATCH_LIMIT, async (event) => {
      const publication = toPublication(event);
      await this.messageBus.publish(publication.routingKey, publication.message);
    });
  }

  private scheduleBatch(): void {
    if (this.activeBatch) {
      return;
    }

    const batch = this.publishBatch();
    this.activeBatch = batch;
    void batch.catch((error: unknown) => {
      process.emitWarning(error instanceof Error ? error : new Error(String(error)));
    }).finally(() => {
      if (this.activeBatch === batch) {
        this.activeBatch = undefined;
      }
    });
  }
}
