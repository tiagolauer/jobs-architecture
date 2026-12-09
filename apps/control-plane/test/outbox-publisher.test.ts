import { describe, expect, it } from "vitest";
import {
  DEFAULT_EXECUTION_TIMEOUT_MS,
  type MessageBus,
  type MessageEnvelope,
  type PublishOptions,
  type Subscription,
} from "@jobs-architecture/protocol";
import { OutboxPublisher } from "../src/shared/outbox/application/outbox-publisher.js";
import type { OutboxPublisherRepository, OutboxPublishResult } from "../src/shared/outbox/application/outbox-repository.js";
import type { OutboxEvent } from "../src/shared/outbox/domain/outbox-event.js";

const event: OutboxEvent = {
  id: "out_1",
  eventType: "execution.requested",
  aggregateType: "execution",
  aggregateId: "exe_1",
  projectId: "prj_1",
  payload: {
    messageId: "exe_1",
    messageType: "execution.requested",
    version: 1,
    occurredAt: "2026-08-20T12:00:00.000Z",
    correlationId: "job_1",
    payload: {
      executionId: "exe_1",
      jobId: "job_1",
      jobType: "email.send",
      queue: "emails",
      attempt: 1,
      timeoutMs: 30_000,
      leaseId: "lease_1",
      fencingToken: 1,
      payload: { recipient: "ada@example.com" },
    },
  },
  createdAt: "2026-08-20T12:00:00.000Z",
  publishedAt: null,
  publishAttempts: 0,
  lastError: null,
};

const cancellationEvent: OutboxEvent = {
  ...event,
  id: "out_2",
  eventType: "execution.cancel.requested",
  payload: {
    messageId: "cancel:exe_1",
    messageType: "execution.cancel.requested",
    version: 1,
    occurredAt: "2026-08-20T12:01:00.000Z",
    correlationId: "job_1",
    payload: {
      executionId: "exe_1",
      jobId: "job_1",
      workerId: "wrk_1",
      reason: "user_requested",
    },
  },
};

const legacyExecutionEvent: OutboxEvent = {
  ...event,
  id: "out_legacy",
  payload: {
    messageId: "exe_legacy",
    messageType: "execution.requested",
    version: 1,
    occurredAt: "2026-08-20T12:00:00.000Z",
    correlationId: "job_legacy",
    payload: {
      executionId: "exe_legacy",
      jobId: "job_legacy",
      jobType: "email.send",
      queue: "emails",
      attempt: 1,
      leaseId: "lease_legacy",
      fencingToken: 1,
      payload: {},
    },
  },
};

class StubOutboxPublisherRepository implements OutboxPublisherRepository {
  limit: number | undefined;

  constructor(private readonly eventToPublish: OutboxEvent = event) {}

  async publishBatch(
    limit: number,
    publish: (outboxEvent: OutboxEvent) => Promise<void>,
  ): Promise<OutboxPublishResult> {
    this.limit = limit;
    await publish(this.eventToPublish);

    return { claimed: 1, published: 1, failed: 0 };
  }
}

class StubMessageBus implements MessageBus {
  readonly published: Array<Readonly<{
    routingKey: string;
    message: MessageEnvelope<unknown, string>;
    options?: PublishOptions;
  }>> = [];

  async publish<TPayload>(
    routingKey: string,
    message: MessageEnvelope<TPayload, string>,
    options?: PublishOptions,
  ): Promise<void> {
    this.published.push(options ? { routingKey, message, options } : { routingKey, message });
  }

  async subscribe<TPayload>(_subscription: Subscription<TPayload>): Promise<() => Promise<void>> {
    return async () => undefined;
  }

  async close(): Promise<void> {}
}

describe("OutboxPublisher", () => {
  it("publishes execution requests in batches of 100", async () => {
    const outboxRepository = new StubOutboxPublisherRepository();
    const messageBus = new StubMessageBus();
    const publisher = new OutboxPublisher(outboxRepository, messageBus);

    await expect(publisher.publishBatch()).resolves.toEqual({ claimed: 1, published: 1, failed: 0 });

    expect(outboxRepository.limit).toBe(100);
    expect(messageBus.published).toEqual([
      {
        routingKey: "project.prj_1.queue.emails",
        message: event.payload,
      },
    ]);
  });

  it("expires execution requests after the configured time and leaves other messages without expiry", async () => {
    const requests = new StubMessageBus();
    const cancellations = new StubMessageBus();

    await new OutboxPublisher(new StubOutboxPublisherRepository(), requests, { executionRequestTtlMs: 60_000 })
      .publishBatch();
    await new OutboxPublisher(
      new StubOutboxPublisherRepository(cancellationEvent),
      cancellations,
      { executionRequestTtlMs: 60_000 },
    ).publishBatch();

    expect(requests.published).toEqual([{
      routingKey: "project.prj_1.queue.emails",
      message: event.payload,
      options: { expiresInMs: 60_000 },
    }]);
    expect(cancellations.published).toEqual([{
      routingKey: "project.prj_1.worker.wrk_1.execution.cancel.requested",
      message: cancellationEvent.payload,
    }]);
  });

  it("publishes cancellation requests to the assigned worker", async () => {
    const messageBus = new StubMessageBus();
    const publisher = new OutboxPublisher(new StubOutboxPublisherRepository(cancellationEvent), messageBus);

    await publisher.publishBatch();

    expect(messageBus.published).toEqual([{
      routingKey: "project.prj_1.worker.wrk_1.execution.cancel.requested",
      message: cancellationEvent.payload,
    }]);
  });

  it("publishes pre-upgrade execution requests with the v1 timeout fallback", async () => {
    const messageBus = new StubMessageBus();
    const publisher = new OutboxPublisher(new StubOutboxPublisherRepository(legacyExecutionEvent), messageBus);

    await publisher.publishBatch();

    expect(messageBus.published).toEqual([{
      routingKey: "project.prj_1.queue.emails",
      message: {
        ...legacyExecutionEvent.payload,
        payload: {
          executionId: "exe_legacy",
          jobId: "job_legacy",
          jobType: "email.send",
          queue: "emails",
          attempt: 1,
          timeoutMs: DEFAULT_EXECUTION_TIMEOUT_MS,
          leaseId: "lease_legacy",
          fencingToken: 1,
          payload: {},
        },
      },
    }]);
  });
});

class GatedOutboxPublisherRepository implements OutboxPublisherRepository {
  batches = 0;
  private releaseCurrent: (() => void) | undefined;

  async publishBatch(): Promise<OutboxPublishResult> {
    this.batches += 1;
    await new Promise<void>((resolve) => {
      this.releaseCurrent = resolve;
    });

    return { claimed: 0, published: 0, failed: 0 };
  }

  release(): void {
    this.releaseCurrent?.();
    this.releaseCurrent = undefined;
  }
}

const LONG_POLL_INTERVAL_MS = 60_000;

const settle = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

describe("OutboxPublisher wake-up", () => {
  it("publishes at once when woken, and again after a batch that was running when it was woken", async () => {
    const outboxRepository = new GatedOutboxPublisherRepository();
    const publisher = new OutboxPublisher(outboxRepository, new StubMessageBus(), {
      pollIntervalMs: LONG_POLL_INTERVAL_MS,
    });

    publisher.wake();
    expect(outboxRepository.batches).toBe(0);

    publisher.start();
    expect(outboxRepository.batches).toBe(1);

    publisher.wake();
    publisher.wake();
    expect(outboxRepository.batches).toBe(1);

    outboxRepository.release();
    await settle();
    expect(outboxRepository.batches).toBe(2);

    outboxRepository.release();
    await settle();
    expect(outboxRepository.batches).toBe(2);

    publisher.wake();
    expect(outboxRepository.batches).toBe(3);

    outboxRepository.release();
    await publisher.stop();
  });
});
