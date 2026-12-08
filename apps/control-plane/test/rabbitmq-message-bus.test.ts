import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { connect, type ConsumeMessage } from "amqplib";
import { createTestRabbitMq, isDockerAvailable } from "@jobs-architecture/testing";
import {
  DEAD_LETTER_QUEUE,
  DeadLetterHeader,
  DeadLetterReason,
  executionSucceededPayloadSchema,
  executionSucceededSchema,
  type MessageEnvelope,
} from "@jobs-architecture/protocol";
import {
  RabbitMqMessageBus,
  executionRoutingKey,
} from "../src/shared/messaging/rabbitmq-message-bus.js";
import type { MessageBus } from "../src/shared/messaging/message-bus.js";

const TEST_TIMEOUT = 120_000;
const DELIVERY_TIMEOUT = 5_000;
const REQUEUE_DELAY_MS = 400;
const TIMER_TOLERANCE_MS = 50;

type TestMessagePayload = Readonly<{
  value: string;
}>;

const parseTestMessagePayload = (payload: unknown): TestMessagePayload => {
  if (
    typeof payload !== "object"
    || payload === null
    || !("value" in payload)
    || typeof payload.value !== "string"
  ) {
    throw new Error("test.message payload is invalid");
  }

  return { value: payload.value };
};

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("RabbitMqMessageBus", () => {
  let rabbitMq: Awaited<ReturnType<typeof createTestRabbitMq>> | undefined;
  let messageBus: MessageBus | undefined;

  beforeAll(async () => {
    rabbitMq = await createTestRabbitMq();
    messageBus = await RabbitMqMessageBus.connect({
      url: rabbitMq.connectionString,
      requeueDelayMs: REQUEUE_DELAY_MS,
    });
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await messageBus?.close();
    await rabbitMq?.stop();
  });

  it("drops an unconsumed message once its expiration passes", async () => {
    if (!messageBus) {
      throw new Error("RabbitMQ message bus was not initialized");
    }

    const routingKey = executionRoutingKey("project-expiry", "queue-expiry");
    const createMessage = (messageId: string): MessageEnvelope<TestMessagePayload, "test.message"> => ({
      messageId,
      messageType: "test.message",
      version: 1,
      occurredAt: "2026-12-08T12:00:00.000Z",
      correlationId: "correlation-expiry",
      payload: { value: messageId },
    });
    const received: string[] = [];
    let resolveKept: (() => void) | undefined;
    const keptConsumed = new Promise<void>((resolve) => {
      resolveKept = resolve;
    });
    const subscription = {
      queueName: "rabbitmq-message-bus-expiry-test",
      routingKey,
      parsePayload: parseTestMessagePayload,
      onMessage: async (
        incomingMessage: MessageEnvelope<TestMessagePayload, string>,
        acknowledgement: Readonly<{ ack: () => void }>,
      ) => {
        received.push(incomingMessage.messageId);
        acknowledgement.ack();
        if (incomingMessage.messageId === "message-kept") {
          resolveKept?.();
        }
      },
    };
    await (await messageBus.subscribe<TestMessagePayload>(subscription))();

    await messageBus.publish(routingKey, createMessage("message-expired"), { expiresInMs: 200 });
    await new Promise<void>((resolve) => setTimeout(resolve, 600));
    await messageBus.publish(routingKey, createMessage("message-kept"), { expiresInMs: 60_000 });
    const unsubscribe = await messageBus.subscribe<TestMessagePayload>(subscription);
    await keptConsumed;
    await unsubscribe();

    expect(received).toEqual(["message-kept"]);
  }, TEST_TIMEOUT);

  it("publishes and consumes test.message once", async () => {
    if (!messageBus) {
      throw new Error("RabbitMQ message bus was not initialized");
    }

    const routingKey = executionRoutingKey("project-test", "queue-test");
    const message: MessageEnvelope<TestMessagePayload, "test.message"> = {
      messageId: "message-test-1",
      messageType: "test.message",
      version: 1,
      occurredAt: "2026-08-15T21:00:00.000Z",
      correlationId: "correlation-test-1",
      payload: { value: "hello" },
    };
    const received: MessageEnvelope<TestMessagePayload, string>[] = [];
    let resolveMessage: ((value: void) => void) | undefined;
    const consumed = new Promise<void>((resolve) => {
      resolveMessage = resolve;
    });
    const unsubscribe = await messageBus.subscribe<TestMessagePayload>({
      queueName: "rabbitmq-message-bus-test",
      routingKey,
      parsePayload: parseTestMessagePayload,
      onMessage: async (incomingMessage, acknowledgement) => {
        received.push(incomingMessage);
        acknowledgement.ack();
        resolveMessage?.();
      },
    });

    await messageBus.publish(routingKey, message);
    await consumed;
    await unsubscribe();

    expect(received).toEqual([message]);
  }, TEST_TIMEOUT);

  it("redelivers a valid message after the requeue delay when its handler fails once", async () => {
    if (!messageBus) {
      throw new Error("RabbitMQ message bus was not initialized");
    }

    const routingKey = executionRoutingKey("project-redelivery", "queue-redelivery");
    const message: MessageEnvelope<TestMessagePayload, "test.message"> = {
      messageId: "message-redelivery-1",
      messageType: "test.message",
      version: 1,
      occurredAt: "2026-08-24T12:00:00.000Z",
      correlationId: "correlation-redelivery-1",
      payload: { value: "retry" },
    };
    const received: string[] = [];
    const receivedAt: number[] = [];
    let resolveProcessed: (() => void) | undefined;
    const processed = new Promise<void>((resolve) => {
      resolveProcessed = resolve;
    });
    let redeliveryTimeout: ReturnType<typeof setTimeout> | undefined;
    const unsubscribe = await messageBus.subscribe<TestMessagePayload>({
      queueName: "rabbitmq-message-bus-redelivery-test",
      routingKey,
      parsePayload: parseTestMessagePayload,
      onMessage: async (incomingMessage, acknowledgement) => {
        received.push(incomingMessage.messageId);
        receivedAt.push(Date.now());
        if (received.length === 1) {
          throw new Error("transient handler failure");
        }
        acknowledgement.ack();
        resolveProcessed?.();
      },
    });

    try {
      await messageBus.publish(routingKey, message);
      await Promise.race([
        processed,
        new Promise<never>((_, reject) => {
          redeliveryTimeout = setTimeout(
            () => reject(new Error("Message was not redelivered")),
            DELIVERY_TIMEOUT,
          );
        }),
      ]);
    } finally {
      if (redeliveryTimeout) {
        clearTimeout(redeliveryTimeout);
      }
      await unsubscribe();
    }

    expect(received).toEqual([message.messageId, message.messageId]);
    expect((receivedAt[1] ?? 0) - (receivedAt[0] ?? 0)).toBeGreaterThanOrEqual(REQUEUE_DELAY_MS - TIMER_TOLERANCE_MS);
  }, TEST_TIMEOUT);

  it("discards an invalid payload and continues with the next message", async () => {
    if (!messageBus) {
      throw new Error("RabbitMQ message bus was not initialized");
    }

    const routingKey = executionRoutingKey("project-invalid", "queue-invalid");
    let parseAttempts = 0;
    const handled: string[] = [];
    let resolveProcessed: (() => void) | undefined;
    const processed = new Promise<void>((resolve) => {
      resolveProcessed = resolve;
    });
    const unsubscribe = await messageBus.subscribe<TestMessagePayload>({
      queueName: "rabbitmq-message-bus-invalid-payload-test",
      routingKey,
      parsePayload: (payload) => {
        parseAttempts += 1;
        return parseTestMessagePayload(payload);
      },
      onMessage: async (message, acknowledgement) => {
        handled.push(message.messageId);
        acknowledgement.ack();
        resolveProcessed?.();
      },
    });

    try {
      await messageBus.publish(routingKey, {
        messageId: "message-invalid-1",
        messageType: "test.message",
        version: 1,
        occurredAt: "2026-08-24T12:00:00.000Z",
        correlationId: "correlation-invalid-1",
        payload: { value: 1 },
      });
      await messageBus.publish(routingKey, {
        messageId: "message-valid-after-invalid-1",
        messageType: "test.message",
        version: 1,
        occurredAt: "2026-08-24T12:00:01.000Z",
        correlationId: "correlation-invalid-1",
        payload: { value: "valid" },
      });
      await processed;
    } finally {
      await unsubscribe();
    }

    expect(parseAttempts).toBe(2);
    expect(handled).toEqual(["message-valid-after-invalid-1"]);
  }, TEST_TIMEOUT);

  it("allows a classified handler error to be discarded", async () => {
    if (!messageBus) {
      throw new Error("RabbitMQ message bus was not initialized");
    }

    const routingKey = executionRoutingKey("project-conflict", "queue-conflict");
    const discardableError = new Error("DISCARD_MESSAGE");
    let attempts = 0;
    let resolveDelivered: (() => void) | undefined;
    const delivered = new Promise<void>((resolve) => {
      resolveDelivered = resolve;
    });
    const unsubscribe = await messageBus.subscribe<TestMessagePayload>({
      queueName: "rabbitmq-message-bus-conflict-test",
      routingKey,
      parsePayload: parseTestMessagePayload,
      classifyError: (error) => error === discardableError ? "discard" : "requeue",
      onMessage: async () => {
        attempts += 1;
        resolveDelivered?.();
        throw discardableError;
      },
    });

    try {
      await messageBus.publish(routingKey, {
        messageId: "message-conflict-1",
        messageType: "test.message",
        version: 1,
        occurredAt: "2026-08-24T12:00:00.000Z",
        correlationId: "correlation-conflict-1",
        payload: { value: "conflict" },
      });
      await delivered;
      await new Promise<void>((resolve) => setTimeout(resolve, 250));
    } finally {
      await unsubscribe();
    }

    expect(attempts).toBe(1);
  }, TEST_TIMEOUT);

  const collectDeadLetters = async (expectedMessageIds: readonly string[]): Promise<Map<string, ConsumeMessage>> => {
    if (!rabbitMq) {
      throw new Error("RabbitMQ was not initialized");
    }

    const observer = await connect(rabbitMq.connectionString);
    const channel = await observer.createChannel();
    const deadLetters = new Map<string, ConsumeMessage>();

    try {
      await new Promise<void>((resolve, reject) => {
        const timeout = setTimeout(
          () => reject(new Error(`Dead letters not observed: ${expectedMessageIds.join(", ")}`)),
          DELIVERY_TIMEOUT,
        );
        void channel.consume(DEAD_LETTER_QUEUE, (delivery) => {
          if (!delivery) {
            return;
          }

          const messageId = (JSON.parse(delivery.content.toString()) as { messageId?: string }).messageId;
          channel.ack(delivery);
          if (messageId && expectedMessageIds.includes(messageId)) {
            deadLetters.set(messageId, delivery);
          }
          if (deadLetters.size === expectedMessageIds.length) {
            clearTimeout(timeout);
            resolve();
          }
        }).catch(reject);
      });
    } finally {
      await observer.close();
    }

    return deadLetters;
  };

  it("closes without hanging while a publish is still waiting for its confirm", async () => {
    if (!rabbitMq) {
      throw new Error("RabbitMQ was not initialized");
    }

    for (let attempt = 0; attempt < 20; attempt += 1) {
      const racingBus = await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString });
      const publishing = racingBus
        .publish(executionRoutingKey("project-close-race", "queue-close-race"), {
          messageId: `message-close-race-${attempt}`,
          messageType: "test.message",
          version: 1,
          occurredAt: "2026-12-08T12:00:00.000Z",
          correlationId: "correlation-close-race",
          payload: { value: "race" },
        })
        .then(() => "published" as const, () => "rejected" as const);
      const closing = racingBus.close().then(() => "closed" as const);
      const outcome = await Promise.race([
        Promise.all([publishing, closing]),
        new Promise<"hung">((resolve) => setTimeout(() => resolve("hung"), DELIVERY_TIMEOUT)),
      ]);

      expect(outcome).not.toBe("hung");
    }
  }, TEST_TIMEOUT);

  it("dead-letters discarded messages with their reason, source queue and original routing key", async () => {
    if (!messageBus) {
      throw new Error("RabbitMQ message bus was not initialized");
    }

    const queueName = "rabbitmq-message-bus-dead-letter-test";
    const routingKey = executionRoutingKey("project-dead-letter", "queue-dead-letter");
    const rejectedError = new Error("REJECTED");
    let handled = 0;
    const unsubscribe = await messageBus.subscribe<TestMessagePayload>({
      queueName,
      routingKey,
      parsePayload: parseTestMessagePayload,
      classifyError: (error) => error === rejectedError ? "discard" : "requeue",
      onMessage: async (message, acknowledgement) => {
        handled += 1;
        if (message.messageId === "dead-letter-nacked") {
          acknowledgement.nack();
          return;
        }
        throw rejectedError;
      },
    });
    const envelope = (messageId: string, payload: unknown): MessageEnvelope<unknown, "test.message"> => ({
      messageId,
      messageType: "test.message",
      version: 1,
      occurredAt: "2026-12-08T12:00:00.000Z",
      correlationId: "correlation-dead-letter",
      payload,
    });

    try {
      await messageBus.publish(routingKey, envelope("dead-letter-invalid", { value: 1 }));
      await messageBus.publish(routingKey, envelope("dead-letter-rejected", { value: "rejected" }));
      await messageBus.publish(routingKey, envelope("dead-letter-nacked", { value: "nacked" }));
      const deadLetters = await collectDeadLetters(["dead-letter-invalid", "dead-letter-rejected", "dead-letter-nacked"]);

      expect(handled).toBe(2);
      expect(deadLetters.get("dead-letter-invalid")?.properties.headers).toMatchObject({
        [DeadLetterHeader.REASON]: DeadLetterReason.INVALID_MESSAGE,
        [DeadLetterHeader.SOURCE_QUEUE]: queueName,
        [DeadLetterHeader.DEAD_LETTERED_AT]: expect.stringMatching(/^\d{4}-\d{2}-\d{2}T/),
      });
      expect(deadLetters.get("dead-letter-rejected")?.properties.headers).toMatchObject({
        [DeadLetterHeader.REASON]: DeadLetterReason.REJECTED_BY_CONSUMER,
        [DeadLetterHeader.SOURCE_QUEUE]: queueName,
      });
      expect(deadLetters.get("dead-letter-nacked")?.properties.headers).toMatchObject({
        [DeadLetterHeader.REASON]: DeadLetterReason.REJECTED_BY_CONSUMER,
      });
      expect(deadLetters.get("dead-letter-invalid")?.fields.routingKey).toBe(routingKey);
      expect(JSON.parse(deadLetters.get("dead-letter-invalid")!.content.toString())).toEqual(
        envelope("dead-letter-invalid", { value: 1 }),
      );
    } finally {
      await unsubscribe();
    }
  }, TEST_TIMEOUT);

  it("discards a messageType mismatch validated inside the consumer", async () => {
    if (!messageBus) {
      throw new Error("RabbitMQ message bus was not initialized");
    }

    const routingKey = executionRoutingKey("project-message-type", "queue-message-type");
    const payload = {
      executionId: "exe_message_type",
      completedAt: "2026-08-24T12:00:00.000Z",
      result: { delivered: true },
    } as const;
    const mismatchedMessage: MessageEnvelope<typeof payload, "execution.failed"> = {
      messageId: "message-type-mismatch-1",
      messageType: "execution.failed",
      version: 1,
      occurredAt: payload.completedAt,
      correlationId: "job_message_type",
      payload,
    };
    const validMessage: MessageEnvelope<typeof payload, "execution.succeeded"> = {
      ...mismatchedMessage,
      messageId: "message-type-valid-1",
      messageType: "execution.succeeded",
    };
    let mismatchAttempts = 0;
    const processed: string[] = [];
    let resolveFirstMismatch: (() => void) | undefined;
    let resolveValid: (() => void) | undefined;
    const firstMismatch = new Promise<void>((resolve) => {
      resolveFirstMismatch = resolve;
    });
    const validProcessed = new Promise<void>((resolve) => {
      resolveValid = resolve;
    });
    const unsubscribe = await messageBus.subscribe({
      queueName: "rabbitmq-message-bus-message-type-test",
      routingKey,
      parsePayload: (incomingPayload) => executionSucceededPayloadSchema.parse(incomingPayload),
      onMessage: async (message, acknowledgement) => {
        if (message.messageId === mismatchedMessage.messageId) {
          mismatchAttempts += 1;
          resolveFirstMismatch?.();
        }
        const parsedMessage = executionSucceededSchema.parse(message);
        processed.push(parsedMessage.messageId);
        acknowledgement.ack();
        resolveValid?.();
      },
    });
    let validTimeout: ReturnType<typeof setTimeout> | undefined;

    try {
      await messageBus.publish(routingKey, mismatchedMessage);
      await firstMismatch;
      await new Promise<void>((resolve) => setTimeout(resolve, 250));
      await messageBus.publish(routingKey, validMessage);
      await Promise.race([
        validProcessed,
        new Promise<never>((_, reject) => {
          validTimeout = setTimeout(
            () => reject(new Error("Valid message after mismatch was not processed")),
            DELIVERY_TIMEOUT,
          );
        }),
      ]);
    } finally {
      if (validTimeout) {
        clearTimeout(validTimeout);
      }
      await unsubscribe();
    }

    expect(mismatchAttempts).toBe(1);
    expect(processed).toEqual([validMessage.messageId]);
  }, TEST_TIMEOUT);
});
