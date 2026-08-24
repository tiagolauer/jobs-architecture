import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestRabbitMq } from "@jobs-architecture/testing";
import {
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

describe("RabbitMqMessageBus", () => {
  let rabbitMq: Awaited<ReturnType<typeof createTestRabbitMq>> | undefined;
  let messageBus: MessageBus | undefined;

  beforeAll(async () => {
    rabbitMq = await createTestRabbitMq();
    messageBus = await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString });
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await messageBus?.close();
    await rabbitMq?.stop();
  });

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

  it("redelivers a valid message when its handler fails once", async () => {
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

  it("allows a classified handler conflict to be discarded", async () => {
    if (!messageBus) {
      throw new Error("RabbitMQ message bus was not initialized");
    }

    const routingKey = executionRoutingKey("project-conflict", "queue-conflict");
    const terminalConflict = new Error("EXECUTION_ALREADY_TERMINAL");
    let attempts = 0;
    let resolveDelivered: (() => void) | undefined;
    const delivered = new Promise<void>((resolve) => {
      resolveDelivered = resolve;
    });
    const unsubscribe = await messageBus.subscribe<TestMessagePayload>({
      queueName: "rabbitmq-message-bus-conflict-test",
      routingKey,
      parsePayload: parseTestMessagePayload,
      classifyError: (error) => error === terminalConflict ? "discard" : "requeue",
      onMessage: async () => {
        attempts += 1;
        resolveDelivered?.();
        throw terminalConflict;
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
