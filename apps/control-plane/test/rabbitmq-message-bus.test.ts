import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestRabbitMq } from "@jobs-architecture/testing";
import type { MessageEnvelope } from "@jobs-architecture/protocol";
import {
  RabbitMqMessageBus,
  executionRoutingKey,
} from "../src/shared/messaging/rabbitmq-message-bus.js";
import type { MessageBus } from "../src/shared/messaging/message-bus.js";

const TEST_TIMEOUT = 120_000;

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
});
