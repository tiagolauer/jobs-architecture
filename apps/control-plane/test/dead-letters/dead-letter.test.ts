import { describe, expect, it } from "vitest";
import { createDeadLetter, MAX_STORED_BODY_BYTES } from "../../src/dead-letters/domain/dead-letter.js";

const RECEIVED_AT = new Date("2026-12-08T12:00:00.000Z");

describe("createDeadLetter", () => {
  it("keeps the envelope identity and the dead-letter headers", () => {
    const deadLetter = createDeadLetter({
      routingKey: "project.prj_1.queue.default",
      messageType: "execution.requested",
      reason: "invalid_message",
      sourceQueue: "work.prj_1.default",
      deadLetteredAt: "2026-12-08T11:59:58Z",
      signature: "signed-by-the-worker",
      content: Buffer.from(JSON.stringify({ messageId: "exe_1", payload: { executionId: "exe_1" } })),
    }, RECEIVED_AT);

    expect(deadLetter).toEqual({
      id: expect.stringMatching(/^dlq_/),
      routingKey: "project.prj_1.queue.default",
      messageType: "execution.requested",
      messageId: "exe_1",
      reason: "invalid_message",
      sourceQueue: "work.prj_1.default",
      deadLetteredAt: "2026-12-08T11:59:58.000Z",
      receivedAt: "2026-12-08T12:00:00.000Z",
      body: '{"messageId":"exe_1","payload":{"executionId":"exe_1"}}',
      bodyTruncated: false,
      signature: "signed-by-the-worker",
      replayedAt: null,
    });
  });

  it("stores a message it cannot decode without inventing fields", () => {
    const deadLetter = createDeadLetter({
      routingKey: "anything",
      messageType: undefined,
      reason: undefined,
      sourceQueue: undefined,
      deadLetteredAt: "yesterday",
      content: Buffer.from("not\u0000 json"),
    }, RECEIVED_AT);

    expect(deadLetter).toMatchObject({
      messageType: null,
      messageId: null,
      reason: null,
      sourceQueue: null,
      deadLetteredAt: null,
      body: "not json",
      bodyTruncated: false,
    });
  });

  it("caps the stored body and says so", () => {
    const deadLetter = createDeadLetter({
      routingKey: "anything",
      messageType: "test.message",
      reason: "rejected_by_consumer",
      sourceQueue: "q",
      deadLetteredAt: undefined,
      content: Buffer.from(JSON.stringify({ messageId: "msg_big", filler: "x".repeat(MAX_STORED_BODY_BYTES) })),
    }, RECEIVED_AT);

    expect(deadLetter.messageId).toBe("msg_big");
    expect(deadLetter.body).toHaveLength(MAX_STORED_BODY_BYTES);
    expect(deadLetter.bodyTruncated).toBe(true);
  });
});
