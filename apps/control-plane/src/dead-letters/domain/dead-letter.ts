import { createId } from "../../shared/ids/id.js";
import type { DeadLetterDelivery } from "../../shared/messaging/dead-letter-delivery.js";

export type DeadLetter = Readonly<{
  id: string;
  routingKey: string;
  messageType: string | null;
  messageId: string | null;
  reason: string | null;
  sourceQueue: string | null;
  deadLetteredAt: string | null;
  receivedAt: string;
  body: string;
  bodyTruncated: boolean;
  signature: string | null;
  replayedAt: string | null;
}>;

export type DeadLetterFilter = Readonly<{
  reason?: string;
  messageType?: string;
  projectId?: string;
  receivedSince?: string;
  limit: number;
}>;

export const isReplayable = (deadLetter: DeadLetter): boolean => !deadLetter.bodyTruncated;

export const projectRoutingKeyPrefix = (projectId: string): string => `project.${projectId}.`;

export const MAX_STORED_BODY_BYTES = 16_384;

const NUL_CHARACTER = "\u0000";

const readMessageId = (content: Buffer): string | null => {
  let decoded: unknown;

  try {
    decoded = JSON.parse(content.toString());
  } catch (error) {
    if (error instanceof SyntaxError) {
      return null;
    }

    throw error;
  }

  if (typeof decoded !== "object" || decoded === null || !("messageId" in decoded)) {
    return null;
  }

  return typeof decoded.messageId === "string" ? decoded.messageId : null;
};

const toTimestamp = (value: string | undefined): string | null => {
  if (value === undefined) {
    return null;
  }

  const milliseconds = Date.parse(value);

  return Number.isNaN(milliseconds) ? null : new Date(milliseconds).toISOString();
};

export const createDeadLetter = (delivery: DeadLetterDelivery, receivedAt: Date): DeadLetter => ({
  id: createId("dlq"),
  routingKey: delivery.routingKey,
  messageType: delivery.messageType ?? null,
  messageId: readMessageId(delivery.content),
  reason: delivery.reason ?? null,
  sourceQueue: delivery.sourceQueue ?? null,
  deadLetteredAt: toTimestamp(delivery.deadLetteredAt),
  receivedAt: receivedAt.toISOString(),
  body: delivery.content.subarray(0, MAX_STORED_BODY_BYTES).toString().replaceAll(NUL_CHARACTER, ""),
  bodyTruncated: delivery.content.length > MAX_STORED_BODY_BYTES,
  signature: delivery.signature ?? null,
  replayedAt: null,
});
