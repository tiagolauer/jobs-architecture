import type { JsonValue } from "@jobs-architecture/protocol";
import { createId } from "../../ids/id.js";

export type OutboxEvent = Readonly<{
  id: string;
  eventType: string;
  aggregateType: string;
  aggregateId: string;
  projectId: string;
  payload: JsonValue;
  createdAt: string;
  publishedAt: string | null;
  publishAttempts: number;
  lastError: string | null;
}>;

export type CreateOutboxEventInput = Readonly<{
  eventType: string;
  aggregateType: string;
  aggregateId: string;
  projectId: string;
  payload: JsonValue;
}>;

export const createOutboxEvent = ({
  eventType,
  aggregateType,
  aggregateId,
  projectId,
  payload,
}: CreateOutboxEventInput): OutboxEvent => ({
  id: createId("out"),
  eventType,
  aggregateType,
  aggregateId,
  projectId,
  payload,
  createdAt: new Date().toISOString(),
  publishedAt: null,
  publishAttempts: 0,
  lastError: null,
});
