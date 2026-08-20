import { createId } from "../../shared/ids/id.js";
import type { RetryPolicy } from "./retry-policy.js";

export type Queue = Readonly<{
  id: string;
  projectId: string;
  name: string;
  concurrency: number;
  maxAttempts: number;
  timeoutMs: number;
  retryPolicy: RetryPolicy;
  enabled: boolean;
  createdAt: string;
}>;

export type CreateQueueInput = Readonly<{
  projectId: string;
  name: string;
  concurrency: number;
  maxAttempts: number;
  timeoutMs: number;
  retryPolicy: RetryPolicy;
  enabled: boolean;
}>;

export const createQueue = ({
  projectId,
  name,
  concurrency,
  maxAttempts,
  timeoutMs,
  retryPolicy,
  enabled,
}: CreateQueueInput): Queue => ({
  id: createId("que"),
  projectId,
  name,
  concurrency,
  maxAttempts,
  timeoutMs,
  retryPolicy,
  enabled,
  createdAt: new Date().toISOString(),
});
