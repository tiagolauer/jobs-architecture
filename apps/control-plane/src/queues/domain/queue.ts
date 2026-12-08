import { createId } from "../../shared/ids/id.js";
import { assertExecutionTimeoutMs } from "../../shared/execution-timeout.js";
import type { RetryPolicy } from "./retry-policy.js";
import { QueueStatus, type QueueStatus as QueueStatusValue } from "./queue-status.js";

export type Queue = Readonly<{
  id: string;
  projectId: string;
  name: string;
  concurrency: number;
  maxAttempts: number;
  timeoutMs: number;
  retryPolicy: RetryPolicy;
  status: QueueStatusValue;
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

export type QueueSettings = Pick<Queue, "concurrency" | "maxAttempts" | "timeoutMs" | "retryPolicy">;

export type QueueSettingsPatch = Partial<QueueSettings>;

export const hasQueueCapacity = (queue: Pick<Queue, "concurrency">, slotHoldingJobs: number): boolean =>
  slotHoldingJobs < queue.concurrency;

export const createQueue = ({
  projectId,
  name,
  concurrency,
  maxAttempts,
  timeoutMs,
  retryPolicy,
  enabled,
}: CreateQueueInput): Queue => {
  assertExecutionTimeoutMs(timeoutMs);

  return {
    id: createId("que"),
    projectId,
    name,
    concurrency,
    maxAttempts,
    timeoutMs,
    retryPolicy,
    status: enabled ? QueueStatus.ACTIVE : QueueStatus.PAUSED,
    enabled,
    createdAt: new Date().toISOString(),
  };
};
