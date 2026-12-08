import type { z } from "zod";

export const DEFAULT_EXECUTION_TIMEOUT_MS = 30_000;
export const MAX_EXECUTION_TIMEOUT_MS = 2_147_483_647;

export type JsonValue = boolean | null | number | string | readonly JsonValue[] | { readonly [key: string]: JsonValue };

export type MessageType =
  | "execution.requested"
  | "execution.cancel.requested"
  | "execution.cancelled"
  | "execution.started"
  | "execution.start.decided"
  | "execution.succeeded"
  | "execution.failed"
  | "worker.registered"
  | "worker.heartbeat";

export type MessageEnvelope<TPayload, TMessageType extends string = MessageType> = Readonly<{
  messageId: string;
  messageType: TMessageType;
  version: 1;
  occurredAt: string;
  correlationId: string;
  payload: TPayload;
}>;

export type ExecutionRequestedPayload = Readonly<{
  executionId: string;
  jobId: string;
  jobType: string;
  queue: string;
  attempt: number;
  timeoutMs: number;
  leaseId: string;
  fencingToken: number;
  payload: JsonValue;
  traceparent?: string;
}>;

export type ExecutionCancelRequestedPayload = Readonly<{
  executionId: string;
  jobId: string;
  workerId: string;
  reason: "user_requested";
}>;

export type ExecutionCancelledPayload = Readonly<{
  executionId: string;
  completedAt: string;
}>;

export type ExecutionStartedPayload = Readonly<{
  executionId: string;
  jobId: string;
  projectId: string;
  workerId: string;
  startedAt: string;
}>;

export const ExecutionStartDecision = {
  ACCEPTED: "accepted",
  REJECTED: "rejected",
} as const;

export type ExecutionStartDecision = (typeof ExecutionStartDecision)[keyof typeof ExecutionStartDecision];

export type ExecutionStartDecidedPayload = Readonly<{
  executionId: string;
  jobId: string;
  workerId: string;
  decision: ExecutionStartDecision;
}>;

export type ExecutionSucceededPayload = Readonly<{
  executionId: string;
  completedAt: string;
  result: JsonValue;
}>;

export type ExecutionFailedPayload = Readonly<{
  executionId: string;
  completedAt: string;
  error: Readonly<{
    type: string;
    message: string;
    retryable: boolean;
  }>;
}>;

export type WorkerRegisteredPayload = Readonly<{
  workerId: string;
  name: string;
  queues: readonly string[];
  capabilities: readonly string[];
  runtimeVersion: string;
  protocolRevision?: number;
}>;

export type WorkerHeartbeatPayload = Readonly<{
  workerId: string;
  timestamp: string;
  activeExecutions: readonly Readonly<{
    executionId: string;
    leaseId: string;
    fencingToken: number;
  }>[];
}>;

export type InferMessage<TSchema extends z.ZodType> = z.infer<TSchema>;
