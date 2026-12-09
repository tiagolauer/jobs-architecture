import { z } from "zod";
import { messageEnvelopeSchema } from "./envelope.js";
import { isTraceparent } from "./trace-context.js";
import {
  DEFAULT_EXECUTION_TIMEOUT_MS,
  ExecutionStartDecision,
  MAX_EXECUTION_TIMEOUT_MS,
  type JsonValue,
} from "./types.js";

const jsonValueSchema: z.ZodType<JsonValue> = z.lazy(() =>
  z.union([
    z.boolean(),
    z.null(),
    z.number(),
    z.string(),
    z.array(jsonValueSchema),
    z.record(z.string(), jsonValueSchema),
  ]),
);

const identifier = z.string().min(1);
const timestamp = z.iso.datetime({ offset: true });

export const executionRequestedPayloadSchema = z.object({
  executionId: identifier,
  jobId: identifier,
  jobType: identifier,
  queue: identifier,
  attempt: z.number().int().min(1),
  timeoutMs: z.number().int().positive().max(MAX_EXECUTION_TIMEOUT_MS).default(DEFAULT_EXECUTION_TIMEOUT_MS),
  leaseId: identifier,
  fencingToken: z.number().int().min(1),
  payload: jsonValueSchema,
  traceparent: z.string().refine(isTraceparent).optional(),
}).strict();

export const executionCancelRequestedPayloadSchema = z.object({
  executionId: identifier,
  jobId: identifier,
  workerId: identifier,
  reason: z.literal("user_requested"),
}).strict();

export const executionCancelledPayloadSchema = z.object({
  executionId: identifier,
  completedAt: timestamp,
}).strict();

export const executionStartedPayloadSchema = z.object({
  executionId: identifier,
  jobId: identifier,
  projectId: identifier,
  workerId: identifier,
  startedAt: timestamp,
}).strict();

export const executionStartDecidedPayloadSchema = z.object({
  executionId: identifier,
  jobId: identifier,
  workerId: identifier,
  decision: z.enum([ExecutionStartDecision.ACCEPTED, ExecutionStartDecision.REJECTED]),
}).strict();

export const executionSucceededPayloadSchema = z.object({
  executionId: identifier,
  completedAt: timestamp,
  result: jsonValueSchema,
}).strict();

export const executionFailedPayloadSchema = z.object({
  executionId: identifier,
  completedAt: timestamp,
  error: z.object({
    type: identifier,
    message: identifier,
    retryable: z.boolean().default(true),
  }).strict(),
}).strict();

export const workerRegisteredPayloadSchema = z.object({
  workerId: identifier,
  name: identifier,
  queues: z.array(identifier).min(1),
  capabilities: z.array(identifier),
  runtimeVersion: identifier,
  protocolRevision: z.number().int().min(1).optional(),
}).strict();

export const workerHeartbeatPayloadSchema = z.object({
  workerId: identifier,
  timestamp,
  activeExecutions: z.array(z.object({
    executionId: identifier,
    leaseId: identifier,
    fencingToken: z.number().int().min(1),
  }).strict()),
}).strict();

export const executionRequestedSchema = messageEnvelopeSchema(executionRequestedPayloadSchema).extend({
  messageType: z.literal("execution.requested"),
});

export const executionCancelRequestedSchema = messageEnvelopeSchema(executionCancelRequestedPayloadSchema).extend({
  messageType: z.literal("execution.cancel.requested"),
});

export const executionCancelledSchema = messageEnvelopeSchema(executionCancelledPayloadSchema).extend({
  messageType: z.literal("execution.cancelled"),
});

export const executionStartedSchema = messageEnvelopeSchema(executionStartedPayloadSchema).extend({
  messageType: z.literal("execution.started"),
});

export const executionStartDecidedSchema = messageEnvelopeSchema(executionStartDecidedPayloadSchema).extend({
  messageType: z.literal("execution.start.decided"),
});

export const executionSucceededSchema = messageEnvelopeSchema(executionSucceededPayloadSchema).extend({
  messageType: z.literal("execution.succeeded"),
});

export const executionFailedSchema = messageEnvelopeSchema(executionFailedPayloadSchema).extend({
  messageType: z.literal("execution.failed"),
});

export const workerRegisteredSchema = messageEnvelopeSchema(workerRegisteredPayloadSchema).extend({
  messageType: z.literal("worker.registered"),
});

export const workerHeartbeatSchema = messageEnvelopeSchema(workerHeartbeatPayloadSchema).extend({
  messageType: z.literal("worker.heartbeat"),
});

export const protocolMessageSchema = z.union([
  executionRequestedSchema,
  executionCancelRequestedSchema,
  executionCancelledSchema,
  executionStartedSchema,
  executionStartDecidedSchema,
  executionSucceededSchema,
  executionFailedSchema,
  workerRegisteredSchema,
  workerHeartbeatSchema,
]);

export const parseProtocolMessage = (input: unknown) => {
  if (typeof input === "object" && input !== null && "version" in input && input.version !== 1) {
    return {
      ok: false as const,
      error: {
        code: "UNSUPPORTED_MESSAGE_VERSION" as const,
        message: `Unsupported message version: ${String(input.version)}`,
      },
    };
  }

  return protocolMessageSchema.safeParse(input);
};

export const isProtocolValidationError = (error: unknown): error is z.ZodError =>
  error instanceof z.ZodError;

export type ExecutionRequested = z.infer<typeof executionRequestedSchema>;
export type ExecutionCancelRequested = z.infer<typeof executionCancelRequestedSchema>;
export type ExecutionCancelled = z.infer<typeof executionCancelledSchema>;
export type ExecutionStarted = z.infer<typeof executionStartedSchema>;
export type ExecutionStartDecided = z.infer<typeof executionStartDecidedSchema>;
export type ExecutionSucceeded = z.infer<typeof executionSucceededSchema>;
export type ExecutionFailed = z.infer<typeof executionFailedSchema>;
export type WorkerRegistered = z.infer<typeof workerRegisteredSchema>;
export type WorkerHeartbeat = z.infer<typeof workerHeartbeatSchema>;
export type ProtocolMessage = z.infer<typeof protocolMessageSchema>;
