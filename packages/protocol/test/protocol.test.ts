import { describe, expect, it } from "vitest";
import {
  DEFAULT_EXECUTION_TIMEOUT_MS,
  MAX_EXECUTION_TIMEOUT_MS,
  type ExecutionCancelRequested,
  executionCancelRequestedSchema,
  executionFailedSchema,
  executionRequestedSchema,
  executionStartDecidedSchema,
  executionStartDecisionRoutingKey,
  executionStartedSchema,
  parseProtocolMessage,
  workerHeartbeatSchema,
  workerRegisteredSchema,
} from "../src/index.js";

const requestedMessage = {
  messageId: "msg_001",
  messageType: "execution.requested",
  version: 1,
  occurredAt: "2026-08-15T12:00:00.000Z",
  correlationId: "job_001",
  payload: {
    executionId: "exe_001",
    jobId: "job_001",
    jobType: "email.send",
    queue: "emails",
    attempt: 1,
    timeoutMs: 30_000,
    leaseId: "lease_001",
    fencingToken: 1,
    payload: { recipient: "ada@example.com" },
  },
};

const cancellationMessage: ExecutionCancelRequested = {
  messageId: "msg_cancel_001",
  messageType: "execution.cancel.requested",
  version: 1,
  occurredAt: "2026-08-20T12:00:00.000Z",
  correlationId: "job_001",
  payload: {
    executionId: "exe_001",
    jobId: "job_001",
    workerId: "wrk_001",
    reason: "user_requested",
  },
};

const cancelledMessage = {
  messageId: "msg_cancelled_001",
  messageType: "execution.cancelled",
  version: 1,
  occurredAt: "2026-08-20T12:00:02.000Z",
  correlationId: "job_001",
  payload: {
    executionId: "exe_001",
    completedAt: "2026-08-20T12:00:02.000Z",
  },
} as const;

describe("worker protocol", () => {
  it("validates execution.requested messages", () => {
    expect(executionRequestedSchema.parse(requestedMessage)).toEqual(requestedMessage);
  });

  it("rejects non-positive execution timeouts", () => {
    expect(() => executionRequestedSchema.parse({
      ...requestedMessage,
      payload: { ...requestedMessage.payload, timeoutMs: 0 },
    })).toThrow();
  });

  it("defaults legacy execution.requested version 1 messages", () => {
    const { timeoutMs: _timeoutMs, ...legacyPayload } = requestedMessage.payload;
    const parsed = executionRequestedSchema.parse({ ...requestedMessage, payload: legacyPayload });

    expect(parsed.payload.timeoutMs).toBe(DEFAULT_EXECUTION_TIMEOUT_MS);
  });

  it("accepts the native timer maximum and rejects one millisecond above it", () => {
    expect(executionRequestedSchema.parse({
      ...requestedMessage,
      payload: { ...requestedMessage.payload, timeoutMs: MAX_EXECUTION_TIMEOUT_MS },
    }).payload.timeoutMs).toBe(MAX_EXECUTION_TIMEOUT_MS);
    expect(() => executionRequestedSchema.parse({
      ...requestedMessage,
      payload: { ...requestedMessage.payload, timeoutMs: MAX_EXECUTION_TIMEOUT_MS + 1 },
    })).toThrow();
  });

  it("validates execution.cancel.requested version 1 messages", () => {
    expect(executionCancelRequestedSchema.parse(cancellationMessage)).toEqual(cancellationMessage);
  });

  it("rejects unsupported execution.cancel.requested versions with the protocol error", () => {
    expect(parseProtocolMessage({ ...cancellationMessage, version: 2 })).toEqual({
      ok: false,
      error: {
        code: "UNSUPPORTED_MESSAGE_VERSION",
        message: "Unsupported message version: 2",
      },
    });
  });

  it("validates execution.cancelled version 1 messages", () => {
    expect(parseProtocolMessage(cancelledMessage)).toMatchObject({
      success: true,
      data: cancelledMessage,
    });
  });

  it("validates execution.started messages with the execution, job and project identity", () => {
    const message = {
      messageId: "msg_002",
      messageType: "execution.started",
      version: 1,
      occurredAt: "2026-08-15T12:00:00.000Z",
      correlationId: "job_001",
      payload: {
        executionId: "exe_001",
        jobId: "job_001",
        projectId: "prj_001",
        workerId: "wrk_001",
        startedAt: "2026-08-15T12:00:00.000Z",
      },
    };

    expect(executionStartedSchema.parse(message)).toEqual(message);
    expect(executionStartedSchema.safeParse({
      ...message,
      payload: { ...message.payload, projectId: undefined },
    }).success).toBe(false);
  });

  it("validates execution.start.decided messages and addresses them to one worker", () => {
    const message = {
      messageId: "msg_003",
      messageType: "execution.start.decided",
      version: 1,
      occurredAt: "2026-08-15T12:00:00.000Z",
      correlationId: "job_001",
      payload: {
        executionId: "exe_001",
        jobId: "job_001",
        workerId: "wrk_001",
        decision: "rejected",
      },
    };

    expect(parseProtocolMessage(message)).toMatchObject({ success: true, data: message });
    expect(executionStartDecidedSchema.safeParse({
      ...message,
      payload: { ...message.payload, decision: "maybe" },
    }).success).toBe(false);
    expect(executionStartDecisionRoutingKey("prj_001", "wrk_001"))
      .toBe("project.prj_001.worker.wrk_001.execution.start.decided");
  });

  it("validates execution.failed messages with only safe error fields", () => {
    const message = {
      messageId: "msg_003",
      messageType: "execution.failed",
      version: 1,
      occurredAt: "2026-08-15T12:00:01.000Z",
      correlationId: "job_001",
      payload: {
        executionId: "exe_001",
        completedAt: "2026-08-15T12:00:01.000Z",
        error: {
          type: "Error",
          message: "Delivery failed",
          retryable: false,
        },
      },
    };

    expect(executionFailedSchema.parse(message)).toEqual(message);
    expect(() => executionFailedSchema.parse({
      ...message,
      payload: {
        ...message.payload,
        error: { ...message.payload.error, details: { token: "secret" } },
      },
    })).toThrow();
  });

  it("defaults legacy execution.failed messages to retryable", () => {
    const message = {
      messageId: "msg_legacy",
      messageType: "execution.failed",
      version: 1,
      occurredAt: "2026-08-15T12:00:01.000Z",
      correlationId: "job_001",
      payload: {
        executionId: "exe_001",
        completedAt: "2026-08-15T12:00:01.000Z",
        error: {
          type: "Error",
          message: "Delivery failed",
        },
      },
    };

    expect(executionFailedSchema.parse(message).payload.error).toEqual({
      type: "Error",
      message: "Delivery failed",
      retryable: true,
    });
  });

  it("rejects unsupported message versions with a stable error code", () => {
    const result = parseProtocolMessage({ ...requestedMessage, version: 999 });

    expect(result).toEqual({
      ok: false,
      error: {
        code: "UNSUPPORTED_MESSAGE_VERSION",
        message: "Unsupported message version: 999",
      },
    });
  });

  it("validates the version 1 worker registration payload", () => {
    const message = {
      messageId: "msg_002",
      messageType: "worker.registered",
      version: 1,
      occurredAt: "2026-08-15T12:00:00.000Z",
      correlationId: "prj_550e8400-e29b-41d4-a716-446655440000",
      payload: {
        workerId: "wrk_550e8400-e29b-41d4-a716-446655440001",
        name: "email-worker",
        queues: ["emails"],
        capabilities: ["email.send"],
        runtimeVersion: "v22.14.0",
      },
    };

    expect(workerRegisteredSchema.parse(message)).toEqual(message);
  });

  it("validates worker.heartbeat with active execution leases", () => {
    const message = {
      messageId: "msg_heartbeat",
      messageType: "worker.heartbeat",
      version: 1,
      occurredAt: "2026-08-15T12:00:10.000Z",
      correlationId: "prj_550e8400-e29b-41d4-a716-446655440000",
      payload: {
        workerId: "wrk_550e8400-e29b-41d4-a716-446655440001",
        timestamp: "2026-08-15T12:00:10.000Z",
        activeExecutions: [{
          executionId: "exe_001",
          leaseId: "lease_001",
          fencingToken: 1,
        }],
      },
    };

    expect(workerHeartbeatSchema.parse(message)).toEqual(message);
  });
});
