import { describe, expect, it } from "vitest";
import { classifyExecutionMessageError } from "../../src/executions/application/execution-message-error-policy.js";
import { ExecutionAlreadyTerminalError } from "../../src/executions/domain/errors.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";

describe("classifyExecutionMessageError", () => {
  it("discards terminal conflicts and requeues other failures", () => {
    expect(classifyExecutionMessageError(new ExecutionAlreadyTerminalError(
      ExecutionStatus.CANCELLED,
      ExecutionStatus.SUCCEEDED,
    ))).toBe("discard");
    expect(classifyExecutionMessageError(new Error("database unavailable"))).toBe("requeue");
  });
});
