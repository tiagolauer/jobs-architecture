import { describe, expect, it } from "vitest";
import { describeExecutionOutcome } from "../../src/executions/domain/execution-outcome.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";

describe("describeExecutionOutcome", () => {
  it("measures the wait before the start and the run after it", () => {
    expect(describeExecutionOutcome(
      { createdAt: "2026-12-08T12:00:00.000Z", startedAt: "2026-12-08T12:00:01.500Z" },
      ExecutionStatus.SUCCEEDED,
      "2026-12-08T12:00:04.000Z",
    )).toEqual({ status: ExecutionStatus.SUCCEEDED, startDelaySeconds: 1.5, durationSeconds: 2.5 });
  });

  it("leaves out intervals it cannot trust", () => {
    expect(describeExecutionOutcome(
      { createdAt: "2026-12-08T12:00:00.000Z", startedAt: null },
      ExecutionStatus.CANCELLED,
      "2026-12-08T12:00:04.000Z",
    )).toEqual({ status: ExecutionStatus.CANCELLED, startDelaySeconds: undefined, durationSeconds: undefined });
    expect(describeExecutionOutcome(
      { createdAt: "2026-12-08T12:00:02.000Z", startedAt: "2026-12-08T12:00:01.000Z" },
      ExecutionStatus.FAILED,
      "2026-12-08T12:00:00.500Z",
    )).toEqual({ status: ExecutionStatus.FAILED, startDelaySeconds: undefined, durationSeconds: undefined });
  });
});
