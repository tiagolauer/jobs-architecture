import { describe, expect, it } from "vitest";
import { describeExecutionOutcome, ExecutionFinishSource } from "../../src/executions/domain/execution-outcome.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";

const owner = { projectId: "prj_1", queueId: "que_1" } as const;

describe("describeExecutionOutcome", () => {
  it("measures the wait before the start and the run after it, for the job's project and queue", () => {
    expect(describeExecutionOutcome(
      { createdAt: "2026-12-08T12:00:00.000Z", startedAt: "2026-12-08T12:00:01.500Z" },
      owner,
      ExecutionStatus.SUCCEEDED,
      "2026-12-08T12:00:04.000Z",
    )).toEqual({
      ...owner,
      status: ExecutionStatus.SUCCEEDED,
      source: ExecutionFinishSource.WORKER_REPORT,
      startDelaySeconds: 1.5,
      durationSeconds: 2.5,
    });
  });

  it("leaves out intervals it cannot trust and keeps what finished the execution", () => {
    expect(describeExecutionOutcome(
      { createdAt: "2026-12-08T12:00:00.000Z", startedAt: null },
      owner,
      ExecutionStatus.FAILED,
      "2026-12-08T12:00:04.000Z",
      ExecutionFinishSource.UNDELIVERABLE,
    )).toEqual({
      ...owner,
      status: ExecutionStatus.FAILED,
      source: ExecutionFinishSource.UNDELIVERABLE,
      startDelaySeconds: undefined,
      durationSeconds: undefined,
    });
    expect(describeExecutionOutcome(
      { createdAt: "2026-12-08T12:00:02.000Z", startedAt: "2026-12-08T12:00:01.000Z" },
      owner,
      ExecutionStatus.ABANDONED,
      "2026-12-08T12:00:00.500Z",
      ExecutionFinishSource.LEASE_EXPIRED,
    )).toMatchObject({ startDelaySeconds: undefined, durationSeconds: undefined });
  });
});
