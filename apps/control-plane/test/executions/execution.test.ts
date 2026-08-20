import { describe, expect, it } from "vitest";
import { isResourceId } from "../../src/shared/ids/id.js";
import { createExecution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";

describe("createExecution", () => {
  it("creates the first unassigned execution for a job", () => {
    const execution = createExecution({ jobId: "job_550e8400-e29b-41d4-a716-446655440000" });

    expect(isResourceId(execution.id, "exe")).toBe(true);
    expect(isResourceId(execution.leaseId, "lease")).toBe(true);
    expect(execution.fencingToken).toBe(execution.attempt);
    expect(execution).toMatchObject({
      jobId: "job_550e8400-e29b-41d4-a716-446655440000",
      attempt: 1,
      status: ExecutionStatus.CREATED,
      workerId: null,
      leaseExpiresAt: null,
      fencingToken: 1,
    });
  });
});
