import { describe, expect, it } from "vitest";
import { classifyConsumerError } from "../src/consumer-error-classification.js";
import {
  ExecutionNotFoundError,
  InvalidExecutionStateTransitionError,
} from "../src/executions/domain/errors.js";
import { ExecutionStatus } from "../src/executions/domain/execution-status.js";
import { InvalidJobStateTransitionError } from "../src/jobs/domain/errors.js";
import { JobStatus } from "../src/jobs/domain/job-status.js";

describe("classifyConsumerError", () => {
  it.each([
    new ExecutionNotFoundError("exe_missing"),
    new InvalidExecutionStateTransitionError(ExecutionStatus.SUCCEEDED, ExecutionStatus.RUNNING),
    new InvalidJobStateTransitionError(JobStatus.SUCCEEDED, JobStatus.RUNNING),
  ])("discards $name because a retry cannot change the outcome", (error) => {
    expect(classifyConsumerError(error)).toBe("discard");
  });

  it.each([
    new Error("connection terminated unexpectedly"),
    new Error("Worker not found: wrk_001"),
    "unexpected rejection",
  ])("requeues %s so the message is tried again", (error) => {
    expect(classifyConsumerError(error)).toBe("requeue");
  });
});
