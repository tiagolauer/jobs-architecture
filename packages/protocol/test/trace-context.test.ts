import { describe, expect, it } from "vitest";
import { executionRequestedPayloadSchema, isTraceparent } from "../src/index.js";

const TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

const request = {
  executionId: "exe_1",
  jobId: "job_1",
  jobType: "demo.echo",
  queue: "default",
  attempt: 1,
  timeoutMs: 1_000,
  leaseId: "lease_1",
  fencingToken: 1,
  payload: null,
};

describe("isTraceparent", () => {
  it("accepts a W3C traceparent header", () => {
    expect(isTraceparent(TRACEPARENT)).toBe(true);
  });

  it.each([
    [""],
    ["4bf92f3577b34da6a3ce929d0e0e4736"],
    ["00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01"],
    ["00-00000000000000000000000000000000-00f067aa0ba902b7-01"],
    ["00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"],
    ["ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"],
    [`${TRACEPARENT}-extra`],
  ])("rejects %j", (value) => {
    expect(isTraceparent(value)).toBe(false);
  });
});

describe("execution.requested trace context", () => {
  it("carries an optional traceparent and refuses a malformed one", () => {
    expect(executionRequestedPayloadSchema.parse(request)).not.toHaveProperty("traceparent");
    expect(executionRequestedPayloadSchema.parse({ ...request, traceparent: TRACEPARENT }))
      .toMatchObject({ traceparent: TRACEPARENT });
    expect(executionRequestedPayloadSchema.safeParse({ ...request, traceparent: "not-a-trace" }).success).toBe(false);
  });
});
