import { describe, expect, it } from "vitest";
import { MAX_EXECUTION_TIMEOUT_MS } from "../src/shared/execution-timeout.js";
import { createJob } from "../src/jobs/domain/job.js";
import { createQueue } from "../src/queues/domain/queue.js";

const queueInput = {
  projectId: "prj_001",
  name: "default",
  concurrency: 1,
  maxAttempts: 1,
  retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
  enabled: true,
} as const;

describe("execution timeout domain boundary", () => {
  it("accepts the native timer maximum", () => {
    expect(createQueue({ ...queueInput, timeoutMs: MAX_EXECUTION_TIMEOUT_MS }).timeoutMs)
      .toBe(MAX_EXECUTION_TIMEOUT_MS);
    expect(createJob({
      projectId: "prj_001",
      queueId: "que_001",
      payload: {},
      options: { timeoutMs: MAX_EXECUTION_TIMEOUT_MS },
    }).options.timeoutMs).toBe(MAX_EXECUTION_TIMEOUT_MS);
  });

  it("rejects one millisecond above the native timer maximum", () => {
    expect(() => createQueue({ ...queueInput, timeoutMs: MAX_EXECUTION_TIMEOUT_MS + 1 })).toThrow(RangeError);
    expect(() => createJob({
      projectId: "prj_001",
      queueId: "que_001",
      payload: {},
      options: { timeoutMs: MAX_EXECUTION_TIMEOUT_MS + 1 },
    })).toThrow(RangeError);
  });
});
