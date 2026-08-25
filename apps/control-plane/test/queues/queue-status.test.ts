import { describe, expect, it } from "vitest";
import { createQueue } from "../../src/queues/domain/queue.js";
import { QueueStatus } from "../../src/queues/domain/queue-status.js";

const createInput = (enabled: boolean) => ({
  projectId: "prj_550e8400-e29b-41d4-a716-446655440000",
  name: "default",
  concurrency: 1,
  maxAttempts: 3,
  timeoutMs: 30_000,
  retryPolicy: { strategy: "fixed" as const, baseDelayMs: 1_000 },
  enabled,
});

describe("Queue status", () => {
  it("maps the legacy enabled input to the authoritative operational status", () => {
    expect(createQueue(createInput(true))).toMatchObject({ status: QueueStatus.ACTIVE, enabled: true });
    expect(createQueue(createInput(false))).toMatchObject({ status: QueueStatus.PAUSED, enabled: false });
  });
});
