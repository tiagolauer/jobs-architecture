import { afterEach, describe, expect, it, vi } from "vitest";
import { RetentionSweeper } from "../src/shared/retention/application/retention-sweeper.js";

const NOW = new Date("2026-12-08T12:00:00.000Z");
const ONE_DAY_MS = 86_400_000;

describe("RetentionSweeper", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("deletes each target in batches up to the cutoff and reports the totals", async () => {
    const outboxBatches = [3, 3, 1];
    const outbox = vi.fn(async () => outboxBatches.shift() ?? 0);
    const inbox = vi.fn(async () => 0);
    const onSweep = vi.fn();
    const sweeper = new RetentionSweeper({
      retentionMs: 7 * ONE_DAY_MS,
      batchSize: 3,
      clock: () => NOW,
      onSweep,
      targets: [
        { name: "outbox", deleteExpired: outbox },
        { name: "inbox", deleteExpired: inbox },
      ],
    });

    await expect(sweeper.runOnce()).resolves.toEqual({ outbox: 7, inbox: 0 });

    const cutoff = new Date("2026-12-01T12:00:00.000Z");
    expect(outbox).toHaveBeenCalledTimes(3);
    expect(outbox).toHaveBeenCalledWith(cutoff, 3);
    expect(inbox).toHaveBeenCalledTimes(1);
    expect(onSweep).toHaveBeenCalledWith({ outbox: 7, inbox: 0 });
  });

  it("stops after the batch budget so one sweep cannot monopolize the database", async () => {
    const deleteExpired = vi.fn(async () => 2);
    const sweeper = new RetentionSweeper({
      retentionMs: ONE_DAY_MS,
      batchSize: 2,
      maxBatchesPerTarget: 4,
      targets: [{ name: "outbox", deleteExpired }],
    });

    await expect(sweeper.runOnce()).resolves.toEqual({ outbox: 8 });
    expect(deleteExpired).toHaveBeenCalledTimes(4);
  });

  it("sweeps on start and once per interval without overlapping runs", async () => {
    vi.useFakeTimers();
    const deleteExpired = vi.fn(async () => 0);
    const sweeper = new RetentionSweeper({
      retentionMs: ONE_DAY_MS,
      sweepIntervalMs: 1_000,
      targets: [{ name: "outbox", deleteExpired }],
    });

    sweeper.start();
    sweeper.start();
    await vi.advanceTimersByTimeAsync(0);
    expect(deleteExpired).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(1_000);
    expect(deleteExpired).toHaveBeenCalledTimes(2);

    await sweeper.stop();
    await vi.advanceTimersByTimeAsync(5_000);
    expect(deleteExpired).toHaveBeenCalledTimes(2);
  });

  it("rejects a non-positive retention window", () => {
    expect(() => new RetentionSweeper({ retentionMs: 0, targets: [] })).toThrow(RangeError);
  });
});
