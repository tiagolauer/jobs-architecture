import { describe, expect, it } from "vitest";
import { ExecutionSlots } from "../src/execution-slots.js";

describe("ExecutionSlots", () => {
  it("grants slots up to the limit and queues the rest in arrival order", async () => {
    const slots = new ExecutionSlots(2);
    const granted: string[] = [];

    await expect(slots.acquire()).resolves.toBe(true);
    await expect(slots.acquire()).resolves.toBe(true);
    const third = slots.acquire().then((acquired) => granted.push(`third:${acquired}`));
    const fourth = slots.acquire().then((acquired) => granted.push(`fourth:${acquired}`));
    await Promise.resolve();
    expect(granted).toEqual([]);

    slots.release();
    await third;
    expect(granted).toEqual(["third:true"]);

    slots.release();
    await fourth;
    expect(granted).toEqual(["third:true", "fourth:true"]);
  });

  it("frees a slot for later acquirers when nobody is waiting", async () => {
    const slots = new ExecutionSlots(1);

    await expect(slots.acquire()).resolves.toBe(true);
    slots.release();
    await expect(slots.acquire()).resolves.toBe(true);
  });

  it("rejects waiters without granting them a slot", async () => {
    const slots = new ExecutionSlots(1);
    await slots.acquire();
    const waiter = slots.acquire();

    slots.rejectWaiters();

    await expect(waiter).resolves.toBe(false);
    slots.release();
    await expect(slots.acquire()).resolves.toBe(true);
  });

  it("is unlimited by default semantics when given infinity", async () => {
    const slots = new ExecutionSlots(Number.POSITIVE_INFINITY);

    await expect(Promise.all(Array.from({ length: 100 }, () => slots.acquire()))).resolves.toEqual(
      Array.from({ length: 100 }, () => true),
    );
  });

  it.each([0, -1, Number.NaN])("rejects an invalid limit of %s", (limit) => {
    expect(() => new ExecutionSlots(limit)).toThrow(RangeError);
  });
});
