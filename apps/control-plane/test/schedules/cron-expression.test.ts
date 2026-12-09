import { describe, expect, it } from "vitest";
import {
  InvalidCronExpressionError,
  nextCronOccurrence,
  parseCronExpression,
} from "../../src/schedules/domain/cron-expression.js";

const next = (cron: string, after: string): string =>
  nextCronOccurrence(parseCronExpression(cron), new Date(after)).toISOString();

describe("nextCronOccurrence", () => {
  it("finds the next matching minute strictly after the reference", () => {
    expect(next("*/15 * * * *", "2026-12-08T12:07:30.000Z")).toBe("2026-12-08T12:15:00.000Z");
    expect(next("*/15 * * * *", "2026-12-08T12:15:00.000Z")).toBe("2026-12-08T12:30:00.000Z");
    expect(next("* * * * *", "2026-12-31T23:59:59.999Z")).toBe("2027-01-01T00:00:00.000Z");
  });

  it("combines lists, ranges and steps", () => {
    const cron = "5,10-12,50-59/5 * * * *";

    expect(next(cron, "2026-12-08T12:12:00.000Z")).toBe("2026-12-08T12:50:00.000Z");
    expect(next(cron, "2026-12-08T12:50:00.000Z")).toBe("2026-12-08T12:55:00.000Z");
    expect(next(cron, "2026-12-08T12:55:00.000Z")).toBe("2026-12-08T13:05:00.000Z");
    expect(next("1/20 * * * *", "2026-12-08T12:21:00.000Z")).toBe("2026-12-08T12:41:00.000Z");
  });

  it("skips days and months that do not match", () => {
    expect(next("0 9 * * 1-5", "2026-12-11T10:00:00.000Z")).toBe("2026-12-14T09:00:00.000Z");
    expect(next("0 0 1 1 *", "2026-12-08T00:00:00.000Z")).toBe("2027-01-01T00:00:00.000Z");
    expect(next("30 2 29 2 *", "2026-12-08T00:00:00.000Z")).toBe("2028-02-29T02:30:00.000Z");
  });

  it("treats 7 as Sunday", () => {
    expect(next("0 0 * * 7", "2026-12-08T00:00:00.000Z")).toBe("2026-12-13T00:00:00.000Z");
    expect(next("0 0 * * 0", "2026-12-08T00:00:00.000Z")).toBe("2026-12-13T00:00:00.000Z");
  });

  it("matches either field when both day of month and day of week are restricted", () => {
    expect(next("0 0 13 * 5", "2026-12-08T00:00:00.000Z")).toBe("2026-12-11T00:00:00.000Z");
    expect(next("0 0 13 * 5", "2026-12-11T00:00:00.000Z")).toBe("2026-12-13T00:00:00.000Z");
  });
});

describe("parseCronExpression", () => {
  it.each([
    ["* * * *"],
    ["* * * * * *"],
    ["60 * * * *"],
    ["* 24 * * *"],
    ["* * 0 * *"],
    ["* * * 13 *"],
    ["* * * * 8"],
    ["*/0 * * * *"],
    ["5-1 * * * *"],
    ["a * * * *"],
    ["*-5 * * * *"],
    ["1,,2 * * * *"],
    ["0 0 31 2 *"],
    [""],
  ])("rejects %j", (cron) => {
    expect(() => parseCronExpression(cron)).toThrow(InvalidCronExpressionError);
  });

  it("accepts surrounding and repeated whitespace", () => {
    expect(next("  0   12 * * *  ", "2026-12-08T12:00:00.000Z")).toBe("2026-12-09T12:00:00.000Z");
  });
});

const nextIn = (cron: string, timeZone: string, after: string): string =>
  nextCronOccurrence(parseCronExpression(cron), new Date(after), timeZone).toISOString();

describe("nextCronOccurrence in a time zone", () => {
  it("reads the fields as wall-clock time in the zone, across the daylight saving change", () => {
    expect(nextIn("0 9 * * *", "America/New_York", "2026-03-06T15:00:00.000Z")).toBe("2026-03-07T14:00:00.000Z");
    expect(nextIn("0 9 * * *", "America/New_York", "2026-03-07T15:00:00.000Z")).toBe("2026-03-08T13:00:00.000Z");
    expect(nextIn("0 0 * * *", "America/Sao_Paulo", "2026-12-09T12:00:00.000Z")).toBe("2026-12-10T03:00:00.000Z");
  });

  it("uses the zone's calendar day for day-of-week and day-of-month fields", () => {
    expect(nextIn("0 0 * * 1", "Asia/Tokyo", "2026-12-08T00:00:00.000Z")).toBe("2026-12-13T15:00:00.000Z");
    expect(nextIn("0 0 1 * *", "Pacific/Auckland", "2026-12-08T00:00:00.000Z")).toBe("2026-12-31T11:00:00.000Z");
  });

  it("skips a wall-clock time that the spring change removes", () => {
    expect(nextIn("30 2 * * *", "America/New_York", "2026-03-07T08:00:00.000Z")).toBe("2026-03-09T06:30:00.000Z");
  });

  it("runs a wall-clock time that the autumn change repeats only once", () => {
    const first = nextIn("30 1 * * *", "America/New_York", "2026-10-31T12:00:00.000Z");

    expect(first).toBe("2026-11-01T05:30:00.000Z");
    expect(nextIn("30 1 * * *", "America/New_York", first)).toBe("2026-11-02T06:30:00.000Z");
  });

  it("does not skip the start of the day after the spring change", () => {
    expect(nextIn("15 0 * * 1", "America/New_York", "2026-03-08T05:00:00.000Z")).toBe("2026-03-09T04:15:00.000Z");
  });
});
