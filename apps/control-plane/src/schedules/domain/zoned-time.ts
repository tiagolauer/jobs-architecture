export const DEFAULT_TIME_ZONE = "UTC";

export type ZonedParts = Readonly<{
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  dayOfWeek: number;
}>;

const formatters = new Map<string, Intl.DateTimeFormat>();

const formatterFor = (timeZone: string): Intl.DateTimeFormat => {
  const cached = formatters.get(timeZone);

  if (cached) {
    return cached;
  }

  const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone,
    hourCycle: "h23",
    year: "numeric",
    month: "numeric",
    day: "numeric",
    hour: "numeric",
    minute: "numeric",
  });
  formatters.set(timeZone, formatter);

  return formatter;
};

export const isValidTimeZone = (timeZone: string): boolean => {
  try {
    formatterFor(timeZone);
  } catch (error) {
    if (error instanceof RangeError) {
      return false;
    }

    throw error;
  }

  return true;
};

const utcParts = (instant: Date): ZonedParts => ({
  year: instant.getUTCFullYear(),
  month: instant.getUTCMonth() + 1,
  day: instant.getUTCDate(),
  hour: instant.getUTCHours(),
  minute: instant.getUTCMinutes(),
  dayOfWeek: instant.getUTCDay(),
});

export const zonedParts = (instant: Date, timeZone: string): ZonedParts => {
  if (timeZone === DEFAULT_TIME_ZONE) {
    return utcParts(instant);
  }

  const values = new Map(
    formatterFor(timeZone).formatToParts(instant).map(({ type, value }) => [type, Number(value)]),
  );
  const year = values.get("year") ?? 0;
  const month = values.get("month") ?? 1;
  const day = values.get("day") ?? 1;

  return {
    year,
    month,
    day,
    hour: values.get("hour") ?? 0,
    minute: values.get("minute") ?? 0,
    dayOfWeek: new Date(Date.UTC(year, month - 1, day)).getUTCDay(),
  };
};

export const isSameLocalDay = (left: ZonedParts, right: ZonedParts): boolean =>
  left.year === right.year && left.month === right.month && left.day === right.day;

export const isSameLocalMinute = (left: ZonedParts, right: ZonedParts): boolean =>
  isSameLocalDay(left, right) && left.hour === right.hour && left.minute === right.minute;
