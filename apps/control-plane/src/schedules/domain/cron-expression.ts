import { DEFAULT_TIME_ZONE, isSameLocalDay, isSameLocalMinute, zonedParts, type ZonedParts } from "./zoned-time.js";

export class InvalidCronExpressionError extends Error {
  constructor(source: string, reason: string) {
    super(`Invalid cron expression "${source}": ${reason}`);
    this.name = "InvalidCronExpressionError";
  }
}

type CronField = Readonly<{
  values: ReadonlySet<number>;
  unrestricted: boolean;
}>;

export type CronExpression = Readonly<{
  source: string;
  minutes: CronField;
  hours: CronField;
  daysOfMonth: CronField;
  months: CronField;
  daysOfWeek: CronField;
}>;

type FieldRange = Readonly<{
  name: string;
  minimum: number;
  maximum: number;
}>;

const MINUTE_RANGE: FieldRange = { name: "minute", minimum: 0, maximum: 59 };
const HOUR_RANGE: FieldRange = { name: "hour", minimum: 0, maximum: 23 };
const DAY_OF_MONTH_RANGE: FieldRange = { name: "day of month", minimum: 1, maximum: 31 };
const MONTH_RANGE: FieldRange = { name: "month", minimum: 1, maximum: 12 };
const DAY_OF_WEEK_RANGE: FieldRange = { name: "day of week", minimum: 0, maximum: 7 };
const FIELD_COUNT = 5;
const WILDCARD = "*";
const SUNDAY = 0;
const SUNDAY_ALIAS = 7;
const PART_PATTERN = /^(\*|\d+)(?:-(\d+))?(?:\/(\d+))?$/;
const MILLISECONDS_PER_MINUTE = 60_000;
const MINUTES_PER_HOUR = 60;
const HOURS_PER_DAY = 24;
const SEARCH_HORIZON_YEARS = 5;
const DAYLIGHT_SAVING_SHIFTS_MINUTES = [30, 60] as const;

const parsePart = (source: string, part: string, range: FieldRange): readonly number[] => {
  const match = PART_PATTERN.exec(part);

  if (!match) {
    throw new InvalidCronExpressionError(source, `"${part}" is not a valid ${range.name}`);
  }

  const [, start, end, stepText] = match;
  const step = stepText === undefined ? 1 : Number(stepText);
  const first = start === WILDCARD ? range.minimum : Number(start);
  const openEnded = start === WILDCARD || (end === undefined && stepText !== undefined);
  const last = end === undefined ? (openEnded ? range.maximum : first) : Number(end);

  if (start === WILDCARD && end !== undefined) {
    throw new InvalidCronExpressionError(source, `"${part}" is not a valid ${range.name}`);
  }

  if (step < 1 || first < range.minimum || last > range.maximum || first > last) {
    throw new InvalidCronExpressionError(
      source,
      `${range.name} must stay between ${range.minimum} and ${range.maximum}`,
    );
  }

  const values: number[] = [];

  for (let value = first; value <= last; value += step) {
    values.push(value);
  }

  return values;
};

const parseField = (source: string, field: string, range: FieldRange): CronField => ({
  values: new Set(field.split(",").flatMap((part) => parsePart(source, part, range))),
  unrestricted: field.startsWith(WILDCARD),
});

const normalizeDaysOfWeek = (field: CronField): CronField => ({
  values: new Set([...field.values].map((day) => (day === SUNDAY_ALIAS ? SUNDAY : day))),
  unrestricted: field.unrestricted,
});

const matchesDay = ({ daysOfMonth, daysOfWeek }: CronExpression, parts: ZonedParts): boolean => {
  const dayOfMonthMatches = daysOfMonth.values.has(parts.day);
  const dayOfWeekMatches = daysOfWeek.values.has(parts.dayOfWeek);

  if (daysOfMonth.unrestricted) {
    return dayOfWeekMatches;
  }

  if (daysOfWeek.unrestricted) {
    return dayOfMonthMatches;
  }

  return dayOfMonthMatches || dayOfWeekMatches;
};

const minutesLater = (instant: Date, minutes: number): Date =>
  new Date(instant.getTime() + minutes * MILLISECONDS_PER_MINUTE);

const startOfNextLocalHour = (instant: Date, parts: ZonedParts): Date =>
  minutesLater(instant, MINUTES_PER_HOUR - parts.minute);

const startOfNextLocalDay = (instant: Date, parts: ZonedParts, timeZone: string): Date => {
  const minutesLeftInDay = (HOURS_PER_DAY - 1 - parts.hour) * MINUTES_PER_HOUR + MINUTES_PER_HOUR - parts.minute;
  const landed = minutesLater(instant, minutesLeftInDay);
  const landedParts = zonedParts(landed, timeZone);
  const overshoot = landedParts.hour * MINUTES_PER_HOUR + landedParts.minute;

  if (isSameLocalDay(landedParts, parts) || overshoot === 0) {
    return landed;
  }

  const midnight = minutesLater(landed, -overshoot);

  return isSameLocalDay(zonedParts(midnight, timeZone), landedParts) ? midnight : landed;
};

const repeatsAnEarlierLocalMinute = (instant: Date, parts: ZonedParts, timeZone: string): boolean =>
  DAYLIGHT_SAVING_SHIFTS_MINUTES.some((shift) =>
    isSameLocalMinute(zonedParts(minutesLater(instant, -shift), timeZone), parts));

export const nextCronOccurrence = (
  expression: CronExpression,
  after: Date,
  timeZone: string = DEFAULT_TIME_ZONE,
): Date => {
  const horizon = Date.UTC(after.getUTCFullYear() + SEARCH_HORIZON_YEARS, after.getUTCMonth(), after.getUTCDate());
  let candidate = new Date(
    Math.floor(after.getTime() / MILLISECONDS_PER_MINUTE) * MILLISECONDS_PER_MINUTE + MILLISECONDS_PER_MINUTE,
  );

  while (candidate.getTime() <= horizon) {
    const parts = zonedParts(candidate, timeZone);

    if (!expression.months.values.has(parts.month) || !matchesDay(expression, parts)) {
      candidate = startOfNextLocalDay(candidate, parts, timeZone);
    } else if (!expression.hours.values.has(parts.hour)) {
      candidate = startOfNextLocalHour(candidate, parts);
    } else if (
      !expression.minutes.values.has(parts.minute) || repeatsAnEarlierLocalMinute(candidate, parts, timeZone)
    ) {
      candidate = minutesLater(candidate, 1);
    } else {
      return candidate;
    }
  }

  throw new InvalidCronExpressionError(expression.source, "it never occurs");
};

export const parseCronExpression = (source: string): CronExpression => {
  const fields = source.trim().split(/\s+/);

  if (fields.length !== FIELD_COUNT) {
    throw new InvalidCronExpressionError(source, "expected minute, hour, day of month, month and day of week");
  }

  const [minutes, hours, daysOfMonth, months, daysOfWeek] = fields as [string, string, string, string, string];
  const expression: CronExpression = {
    source,
    minutes: parseField(source, minutes, MINUTE_RANGE),
    hours: parseField(source, hours, HOUR_RANGE),
    daysOfMonth: parseField(source, daysOfMonth, DAY_OF_MONTH_RANGE),
    months: parseField(source, months, MONTH_RANGE),
    daysOfWeek: normalizeDaysOfWeek(parseField(source, daysOfWeek, DAY_OF_WEEK_RANGE)),
  };

  nextCronOccurrence(expression, new Date());

  return expression;
};
