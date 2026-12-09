import { parseArgs } from "node:util";

export interface JsonObject {
  readonly [key: string]: JsonValue;
}

export type JsonValue = boolean | null | number | string | readonly JsonValue[] | JsonObject;

export const OVERLAP_POLICIES = ["allow", "skip"] as const;
export type OverlapPolicy = (typeof OVERLAP_POLICIES)[number];

export const RETRY_STRATEGIES = ["fixed", "exponential"] as const;
export type RetryStrategy = (typeof RETRY_STRATEGIES)[number];

export const MIN_JOB_PRIORITY = -100;
export const MAX_JOB_PRIORITY = 100;

export type JobOptions = Readonly<{
  maxAttempts?: number;
  timeoutMs?: number;
  priority?: number;
}>;

export type ScheduleChanges = Readonly<{
  name?: string;
  queue?: string;
  cron?: string;
  timeZone?: string;
  overlapPolicy?: OverlapPolicy;
  type?: string;
  payload?: JsonValue;
}>;

export type QueueChanges = Readonly<{
  concurrency?: number;
  maxAttempts?: number;
  timeoutMs?: number;
  retryPolicy?: Readonly<{ strategy: RetryStrategy; baseDelayMs: number }>;
}>;

type ProjectScoped = Readonly<{ projectId: string }>;
type ScheduleScoped = ProjectScoped & Readonly<{ scheduleId: string }>;

export type Command =
  | Readonly<{ kind: "create-project"; name: string }>
  | Readonly<{ kind: "list-projects" }>
  | Readonly<{ kind: "rotate-project-key"; projectId: string }>
  | (ProjectScoped & Readonly<{ kind: "create-api-key"; name: string }>)
  | (ProjectScoped & Readonly<{ kind: "list-api-keys" }>)
  | (ProjectScoped & Readonly<{ kind: "revoke-api-key"; keyId: string }>)
  | (ProjectScoped & Readonly<{ kind: "issue-worker-key" }>)
  | (ProjectScoped & Readonly<{ kind: "worker-key-status" }>)
  | Readonly<{
    kind: "create-queue";
    name: string;
    projectId: string;
    concurrency?: number;
    maxAttempts?: number;
    timeoutMs?: number;
  }>
  | Readonly<{ kind: "list-queues"; projectId: string }>
  | (ProjectScoped & Readonly<{ kind: "update-queue"; queueId: string; changes: QueueChanges }>)
  | Readonly<{ kind: "pause-queue"; queueId: string; projectId: string }>
  | Readonly<{ kind: "resume-queue"; queueId: string; projectId: string }>
  | Readonly<{
    kind: "submit-job";
    type: string;
    projectId: string;
    queue: string;
    data: JsonValue;
    scheduledAt?: string;
    idempotencyKey?: string;
    priority?: number;
  }>
  | Readonly<{ kind: "get-job"; jobId: string; projectId: string }>
  | Readonly<{
    kind: "list-jobs";
    projectId: string;
    status?: string;
    queue?: string;
    limit?: number;
    cursor?: string;
  }>
  | Readonly<{ kind: "cancel-job"; jobId: string; projectId: string }>
  | (ProjectScoped & Readonly<{
    kind: "create-schedule";
    name: string;
    queue: string;
    cron: string;
    type: string;
    data: JsonValue;
    timeZone?: string;
    overlapPolicy?: OverlapPolicy;
    options?: JobOptions;
  }>)
  | (ProjectScoped & Readonly<{ kind: "list-schedules" }>)
  | (ScheduleScoped & Readonly<{ kind: "get-schedule" }>)
  | (ScheduleScoped & Readonly<{ kind: "update-schedule"; changes: ScheduleChanges }>)
  | (ScheduleScoped & Readonly<{ kind: "pause-schedule" }>)
  | (ScheduleScoped & Readonly<{ kind: "resume-schedule" }>)
  | (ScheduleScoped & Readonly<{ kind: "delete-schedule" }>)
  | Readonly<{
    kind: "list-dead-letters";
    reason?: string;
    messageType?: string;
    projectId?: string;
    since?: string;
    limit?: number;
  }>
  | Readonly<{ kind: "replay-dead-letter"; deadLetterId: string }>
  | Readonly<{ kind: "list-workers"; projectId: string; status?: string }>
  | Readonly<{ kind: "drain-worker"; workerId: string; projectId: string }>;

const options = {
  project: { type: "string" },
  queue: { type: "string" },
  data: { type: "string" },
  at: { type: "string" },
  "idempotency-key": { type: "string" },
  status: { type: "string" },
  limit: { type: "string" },
  cursor: { type: "string" },
  concurrency: { type: "string" },
  "max-attempts": { type: "string" },
  "timeout-ms": { type: "string" },
  priority: { type: "string" },
  name: { type: "string" },
  cron: { type: "string" },
  type: { type: "string" },
  "time-zone": { type: "string" },
  overlap: { type: "string" },
  "retry-strategy": { type: "string" },
  "retry-base-delay-ms": { type: "string" },
  reason: { type: "string" },
  since: { type: "string" },
} as const;

type OptionName = keyof typeof options;
type OptionValues = Readonly<Partial<Record<OptionName, string>>>;
type CommandBuilder = (positionals: readonly string[], values: OptionValues) => Command;

export const commandUsage = [
  "Usage:",
  "  runner projects create <name>",
  "  runner projects list",
  "  runner projects rotate-key <projectId>",
  "  runner api-keys create <name> --project <projectId>",
  "  runner api-keys list --project <projectId>",
  "  runner api-keys revoke <keyId> --project <projectId>",
  "  runner worker-key issue|status --project <projectId>",
  "  runner queues create <name> --project <projectId> [--concurrency <n>] [--max-attempts <n>] [--timeout-ms <n>]",
  "  runner queues list --project <projectId>",
  "  runner queues update <queueId> --project <projectId> [--concurrency <n>] [--max-attempts <n>] [--timeout-ms <n>]",
  "      [--retry-strategy fixed|exponential --retry-base-delay-ms <n>]",
  "  runner queues pause|resume <queueId> --project <projectId>",
  "  runner jobs submit <type> --project <projectId> --queue <name> --data '<json>' [--at <iso-date>]",
  "      [--idempotency-key <key>] [--priority=<-100..100>]",
  "  runner jobs get|cancel <jobId> --project <projectId>",
  "  runner jobs list --project <projectId> [--status <status>] [--queue <name>] [--limit <n>] [--cursor <cursor>]",
  "  runner schedules create <name> --project <projectId> --queue <name> --cron '<expr>' --type <jobType> --data '<json>'",
  "      [--time-zone <iana>] [--overlap allow|skip] [--max-attempts <n>] [--timeout-ms <n>] [--priority=<-100..100>]",
  "  runner schedules list --project <projectId>",
  "  runner schedules get|pause|resume|delete <scheduleId> --project <projectId>",
  "  runner schedules update <scheduleId> --project <projectId> [--name <name>] [--queue <name>] [--cron '<expr>']",
  "      [--time-zone <iana>] [--overlap allow|skip] [--type <jobType>] [--data '<json>']",
  "  runner dead-letters list [--project <projectId>] [--reason <reason>] [--type <messageType>] [--since <iso-date>] [--limit <n>]",
  "  runner dead-letters replay <deadLetterId>",
  "  runner workers list --project <projectId> [--status online|offline]",
  "  runner workers drain <workerId> --project <projectId>",
  "",
  "Environment: RUNNER_API_URL, RUNNER_ADMIN_TOKEN, RUNNER_API_KEY",
].join("\n");

const POSITIVE_INTEGER_PATTERN = /^[1-9]\d*$/;
const NON_NEGATIVE_INTEGER_PATTERN = /^(0|[1-9]\d*)$/;
const INTEGER_PATTERN = /^-?(0|[1-9]\d*)$/;

const fail = (message: string): never => {
  throw new Error(`${message}\n${commandUsage}`);
};

const isJsonValue = (value: unknown): value is JsonValue => {
  if (value === null || typeof value === "boolean" || typeof value === "number" || typeof value === "string") {
    return true;
  }

  if (Array.isArray(value)) {
    return value.every(isJsonValue);
  }

  if (typeof value !== "object") {
    return false;
  }

  return Object.values(value).every(isJsonValue);
};

const withoutUndefined = <Value extends object>(value: Value): Value =>
  Object.fromEntries(Object.entries(value).filter(([, entry]) => entry !== undefined)) as Value;

const requiredOption = (values: OptionValues, name: OptionName): string => {
  const value = values[name];

  return value !== undefined && value.length > 0 ? value : fail(`Missing --${name}`);
};

const optionalPositiveInteger = (values: OptionValues, name: OptionName): number | undefined => {
  const value = values[name];

  if (value === undefined) {
    return undefined;
  }

  return POSITIVE_INTEGER_PATTERN.test(value) ? Number(value) : fail(`--${name} must be a positive integer`);
};

const optionalNonNegativeInteger = (values: OptionValues, name: OptionName): number | undefined => {
  const value = values[name];

  if (value === undefined) {
    return undefined;
  }

  return NON_NEGATIVE_INTEGER_PATTERN.test(value) ? Number(value) : fail(`--${name} must be zero or a positive integer`);
};

const optionalPriority = (values: OptionValues): number | undefined => {
  const value = values.priority;

  if (value === undefined) {
    return undefined;
  }

  const priority = INTEGER_PATTERN.test(value) ? Number(value) : Number.NaN;

  return priority >= MIN_JOB_PRIORITY && priority <= MAX_JOB_PRIORITY
    ? priority
    : fail(`--priority must be an integer from ${MIN_JOB_PRIORITY} to ${MAX_JOB_PRIORITY}`);
};

const optionalChoice = <Choice extends string>(
  values: OptionValues,
  name: OptionName,
  choices: readonly Choice[],
): Choice | undefined => {
  const value = values[name];

  if (value === undefined) {
    return undefined;
  }

  const choice = choices.find((candidate) => candidate === value);

  return choice ?? fail(`--${name} must be one of ${choices.join(", ")}`);
};

const optionalDate = (values: OptionValues, name: OptionName): string | undefined => {
  const value = values[name];

  if (value === undefined) {
    return undefined;
  }

  const timestamp = Date.parse(value);

  return Number.isNaN(timestamp) ? fail(`--${name} must be an ISO 8601 date`) : new Date(timestamp).toISOString();
};

const requiredPositional = (positionals: readonly string[], name: string): string => {
  const [value, ...rest] = positionals;

  return value !== undefined && value.length > 0 && rest.length === 0 ? value : fail(`Expected ${name}`);
};

const noPositionals = (positionals: readonly string[]): void => {
  if (positionals.length > 0) {
    fail(`Unexpected argument ${positionals[0]}`);
  }
};

const parseData = (value: string): JsonValue => {
  let data: unknown;

  try {
    data = JSON.parse(value);
  } catch (error: unknown) {
    throw new Error(error instanceof Error ? `Invalid --data JSON: ${error.message}` : "Invalid --data JSON");
  }

  return isJsonValue(data) ? data : fail("Invalid --data JSON");
};

const optionalData = (values: OptionValues): JsonValue | undefined =>
  values.data === undefined ? undefined : parseData(values.data);

const atLeastOneChange = <Changes extends object>(changes: Changes): Changes => {
  const defined = withoutUndefined(changes);

  return Object.keys(defined).length > 0 ? defined : fail("Expected at least one change");
};

const retryPolicyOf = (values: OptionValues): QueueChanges["retryPolicy"] => {
  const strategy = optionalChoice(values, "retry-strategy", RETRY_STRATEGIES);
  const baseDelayMs = optionalNonNegativeInteger(values, "retry-base-delay-ms");

  if (strategy === undefined && baseDelayMs === undefined) {
    return undefined;
  }

  return strategy !== undefined && baseDelayMs !== undefined
    ? { strategy, baseDelayMs }
    : fail("--retry-strategy and --retry-base-delay-ms go together");
};

const jobOptionsOf = (values: OptionValues): JobOptions | undefined => {
  const jobOptions = withoutUndefined({
    maxAttempts: optionalPositiveInteger(values, "max-attempts"),
    timeoutMs: optionalPositiveInteger(values, "timeout-ms"),
    priority: optionalPriority(values),
  });

  return Object.keys(jobOptions).length > 0 ? jobOptions : undefined;
};

const projectCommand = <Kind extends string>(kind: Kind) => (positionals: readonly string[], values: OptionValues) => {
  noPositionals(positionals);

  return { kind, projectId: requiredOption(values, "project") };
};

const scheduleCommand = <Kind extends string>(kind: Kind) => (positionals: readonly string[], values: OptionValues) => ({
  kind,
  scheduleId: requiredPositional(positionals, "a schedule ID"),
  projectId: requiredOption(values, "project"),
});

const builders: Readonly<Record<string, CommandBuilder>> = {
  "projects create": (positionals) => ({
    kind: "create-project",
    name: requiredPositional(positionals, "a project name"),
  }),
  "projects list": (positionals) => {
    noPositionals(positionals);

    return { kind: "list-projects" };
  },
  "projects rotate-key": (positionals) => ({
    kind: "rotate-project-key",
    projectId: requiredPositional(positionals, "a project ID"),
  }),
  "api-keys create": (positionals, values) => ({
    kind: "create-api-key",
    name: requiredPositional(positionals, "an API key name"),
    projectId: requiredOption(values, "project"),
  }),
  "api-keys list": projectCommand("list-api-keys"),
  "api-keys revoke": (positionals, values) => ({
    kind: "revoke-api-key",
    keyId: requiredPositional(positionals, "an API key ID"),
    projectId: requiredOption(values, "project"),
  }),
  "worker-key issue": projectCommand("issue-worker-key"),
  "worker-key status": projectCommand("worker-key-status"),
  "queues create": (positionals, values) => ({
    kind: "create-queue",
    name: requiredPositional(positionals, "a queue name"),
    projectId: requiredOption(values, "project"),
    concurrency: optionalPositiveInteger(values, "concurrency"),
    maxAttempts: optionalPositiveInteger(values, "max-attempts"),
    timeoutMs: optionalPositiveInteger(values, "timeout-ms"),
  }),
  "queues list": projectCommand("list-queues"),
  "queues update": (positionals, values) => ({
    kind: "update-queue",
    queueId: requiredPositional(positionals, "a queue ID"),
    projectId: requiredOption(values, "project"),
    changes: atLeastOneChange({
      concurrency: optionalPositiveInteger(values, "concurrency"),
      maxAttempts: optionalPositiveInteger(values, "max-attempts"),
      timeoutMs: optionalPositiveInteger(values, "timeout-ms"),
      retryPolicy: retryPolicyOf(values),
    }),
  }),
  "queues pause": (positionals, values) => ({
    kind: "pause-queue",
    queueId: requiredPositional(positionals, "a queue ID"),
    projectId: requiredOption(values, "project"),
  }),
  "queues resume": (positionals, values) => ({
    kind: "resume-queue",
    queueId: requiredPositional(positionals, "a queue ID"),
    projectId: requiredOption(values, "project"),
  }),
  "jobs submit": (positionals, values) => ({
    kind: "submit-job",
    type: requiredPositional(positionals, "a job type"),
    projectId: requiredOption(values, "project"),
    queue: requiredOption(values, "queue"),
    data: parseData(requiredOption(values, "data")),
    scheduledAt: optionalDate(values, "at"),
    idempotencyKey: values["idempotency-key"],
    priority: optionalPriority(values),
  }),
  "jobs get": (positionals, values) => ({
    kind: "get-job",
    jobId: requiredPositional(positionals, "a job ID"),
    projectId: requiredOption(values, "project"),
  }),
  "jobs list": (positionals, values) => {
    noPositionals(positionals);

    return {
      kind: "list-jobs",
      projectId: requiredOption(values, "project"),
      status: values.status,
      queue: values.queue,
      limit: optionalPositiveInteger(values, "limit"),
      cursor: values.cursor,
    };
  },
  "jobs cancel": (positionals, values) => ({
    kind: "cancel-job",
    jobId: requiredPositional(positionals, "a job ID"),
    projectId: requiredOption(values, "project"),
  }),
  "schedules create": (positionals, values) => ({
    kind: "create-schedule",
    name: requiredPositional(positionals, "a schedule name"),
    projectId: requiredOption(values, "project"),
    queue: requiredOption(values, "queue"),
    cron: requiredOption(values, "cron"),
    type: requiredOption(values, "type"),
    data: parseData(requiredOption(values, "data")),
    timeZone: values["time-zone"],
    overlapPolicy: optionalChoice(values, "overlap", OVERLAP_POLICIES),
    options: jobOptionsOf(values),
  }),
  "schedules list": projectCommand("list-schedules"),
  "schedules get": scheduleCommand("get-schedule"),
  "schedules update": (positionals, values) => ({
    kind: "update-schedule",
    scheduleId: requiredPositional(positionals, "a schedule ID"),
    projectId: requiredOption(values, "project"),
    changes: atLeastOneChange({
      name: values.name,
      queue: values.queue,
      cron: values.cron,
      timeZone: values["time-zone"],
      overlapPolicy: optionalChoice(values, "overlap", OVERLAP_POLICIES),
      type: values.type,
      payload: optionalData(values),
    }),
  }),
  "schedules pause": scheduleCommand("pause-schedule"),
  "schedules resume": scheduleCommand("resume-schedule"),
  "schedules delete": scheduleCommand("delete-schedule"),
  "dead-letters list": (positionals, values) => {
    noPositionals(positionals);

    return {
      kind: "list-dead-letters",
      reason: values.reason,
      messageType: values.type,
      projectId: values.project,
      since: optionalDate(values, "since"),
      limit: optionalPositiveInteger(values, "limit"),
    };
  },
  "dead-letters replay": (positionals) => ({
    kind: "replay-dead-letter",
    deadLetterId: requiredPositional(positionals, "a dead letter ID"),
  }),
  "workers list": (positionals, values) => {
    noPositionals(positionals);

    return { kind: "list-workers", projectId: requiredOption(values, "project"), status: values.status };
  },
  "workers drain": (positionals, values) => ({
    kind: "drain-worker",
    workerId: requiredPositional(positionals, "a worker ID"),
    projectId: requiredOption(values, "project"),
  }),
};

export const parseCommand = (args: readonly string[]): Command => {
  const [resource, action, ...commandArgs] = args;
  const builder = builders[`${resource} ${action}`];

  if (!builder) {
    return fail("Unsupported command");
  }

  const { values, positionals } = parseArgs({ args: [...commandArgs], options, strict: true, allowPositionals: true });

  return withoutUndefined(builder(positionals, values));
};
