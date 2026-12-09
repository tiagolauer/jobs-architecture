export type Environment = Readonly<{
  databaseUrl: string;
  rabbitMqUrl: string;
  port: number;
  retentionDays: number;
  jobRetentionDays: number;
  dispatchRedeliverySeconds: number;
  shutdownTimeoutMs: number;
  adminToken: string;
  metricsToken: string | undefined;
  workerKeySecret: string | undefined;
  previousWorkerKeySecret: string | undefined;
  logLevel: LogLevel;
}>;

export const LOG_LEVELS = ["fatal", "error", "warn", "info", "debug", "trace", "silent"] as const;

export type LogLevel = (typeof LOG_LEVELS)[number];

export type LoadEnvironmentResult =
  | Readonly<{ ok: true; environment: Environment }>
  | Readonly<{ ok: false; errors: readonly string[] }>;

type EnvironmentSource = Readonly<Record<string, string | undefined>>;

type IntegerRule = Readonly<{
  name: string;
  defaultValue: number;
  minimum: number;
  maximum: number;
}>;

const PORT_RULE: IntegerRule = { name: "PORT", defaultValue: 3000, minimum: 1, maximum: 65_535 };
const RETENTION_DAYS_RULE: IntegerRule = { name: "RETENTION_DAYS", defaultValue: 7, minimum: 0, maximum: 3_650 };
const JOB_RETENTION_DAYS_RULE: IntegerRule = { name: "JOB_RETENTION_DAYS", defaultValue: 0, minimum: 0, maximum: 3_650 };
const DISPATCH_REDELIVERY_SECONDS_RULE: IntegerRule = {
  name: "DISPATCH_REDELIVERY_SECONDS",
  defaultValue: 60,
  minimum: 0,
  maximum: 86_400,
};
const SHUTDOWN_TIMEOUT_MS_RULE: IntegerRule = {
  name: "SHUTDOWN_TIMEOUT_MS",
  defaultValue: 30_000,
  minimum: 1_000,
  maximum: 600_000,
};
const DEFAULT_LOG_LEVEL: LogLevel = "info";
const MINIMUM_ADMIN_TOKEN_LENGTH = 32;
const MINIMUM_METRICS_TOKEN_LENGTH = 32;
const MINIMUM_WORKER_KEY_SECRET_LENGTH = 32;
const INTEGER_PATTERN = /^\d+$/;

const readRequired = (source: EnvironmentSource, name: string, errors: string[]): string => {
  const value = source[name]?.trim() ?? "";

  if (value.length === 0) {
    errors.push(`${name} is required`);
  }

  return value;
};

const readInteger = (source: EnvironmentSource, rule: IntegerRule, errors: string[]): number => {
  const raw = source[rule.name]?.trim();

  if (raw === undefined || raw.length === 0) {
    return rule.defaultValue;
  }

  const value = Number(raw);

  if (!INTEGER_PATTERN.test(raw) || value < rule.minimum || value > rule.maximum) {
    errors.push(`${rule.name} must be an integer between ${rule.minimum} and ${rule.maximum}`);

    return rule.defaultValue;
  }

  return value;
};

const readAdminToken = (source: EnvironmentSource, errors: string[]): string => {
  const token = source.ADMIN_TOKEN?.trim() ?? "";

  if (token.length < MINIMUM_ADMIN_TOKEN_LENGTH) {
    errors.push(`ADMIN_TOKEN is required and must have at least ${MINIMUM_ADMIN_TOKEN_LENGTH} characters`);
  }

  return token;
};

const readOptionalSecret = (
  source: EnvironmentSource,
  name: string,
  minimumLength: number,
  errors: string[],
): string | undefined => {
  const secret = source[name]?.trim() ?? "";

  if (secret.length === 0) {
    return undefined;
  }

  if (secret.length < minimumLength) {
    errors.push(`${name} must have at least ${minimumLength} characters when set`);
  }

  return secret;
};

const isLogLevel = (value: string): value is LogLevel => LOG_LEVELS.some((level) => level === value);

const readLogLevel = (source: EnvironmentSource, errors: string[]): LogLevel => {
  const raw = source.LOG_LEVEL?.trim();

  if (raw === undefined || raw.length === 0) {
    return DEFAULT_LOG_LEVEL;
  }

  if (!isLogLevel(raw)) {
    errors.push(`LOG_LEVEL must be one of ${LOG_LEVELS.join(", ")}`);

    return DEFAULT_LOG_LEVEL;
  }

  return raw;
};

export const loadEnvironment = (source: EnvironmentSource): LoadEnvironmentResult => {
  const errors: string[] = [];
  const environment: Environment = {
    databaseUrl: readRequired(source, "DATABASE_URL", errors),
    rabbitMqUrl: readRequired(source, "RABBITMQ_URL", errors),
    port: readInteger(source, PORT_RULE, errors),
    retentionDays: readInteger(source, RETENTION_DAYS_RULE, errors),
    jobRetentionDays: readInteger(source, JOB_RETENTION_DAYS_RULE, errors),
    dispatchRedeliverySeconds: readInteger(source, DISPATCH_REDELIVERY_SECONDS_RULE, errors),
    shutdownTimeoutMs: readInteger(source, SHUTDOWN_TIMEOUT_MS_RULE, errors),
    adminToken: readAdminToken(source, errors),
    metricsToken: readOptionalSecret(source, "METRICS_TOKEN", MINIMUM_METRICS_TOKEN_LENGTH, errors),
    workerKeySecret: readOptionalSecret(source, "WORKER_KEY_SECRET", MINIMUM_WORKER_KEY_SECRET_LENGTH, errors),
    previousWorkerKeySecret: readOptionalSecret(
      source,
      "WORKER_KEY_SECRET_PREVIOUS",
      MINIMUM_WORKER_KEY_SECRET_LENGTH,
      errors,
    ),
    logLevel: readLogLevel(source, errors),
  };

  if (environment.previousWorkerKeySecret !== undefined && environment.workerKeySecret === undefined) {
    errors.push("WORKER_KEY_SECRET_PREVIOUS requires WORKER_KEY_SECRET");
  }

  return errors.length > 0 ? { ok: false, errors } : { ok: true, environment };
};
