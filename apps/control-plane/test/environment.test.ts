import { describe, expect, it } from "vitest";
import { loadEnvironment } from "../src/shared/config/environment.js";

const required = {
  DATABASE_URL: "postgres://postgres:postgres@localhost:5432/control_plane",
  RABBITMQ_URL: "amqp://guest:guest@localhost:5672",
  ADMIN_TOKEN: "test-admin-token-0123456789abcdef0123",
} as const;

describe("loadEnvironment", () => {
  it("applies defaults when only the required variables are set", () => {
    expect(loadEnvironment(required)).toEqual({
      ok: true,
      environment: {
        databaseUrl: required.DATABASE_URL,
        rabbitMqUrl: required.RABBITMQ_URL,
        port: 3000,
        retentionDays: 7,
        jobRetentionDays: 0,
        dispatchRedeliverySeconds: 60,
        shutdownTimeoutMs: 30_000,
        adminToken: required.ADMIN_TOKEN,
        logLevel: "info",
      },
    });
  });

  it("reads explicit overrides", () => {
    expect(loadEnvironment({
      ...required,
      PORT: "8080",
      RETENTION_DAYS: "0",
      DISPATCH_REDELIVERY_SECONDS: "0",
      SHUTDOWN_TIMEOUT_MS: "5000",
      LOG_LEVEL: "debug",
    })).toMatchObject({
      ok: true,
      environment: {
        port: 8080,
        retentionDays: 0,
        dispatchRedeliverySeconds: 0,
        shutdownTimeoutMs: 5_000,
        logLevel: "debug",
      },
    });
  });

  it("leaves the metrics endpoint open unless a token is set", () => {
    const metricsToken = "test-metrics-token-0123456789abcdef01";

    expect(loadEnvironment(required)).toMatchObject({ ok: true, environment: { metricsToken: undefined } });
    expect(loadEnvironment({ ...required, METRICS_TOKEN: ` ${metricsToken} ` }))
      .toMatchObject({ ok: true, environment: { metricsToken } });
    expect(loadEnvironment({ ...required, METRICS_TOKEN: "short" })).toEqual({
      ok: false,
      errors: ["METRICS_TOKEN must have at least 32 characters when set"],
    });
  });

  it("accepts a previous worker key secret only next to a current one", () => {
    const workerKeySecret = "test-worker-key-secret-0123456789abcdef";
    const previousWorkerKeySecret = "test-previous-worker-key-secret-01234567";

    expect(loadEnvironment({
      ...required,
      WORKER_KEY_SECRET: workerKeySecret,
      WORKER_KEY_SECRET_PREVIOUS: previousWorkerKeySecret,
    })).toMatchObject({ ok: true, environment: { workerKeySecret, previousWorkerKeySecret } });
    expect(loadEnvironment({ ...required, WORKER_KEY_SECRET_PREVIOUS: previousWorkerKeySecret })).toEqual({
      ok: false,
      errors: ["WORKER_KEY_SECRET_PREVIOUS requires WORKER_KEY_SECRET"],
    });
  });

  it("reports every invalid variable at once", () => {
    expect(loadEnvironment({
      RABBITMQ_URL: " ",
      PORT: "70000",
      RETENTION_DAYS: "seven",
      DISPATCH_REDELIVERY_SECONDS: "86401",
      SHUTDOWN_TIMEOUT_MS: "1.5",
      ADMIN_TOKEN: "too-short",
      LOG_LEVEL: "verbose",
    }))
      .toEqual({
        ok: false,
        errors: [
          "DATABASE_URL is required",
          "RABBITMQ_URL is required",
          "PORT must be an integer between 1 and 65535",
          "RETENTION_DAYS must be an integer between 0 and 3650",
          "DISPATCH_REDELIVERY_SECONDS must be an integer between 0 and 86400",
          "SHUTDOWN_TIMEOUT_MS must be an integer between 1000 and 600000",
          "ADMIN_TOKEN is required and must have at least 32 characters",
          "LOG_LEVEL must be one of fatal, error, warn, info, debug, trace, silent",
        ],
      });
  });
});
