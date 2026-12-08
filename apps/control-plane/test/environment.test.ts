import { describe, expect, it } from "vitest";
import { loadEnvironment } from "../src/shared/config/environment.js";

const required = {
  DATABASE_URL: "postgres://postgres:postgres@localhost:5432/control_plane",
  RABBITMQ_URL: "amqp://guest:guest@localhost:5672",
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
        shutdownTimeoutMs: 30_000,
      },
    });
  });

  it("reads explicit overrides", () => {
    expect(loadEnvironment({ ...required, PORT: "8080", RETENTION_DAYS: "0", SHUTDOWN_TIMEOUT_MS: "5000" }))
      .toMatchObject({ ok: true, environment: { port: 8080, retentionDays: 0, shutdownTimeoutMs: 5_000 } });
  });

  it("reports every invalid variable at once", () => {
    expect(loadEnvironment({ RABBITMQ_URL: " ", PORT: "70000", RETENTION_DAYS: "seven", SHUTDOWN_TIMEOUT_MS: "1.5" }))
      .toEqual({
        ok: false,
        errors: [
          "DATABASE_URL is required",
          "RABBITMQ_URL is required",
          "PORT must be an integer between 1 and 65535",
          "RETENTION_DAYS must be an integer between 0 and 3650",
          "SHUTDOWN_TIMEOUT_MS must be an integer between 1000 and 600000",
        ],
      });
  });
});
