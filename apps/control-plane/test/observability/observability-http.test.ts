import { afterEach, describe, expect, it } from "vitest";
import { buildApp } from "../../src/app.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import type { PlatformStateReader, ReadinessCheck } from "../../src/observability/application/platform-state.js";
import { PrometheusMetrics } from "../../src/observability/infrastructure/prometheus-metrics.js";
import {
  InMemoryJobRepository,
  InMemoryProjectRepository,
  InMemoryQueueRepository,
} from "../support/in-memory-repositories.js";

const healthyReader: PlatformStateReader = {
  read: async () => ({
    jobBacklog: [{ projectId: "prj_1", queueName: "emails", status: "pending", count: 5 }],
    deadLetters: [],
    outboxPendingEvents: 1,
    outboxOldestPendingAgeSeconds: 3,
    workersOnline: 2,
  }),
};

describe("observability HTTP routes", () => {
  const apps: Array<ReturnType<typeof buildApp>> = [];

  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });

  const createApp = (
    stateReader: PlatformStateReader = healthyReader,
    readinessChecks: readonly ReadinessCheck[] = [],
  ) => {
    const app = buildApp({
      projectRepository: new InMemoryProjectRepository(),
      queueRepository: new InMemoryQueueRepository(),
      jobRepository: new InMemoryJobRepository() as unknown as JobRepository,
      observability: {
        metrics: new PrometheusMetrics({ stateReader, collectProcessMetrics: false }),
        readinessChecks,
      },
    });
    apps.push(app);

    return app;
  };

  it("serves platform gauges and request histograms in the Prometheus text format", async () => {
    const app = createApp();
    await app.inject({ method: "GET", url: "/api/v1/projects/prj_not-an-identifier" });

    const response = await app.inject({ method: "GET", url: "/metrics" });

    expect(response.statusCode).toBe(200);
    expect(response.headers["content-type"]).toContain("text/plain");
    expect(response.body).toContain('runner_jobs{project_id="prj_1",queue="emails",status="pending"} 5');
    expect(response.body).toContain(
      'runner_http_request_duration_seconds_count{method="GET",route="/api/v1/projects/:projectId",status_code="404"} 1',
    );
  });

  it("answers 503 when the platform state cannot be read", async () => {
    const app = createApp({ read: async () => Promise.reject(new Error("database down")) });

    const response = await app.inject({ method: "GET", url: "/metrics" });

    expect(response.statusCode).toBe(503);
    expect(response.json()).toMatchObject({ error: { code: "NOT_READY" } });
  });

  it("reports readiness per dependency", async () => {
    const ready = createApp(healthyReader, [{ name: "postgres", check: async () => undefined }]);
    const notReady = createApp(healthyReader, [
      { name: "postgres", check: async () => undefined },
      { name: "rabbitmq", check: async () => Promise.reject(new Error("disconnected")) },
    ]);

    const readyResponse = await ready.inject({ method: "GET", url: "/health/ready" });
    const notReadyResponse = await notReady.inject({ method: "GET", url: "/health/ready" });

    expect(readyResponse.statusCode).toBe(200);
    expect(readyResponse.json()).toEqual({ status: "ok", checks: { postgres: "ok" } });
    expect(notReadyResponse.statusCode).toBe(503);
    expect(notReadyResponse.json()).toEqual({
      status: "unavailable",
      checks: { postgres: "ok", rabbitmq: "failed" },
    });
  });

  it("asks for the metrics token when one is configured", async () => {
    const metricsToken = "test-metrics-token-0123456789abcdef01";
    const app = buildApp({
      projectRepository: new InMemoryProjectRepository(),
      queueRepository: new InMemoryQueueRepository(),
      jobRepository: new InMemoryJobRepository() as unknown as JobRepository,
      observability: {
        metrics: new PrometheusMetrics({ stateReader: healthyReader, collectProcessMetrics: false }),
        metricsToken,
      },
    });
    apps.push(app);

    const anonymous = await app.inject({ method: "GET", url: "/metrics" });
    const wrong = await app.inject({ method: "GET", url: "/metrics", headers: { authorization: "Bearer nope" } });
    const authorized = await app.inject({
      method: "GET",
      url: "/metrics",
      headers: { authorization: `Bearer ${metricsToken}` },
    });
    const probe = await app.inject({ method: "GET", url: "/health/ready" });

    expect(anonymous.statusCode).toBe(401);
    expect(anonymous.headers["www-authenticate"]).toBe("Bearer");
    expect(anonymous.json()).toMatchObject({ error: { code: "UNAUTHORIZED" } });
    expect(wrong.statusCode).toBe(401);
    expect(authorized.statusCode).toBe(200);
    expect(authorized.body).toContain("runner_workers_online 2");
    expect(probe.statusCode).toBe(200);
  });

  it("does not expose metrics when none are configured", async () => {
    const app = buildApp({
      projectRepository: new InMemoryProjectRepository(),
      queueRepository: new InMemoryQueueRepository(),
      jobRepository: new InMemoryJobRepository() as unknown as JobRepository,
    });
    apps.push(app);

    await expect(app.inject({ method: "GET", url: "/metrics" })).resolves.toMatchObject({ statusCode: 404 });
  });
});
