import { describe, expect, it } from "vitest";
import type { PlatformState, PlatformStateReader } from "../../src/observability/application/platform-state.js";
import { runReadinessChecks } from "../../src/observability/application/platform-state.js";
import { PrometheusMetrics } from "../../src/observability/infrastructure/prometheus-metrics.js";

const NOW = new Date("2026-12-08T12:00:00.000Z");

const createReader = (states: PlatformState[]): PlatformStateReader & { readonly calls: Date[] } => {
  const calls: Date[] = [];

  return {
    calls,
    read: async (now) => {
      calls.push(now);
      const state = states.shift();

      if (!state) {
        throw new Error("No platform state left");
      }

      return state;
    },
  };
};

const emptyState: PlatformState = {
  jobBacklog: [],
  deadLetters: [],
  outboxPendingEvents: 0,
  outboxOldestPendingAgeSeconds: 0,
  workersOnline: 0,
};

describe("PrometheusMetrics", () => {
  it("exposes the platform state read at scrape time", async () => {
    const reader = createReader([{
      jobBacklog: [
        { projectId: "prj_1", queueName: "emails", status: "pending", count: 7 },
        { projectId: "prj_1", queueName: "emails", status: "running", count: 2 },
      ],
      deadLetters: [{ reason: "invalid_message", count: 2 }],
      outboxPendingEvents: 3,
      outboxOldestPendingAgeSeconds: 42.5,
      workersOnline: 4,
    }]);
    const metrics = new PrometheusMetrics({ stateReader: reader, clock: () => NOW, collectProcessMetrics: false });

    const { body, contentType } = await metrics.render();

    expect(contentType).toContain("text/plain");
    expect(reader.calls).toEqual([NOW]);
    expect(body).toContain('runner_jobs{project_id="prj_1",queue="emails",status="pending"} 7');
    expect(body).toContain('runner_jobs{project_id="prj_1",queue="emails",status="running"} 2');
    expect(body).toContain('runner_dead_letters{reason="invalid_message"} 2');
    expect(body).toContain("runner_outbox_pending_events 3");
    expect(body).toContain("runner_outbox_oldest_pending_age_seconds 42.5");
    expect(body).toContain("runner_workers_online 4");
  });

  it("drops backlog series that no longer exist instead of reporting stale values", async () => {
    const reader = createReader([
      { ...emptyState, jobBacklog: [{ projectId: "prj_1", queueName: "emails", status: "pending", count: 7 }] },
      emptyState,
    ]);
    const metrics = new PrometheusMetrics({ stateReader: reader, collectProcessMetrics: false });

    await metrics.render();
    const { body } = await metrics.render();

    expect(body).not.toContain("runner_jobs{");
  });

  it("records HTTP request durations by method, route and status", async () => {
    const metrics = new PrometheusMetrics({ stateReader: createReader([emptyState]), collectProcessMetrics: false });

    metrics.observeHttpRequest({ method: "GET", route: "/api/v1/projects/:projectId", statusCode: 404, durationSeconds: 0.02 });
    const { body } = await metrics.render();

    expect(body).toContain(
      'runner_http_request_duration_seconds_count{method="GET",route="/api/v1/projects/:projectId",status_code="404"} 1',
    );
    expect(body).toContain(
      'runner_http_request_duration_seconds_bucket{le="0.025",method="GET",route="/api/v1/projects/:projectId",status_code="404"} 1',
    );
  });

  it("counts finished executions and records how long they waited and ran", async () => {
    const metrics = new PrometheusMetrics({ stateReader: createReader([emptyState]), collectProcessMetrics: false });

    const owner = { projectId: "prj_1", queueId: "que_1" } as const;
    metrics.observeExecutionFinished({ ...owner, status: "succeeded", source: "worker_report", startDelaySeconds: 0.2, durationSeconds: 3 });
    metrics.observeExecutionFinished({ ...owner, status: "succeeded", source: "worker_report", startDelaySeconds: undefined, durationSeconds: undefined });
    metrics.observeExecutionFinished({ ...owner, status: "failed", source: "worker_report", startDelaySeconds: 0.4, durationSeconds: 0.01 });
    metrics.observeExecutionFinished({ ...owner, status: "abandoned", source: "lease_expired", startDelaySeconds: undefined, durationSeconds: undefined });
    metrics.observeExecutionFinished({ ...owner, status: "failed", source: "undeliverable", startDelaySeconds: undefined, durationSeconds: undefined });
    metrics.observeStartDecision({ decision: "accepted", durationSeconds: 0.004 });
    const { body } = await metrics.render();

    expect(body).toContain('runner_executions_finished_total{project_id="prj_1",queue_id="que_1",status="succeeded",source="worker_report"} 2');
    expect(body).toContain('runner_executions_finished_total{project_id="prj_1",queue_id="que_1",status="failed",source="worker_report"} 1');
    expect(body).toContain('runner_executions_finished_total{project_id="prj_1",queue_id="que_1",status="abandoned",source="lease_expired"} 1');
    expect(body).toContain('runner_executions_finished_total{project_id="prj_1",queue_id="que_1",status="failed",source="undeliverable"} 1');
    expect(body).toContain('runner_execution_duration_seconds_count{status="succeeded"} 1');
    expect(body).toContain('runner_execution_duration_seconds_bucket{le="5",status="succeeded"} 1');
    expect(body).toContain("runner_execution_start_delay_seconds_count 2");
    expect(body).toContain('runner_start_decision_duration_seconds_bucket{le="0.005",decision="accepted"} 1');
  });

  it("includes process metrics by default", async () => {
    const metrics = new PrometheusMetrics({ stateReader: createReader([emptyState]) });

    const { body } = await metrics.render();

    expect(body).toContain("process_cpu_user_seconds_total");
  });
});

describe("runReadinessChecks", () => {
  it("reports every dependency and is ready only when all of them pass", async () => {
    await expect(runReadinessChecks([
      { name: "postgres", check: async () => undefined },
      { name: "rabbitmq", check: async () => Promise.reject(new Error("down")) },
    ])).resolves.toEqual({ ready: false, checks: { postgres: "ok", rabbitmq: "failed" } });
    await expect(runReadinessChecks([{ name: "postgres", check: async () => undefined }]))
      .resolves.toEqual({ ready: true, checks: { postgres: "ok" } });
  });
});
