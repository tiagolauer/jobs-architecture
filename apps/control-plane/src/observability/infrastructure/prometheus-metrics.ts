import { collectDefaultMetrics, Counter, Gauge, Histogram, Registry } from "prom-client";
import type { ExecutionOutcome } from "../../executions/domain/execution-outcome.js";
import type { PlatformStateReader } from "../application/platform-state.js";

export type HttpRequestObservation = Readonly<{
  method: string;
  route: string;
  statusCode: number;
  durationSeconds: number;
}>;

export type StartDecisionObservation = Readonly<{
  decision: string;
  durationSeconds: number;
}>;

export type RenderedMetrics = Readonly<{
  contentType: string;
  body: string;
}>;

export type PrometheusMetricsInput = Readonly<{
  stateReader: PlatformStateReader;
  clock?: () => Date;
  collectProcessMetrics?: boolean;
}>;

const HTTP_DURATION_BUCKETS_SECONDS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5];
const START_DECISION_BUCKETS_SECONDS = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1];
const START_DELAY_BUCKETS_SECONDS = [0.01, 0.05, 0.1, 0.25, 0.5, 1, 5, 15, 60, 300];
const EXECUTION_DURATION_BUCKETS_SECONDS = [0.05, 0.25, 1, 5, 15, 60, 300, 900, 3_600];

export class PrometheusMetrics {
  private readonly registry = new Registry();
  private readonly clock: () => Date;
  private readonly stateReader: PlatformStateReader;
  private readonly jobs: Gauge<"project_id" | "queue" | "status">;
  private readonly deadLetters: Gauge<"reason">;
  private readonly outboxPendingEvents: Gauge;
  private readonly outboxOldestPendingAge: Gauge;
  private readonly workersOnline: Gauge;
  private readonly httpRequestDuration: Histogram<"method" | "route" | "status_code">;
  private readonly executionsFinished: Counter<"project_id" | "queue_id" | "status" | "source">;
  private readonly executionDuration: Histogram<"status">;
  private readonly executionStartDelay: Histogram;
  private readonly startDecisionDuration: Histogram<"decision">;

  constructor({ stateReader, clock = () => new Date(), collectProcessMetrics = true }: PrometheusMetricsInput) {
    this.stateReader = stateReader;
    this.clock = clock;
    this.jobs = new Gauge({
      name: "runner_jobs",
      help: "Unfinished jobs by project, queue and status",
      labelNames: ["project_id", "queue", "status"],
      registers: [this.registry],
    });
    this.deadLetters = new Gauge({
      name: "runner_dead_letters",
      help: "Dead-lettered messages kept by the control plane, by reason",
      labelNames: ["reason"],
      registers: [this.registry],
    });
    this.outboxPendingEvents = new Gauge({
      name: "runner_outbox_pending_events",
      help: "Outbox events not yet confirmed by the broker",
      registers: [this.registry],
    });
    this.outboxOldestPendingAge = new Gauge({
      name: "runner_outbox_oldest_pending_age_seconds",
      help: "Age of the oldest unpublished outbox event",
      registers: [this.registry],
    });
    this.workersOnline = new Gauge({
      name: "runner_workers_online",
      help: "Workers with a heartbeat inside the liveness window",
      registers: [this.registry],
    });
    this.httpRequestDuration = new Histogram({
      name: "runner_http_request_duration_seconds",
      help: "HTTP request duration by method, route and status code",
      labelNames: ["method", "route", "status_code"],
      buckets: HTTP_DURATION_BUCKETS_SECONDS,
      registers: [this.registry],
    });

    this.executionsFinished = new Counter({
      name: "runner_executions_finished_total",
      help: "Finished executions by project, queue, final status and what finished them",
      labelNames: ["project_id", "queue_id", "status", "source"],
      registers: [this.registry],
    });
    this.executionDuration = new Histogram({
      name: "runner_execution_duration_seconds",
      help: "Time between the accepted start and the worker report, by final status",
      labelNames: ["status"],
      buckets: EXECUTION_DURATION_BUCKETS_SECONDS,
      registers: [this.registry],
    });
    this.executionStartDelay = new Histogram({
      name: "runner_execution_start_delay_seconds",
      help: "Time between dispatch and the start a worker reported",
      buckets: START_DELAY_BUCKETS_SECONDS,
      registers: [this.registry],
    });
    this.startDecisionDuration = new Histogram({
      name: "runner_start_decision_duration_seconds",
      help: "Time the control plane takes to decide a start request and publish the answer",
      labelNames: ["decision"],
      buckets: START_DECISION_BUCKETS_SECONDS,
      registers: [this.registry],
    });

    if (collectProcessMetrics) {
      collectDefaultMetrics({ register: this.registry });
    }
  }

  observeHttpRequest({ method, route, statusCode, durationSeconds }: HttpRequestObservation): void {
    this.httpRequestDuration.observe({ method, route, status_code: String(statusCode) }, durationSeconds);
  }

  observeExecutionFinished({
    projectId,
    queueId,
    status,
    source,
    startDelaySeconds,
    durationSeconds,
  }: ExecutionOutcome): void {
    this.executionsFinished.inc({ project_id: projectId, queue_id: queueId, status, source });

    if (durationSeconds !== undefined) {
      this.executionDuration.observe({ status }, durationSeconds);
    }

    if (startDelaySeconds !== undefined) {
      this.executionStartDelay.observe(startDelaySeconds);
    }
  }

  observeStartDecision({ decision, durationSeconds }: StartDecisionObservation): void {
    this.startDecisionDuration.observe({ decision }, durationSeconds);
  }

  async render(): Promise<RenderedMetrics> {
    const state = await this.stateReader.read(this.clock());
    this.jobs.reset();

    for (const entry of state.jobBacklog) {
      this.jobs.set({ project_id: entry.projectId, queue: entry.queueName, status: entry.status }, entry.count);
    }

    this.deadLetters.reset();

    for (const entry of state.deadLetters) {
      this.deadLetters.set({ reason: entry.reason }, entry.count);
    }

    this.outboxPendingEvents.set(state.outboxPendingEvents);
    this.outboxOldestPendingAge.set(state.outboxOldestPendingAgeSeconds);
    this.workersOnline.set(state.workersOnline);

    return { contentType: this.registry.contentType, body: await this.registry.metrics() };
  }
}
