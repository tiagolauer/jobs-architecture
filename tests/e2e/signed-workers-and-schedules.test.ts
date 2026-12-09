import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import type { WorkerRegisteredMessage } from "../../packages/protocol/src/index.js";
import { isDockerAvailable } from "../../packages/testing/src/index.js";
import { createWorker, RabbitMqWorkerTransport } from "../../packages/worker/src/index.js";
import { createDatabase } from "../../apps/control-plane/src/shared/database/factory.js";
import { SCHEDULES_TABLE } from "../../apps/control-plane/src/schedules/infrastructure/schedules-migration.js";
import { ADMIN_TOKEN, startControlPlaneProcess, waitFor } from "./control-plane-process.js";

const TEST_TIMEOUT_MS = 240_000;
const WORKER_KEY_SECRET = "e2e-worker-key-secret-0123456789abcdef";
const METRICS_TOKEN = "e2e-metrics-token-0123456789abcdef0123";
const TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const JOB_TYPE = "report.build";
const QUEUE = "reports";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type JobResponse = Readonly<{ id: string; type: string; status: string }>;
type DeadLetterResponse = Readonly<{ routingKey: string; messageType: string | null; reason: string | null }>;
type ScheduleResponse = Readonly<{ id: string; lastRunAt: string | null; nextRunAt: string | null }>;
type HandledJob = Readonly<{ jobId: string; traceparent: string | undefined }>;

describeDocker("signed workers, dead letters and schedules in one control plane process", () => {
  it("runs scheduled and traced work on a signed worker while a forged registration is dead-lettered", async () => {
    const controlPlane = await startControlPlaneProcess({ WORKER_KEY_SECRET, METRICS_TOKEN });
    const { request, rabbitMq, postgres } = controlPlane;
    const database = createDatabase({ connectionString: postgres.connectionString });
    const handled: HandledJob[] = [];
    let worker: ReturnType<typeof createWorker> | undefined;
    let forger: RabbitMqWorkerTransport | undefined;

    try {
      const project = await request<{ id: string; apiKey: string }>("POST", "/api/v1/projects", ADMIN_TOKEN, {
        slug: "signed-and-scheduled",
      });
      const projectId = project.body.id;
      const apiKey = project.body.apiKey;
      const projectPath = `/api/v1/projects/${projectId}`;
      const queue = await request<unknown>("POST", `${projectPath}/queues`, apiKey, {
        name: QUEUE,
        concurrency: 5,
        maxAttempts: 1,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      });
      const keyBefore = await request<unknown>("GET", `${projectPath}/worker-key`, apiKey);
      const issued = await request<{ workerKey: string; version: number }>("POST", `${projectPath}/worker-key`, apiKey);
      const keyAfter = await request<unknown>("GET", `${projectPath}/worker-key`, apiKey);

      expect(queue.status).toBe(201);
      expect(keyBefore.body).toEqual({ configured: true, required: false, version: 0 });
      expect(issued.status).toBe(201);
      expect(issued.body).toMatchObject({ version: 1, workerKey: expect.stringMatching(/^wk_/) });
      expect(keyAfter.body).toEqual({ configured: true, required: true, version: 1 });

      worker = createWorker({
        projectId,
        name: "signed-reporter",
        queues: [QUEUE],
        transport: new RabbitMqWorkerTransport({ url: rabbitMq.connectionString, workerKey: issued.body.workerKey }),
        heartbeatIntervalMs: 500,
        gracePeriodMs: 5_000,
      });
      worker.handle(JOB_TYPE, async (payload, context) => {
        handled.push({ jobId: context.jobId, traceparent: context.traceparent });

        return payload;
      });
      await worker.start();
      await waitFor(async () => {
        const online = await request<{ items: readonly unknown[] }>("GET", `${projectPath}/workers?status=online`, apiKey);

        return online.body.items.length === 1 ? online : undefined;
      }, "the signed worker to register and send heartbeats");

      forger = new RabbitMqWorkerTransport({ url: rabbitMq.connectionString });
      await forger.connect();
      const forgedWorkerId = `wrk_${randomUUID()}`;
      const forgedRegistration: WorkerRegisteredMessage = {
        messageId: randomUUID(),
        messageType: "worker.registered",
        version: 1,
        occurredAt: new Date().toISOString(),
        correlationId: projectId,
        payload: {
          workerId: forgedWorkerId,
          name: "forged",
          queues: [QUEUE],
          capabilities: [JOB_TYPE],
          runtimeVersion: process.version,
        },
      };
      await forger.publish(`project.${projectId}.worker.registered`, forgedRegistration);
      const deadLetter = await waitFor(async () => {
        const listed = await request<{ deadLetters: readonly DeadLetterResponse[] }>(
          "GET",
          "/api/v1/dead-letters",
          ADMIN_TOKEN,
        );

        return listed.body.deadLetters.find(({ routingKey }) => routingKey === `project.${projectId}.worker.registered`);
      }, "the forged registration to be stored as a dead letter");
      const forgedWorker = await request<unknown>("GET", `${projectPath}/workers/${forgedWorkerId}`, apiKey);
      const deadLettersForProjectKey = await request<unknown>("GET", "/api/v1/dead-letters", apiKey);

      expect(deadLetter).toMatchObject({ messageType: "worker.registered", reason: "unauthenticated" });
      expect(forgedWorker.status).toBe(404);
      expect(deadLettersForProjectKey.status).toBe(403);

      const schedule = await request<ScheduleResponse>("POST", `${projectPath}/schedules`, apiKey, {
        name: "nightly-report",
        queue: QUEUE,
        cron: "0 3 * * *",
        type: JOB_TYPE,
        payload: { kind: "nightly" },
      });
      expect(schedule.status).toBe(201);
      await database.query(`UPDATE ${SCHEDULES_TABLE} SET next_run_at = now() WHERE id = $1`, [schedule.body.id]);
      const scheduledJob = await waitFor(async () => {
        const jobs = await request<{ items: readonly JobResponse[] }>(
          "GET",
          `${projectPath}/jobs?status=succeeded&queue=${QUEUE}`,
          apiKey,
        );

        return jobs.body.items.find(({ type }) => type === JOB_TYPE);
      }, "the job created by the schedule to succeed on the signed worker");
      const advanced = await request<ScheduleResponse>("GET", `${projectPath}/schedules/${schedule.body.id}`, apiKey);

      expect(advanced.body.lastRunAt).not.toBeNull();
      expect(Date.parse(advanced.body.nextRunAt ?? "")).toBeGreaterThan(Date.now());

      const traced = await request<JobResponse>(
        "POST",
        `${projectPath}/jobs`,
        apiKey,
        { type: JOB_TYPE, queue: QUEUE, payload: { kind: "ad hoc" } },
        { traceparent: TRACEPARENT },
      );
      await waitFor(async () => {
        const job = await request<JobResponse>("GET", `${projectPath}/jobs/${traced.body.id}`, apiKey);

        return job.body.status === "succeeded" ? job : undefined;
      }, "the traced job to succeed on the signed worker");

      expect(handled).toEqual([
        { jobId: scheduledJob.id, traceparent: undefined },
        { jobId: traced.body.id, traceparent: TRACEPARENT },
      ]);

      const anonymousMetrics = await request<unknown>("GET", "/metrics");
      const metrics = await request<string>("GET", "/metrics", METRICS_TOKEN);

      expect(anonymousMetrics.status).toBe(401);
      expect(metrics.status).toBe(200);
      expect(metrics.body).toContain('runner_dead_letters{reason="unauthenticated"} 1');
      expect(metrics.body).toMatch(new RegExp(
        `runner_executions_finished_total\\{project_id="${projectId}",queue_id="que_[^"]+",status="succeeded",source="worker_report"\\} 2`,
      ));
      expect(metrics.body).toContain('runner_start_decision_duration_seconds_count{decision="accepted"} 2');
      expect(metrics.body).toContain("runner_workers_online 1");

      await worker.shutdown();
      worker = undefined;
      const exitCode = await controlPlane.terminate();

      if (process.platform !== "win32") {
        expect(exitCode).toBe(0);
      }
    } finally {
      await worker?.shutdown();
      await forger?.close();
      await database.end();
      await controlPlane.stop();
    }
  }, TEST_TIMEOUT_MS);
});
