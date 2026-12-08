import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { buildApp } from "../../src/app.js";
import { dispatchJob } from "../../src/executions/application/dispatch-job.js";
import { createExecutionCoordinator } from "../../src/executions/application/execution-coordinator.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { cancelJob } from "../../src/jobs/application/cancel-job.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { controlPlaneMigrations } from "../../src/migrations.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { createProject } from "../../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueue, type Queue } from "../../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const ONE_DAY_MS = 86_400_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("job priority and retention", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository;
  let queueRepository: PostgresQueueRepository;
  let jobRepository: PostgresJobRepository;
  let executionRepository: PostgresExecutionRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let outboxRepository: PostgresOutboxRepository;
  let outboxService: PostgresOutboxService;
  let projectId: string;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, controlPlaneMigrations);
    projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    jobRepository = new PostgresJobRepository(database);
    executionRepository = new PostgresExecutionRepository(database);
    jobEventRepository = new PostgresJobEventRepository(database);
    outboxRepository = new PostgresOutboxRepository(database);
    outboxService = new PostgresOutboxService(database);
    const project = createProject({ slug: "job-lifecycle" });
    projectId = project.id;
    await projectRepository.create(project);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createTestQueue = async (name: string, concurrency: number): Promise<Queue> => {
    const queue = createQueue({
      projectId,
      name,
      concurrency,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await queueRepository.create(queue);

    return queue;
  };

  const countRows = async (table: string, jobId: string): Promise<number> => {
    const column = table === "jobs_jobs" ? "id" : "job_id";
    const { rows } = await database!.query<{ total: string }>(
      `SELECT count(*) AS total FROM ${table} WHERE ${column} = $1`,
      [jobId],
    );

    return Number(rows[0]?.total);
  };

  it("hands out pending jobs by priority first and age second", async () => {
    const queue = await createTestQueue("priorities", 1);
    const firstCreatedAt = Date.now();
    let submitted = 0;
    const submit = async (priority: number | undefined): Promise<Job> => {
      const job: Job = {
        ...createJob({
          projectId,
          queueId: queue.id,
          type: "demo.echo",
          payload: null,
          options: priority === undefined ? {} : { priority },
        }),
        createdAt: new Date(firstCreatedAt + submitted).toISOString(),
      };
      submitted += 1;
      await jobRepository.create(job);

      return job;
    };
    const oldest = await submit(undefined);
    const urgent = await submit(10);
    const urgentLater = await submit(10);
    const background = await submit(-5);
    const claimed: string[] = [];

    await expect(outboxService.transaction((session) => jobRepository.hasPendingAhead(oldest, session)))
      .resolves.toBe(true);
    await expect(outboxService.transaction((session) => jobRepository.hasPendingAhead(urgent, session)))
      .resolves.toBe(false);
    await expect(outboxService.transaction((session) => jobRepository.hasPendingAhead(urgentLater, session)))
      .resolves.toBe(true);

    for (let index = 0; index < 4; index += 1) {
      await outboxService.transaction(async (session) => {
        const job = await jobRepository.claimPendingForActiveQueue(queue.id, session);

        if (job) {
          claimed.push(job.id);
          await jobRepository.transitionStatus(projectId, job.id, [JobStatus.PENDING], JobStatus.CANCELLED, session);
        }
      });
    }

    expect(claimed).toEqual([urgent.id, urgentLater.id, oldest.id, background.id]);
  }, TEST_TIMEOUT);

  it("accepts a priority on submission, returns it and rejects one out of range", async () => {
    await createTestQueue("api", 10);
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      executionCoordinator: createExecutionCoordinator({
        queueRepository,
        jobRepository,
        executionRepository,
        jobEventRepository,
        outboxRepository,
        outboxService,
      }),
    });
    const submit = (options: Record<string, unknown> | undefined) => app.inject({
      method: "POST",
      url: `/api/v1/projects/${projectId}/jobs`,
      payload: { type: "demo.echo", queue: "api", payload: null, ...(options ? { options } : {}) },
    });

    try {
      const prioritized = await submit({ priority: 5 });
      const plain = await submit(undefined);
      const fetched = await app.inject({
        method: "GET",
        url: `/api/v1/projects/${projectId}/jobs/${prioritized.json<{ id: string }>().id}`,
      });

      expect(prioritized.statusCode).toBe(201);
      expect(prioritized.json()).toMatchObject({ priority: 5 });
      expect(plain.json()).toMatchObject({ priority: 0 });
      expect(fetched.json()).toMatchObject({ priority: 5 });
      await expect(submit({ priority: 101 })).resolves.toMatchObject({ statusCode: 400 });
      await expect(submit({ priority: 1.5 })).resolves.toMatchObject({ statusCode: 400 });
    } finally {
      await app.close();
    }
  }, TEST_TIMEOUT);

  it("carries the caller's trace context into the execution request", async () => {
    await createTestQueue("traced", 10);
    const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      executionCoordinator: createExecutionCoordinator({
        queueRepository,
        jobRepository,
        executionRepository,
        jobEventRepository,
        outboxRepository,
        outboxService,
      }),
    });
    const submit = (headers: Record<string, string>) => app.inject({
      method: "POST",
      url: `/api/v1/projects/${projectId}/jobs`,
      headers,
      payload: { type: "demo.echo", queue: "traced", payload: null },
    });
    const requestedPayloadOf = async (jobId: string): Promise<Record<string, unknown>> => {
      const { rows } = await database!.query<{ payload: { payload: Record<string, unknown> } }>(
        "SELECT payload FROM events_outbox WHERE event_type = 'execution.requested' AND payload->>'correlationId' = $1",
        [jobId],
      );

      return rows[0]!.payload.payload;
    };

    try {
      const traced = await submit({ traceparent, "idempotency-key": "traced-job" });
      const replayed = await submit({
        traceparent: "00-11111111111111111111111111111111-2222222222222222-01",
        "idempotency-key": "traced-job",
      });
      const malformed = await submit({ traceparent: "garbage" });

      expect(traced.statusCode).toBe(201);
      expect(replayed.json<{ id: string }>().id).toBe(traced.json<{ id: string }>().id);
      await expect(requestedPayloadOf(traced.json<{ id: string }>().id)).resolves.toMatchObject({ traceparent });
      expect(malformed.statusCode).toBe(201);
      await expect(requestedPayloadOf(malformed.json<{ id: string }>().id)).resolves.not.toHaveProperty("traceparent");
    } finally {
      await app.close();
    }
  }, TEST_TIMEOUT);

  it("deletes finished jobs past the cutoff together with their executions, events and idempotency keys", async () => {
    const queue = await createTestQueue("retention", 10);
    const dispatchNew = async (idempotencyKey: string): Promise<Job> => {
      const job = createJob({ projectId, queueId: queue.id, type: "demo.echo", payload: null });
      await jobRepository.createIdempotently(job, {
        projectId,
        key: idempotencyKey,
        requestHash: "hash",
        createdAt: job.createdAt,
      });
      const dispatched = await dispatchJob({
        job,
        queueRepository,
        jobRepository,
        executionRepository,
        jobEventRepository,
        outboxRepository,
        outboxService,
      });

      if (!dispatched.ok) {
        throw new Error(`Dispatch was deferred: ${dispatched.error}`);
      }

      return job;
    };
    const finish = async (job: Job): Promise<void> => {
      const cancelled = await cancelJob({
        projectLookup: createProjectLookup(projectRepository),
        jobRepository,
        executionRepository,
        outboxRepository,
        outboxService,
        projectId,
        jobId: job.id,
      });

      if (!cancelled.ok) {
        throw new Error(`Cancellation failed: ${cancelled.error}`);
      }
    };
    const expired = await dispatchNew("retention-expired");
    const recent = await dispatchNew("retention-recent");
    const unfinished = await dispatchNew("retention-unfinished");
    await finish(expired);
    await finish(recent);
    await database!.query(
      "UPDATE jobs_jobs SET finished_at = $2 WHERE id = $1",
      [expired.id, new Date(Date.now() - 10 * ONE_DAY_MS).toISOString()],
    );
    const { rows: finishedAt } = await database!.query<{ id: string; finished_at: Date | null }>(
      "SELECT id, finished_at FROM jobs_jobs WHERE id = ANY($1::text[])",
      [[recent.id, unfinished.id]],
    );

    expect(finishedAt.find(({ id }) => id === recent.id)?.finished_at).toBeInstanceOf(Date);
    expect(finishedAt.find(({ id }) => id === unfinished.id)?.finished_at).toBeNull();
    await expect(countRows("executions_executions", expired.id)).resolves.toBe(1);
    await expect(countRows("job_events", expired.id)).resolves.toBeGreaterThan(0);

    await expect(jobRepository.deleteFinishedBefore(new Date(Date.now() - 7 * ONE_DAY_MS), 100)).resolves.toBe(1);

    for (const table of ["jobs_jobs", "executions_executions", "job_events", "jobs_idempotency_keys"]) {
      await expect(countRows(table, expired.id)).resolves.toBe(0);
    }
    await expect(countRows("jobs_jobs", recent.id)).resolves.toBe(1);
    await expect(countRows("executions_executions", recent.id)).resolves.toBe(1);
    await expect(countRows("jobs_jobs", unfinished.id)).resolves.toBe(1);
    await jobRepository.deleteFinishedBefore(new Date(Date.now() + ONE_DAY_MS), 100);
    await expect(countRows("jobs_jobs", recent.id)).resolves.toBe(0);
    await expect(countRows("jobs_jobs", unfinished.id)).resolves.toBe(1);
  }, TEST_TIMEOUT);
});
