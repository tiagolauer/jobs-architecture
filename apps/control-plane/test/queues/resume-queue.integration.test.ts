import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { buildApp } from "../../src/app.js";
import { createExecutionCoordinator } from "../../src/executions/application/execution-coordinator.js";
import { executionsMigration } from "../../src/executions/infrastructure/executions-migration.js";
import { executionStartedAtMigration } from "../../src/executions/infrastructure/execution-started-at-migration.js";
import { executionCompletionMigration } from "../../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../src/executions/infrastructure/execution-reliability-migration.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob } from "../../src/jobs/domain/job.js";
import { submitJob } from "../../src/jobs/application/submit-job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { jobCancellationMigration } from "../../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobEventsMigration } from "../../src/jobs/infrastructure/job-events-migration.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { createProject } from "../../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { pauseQueue } from "../../src/queues/application/pause-queue.js";
import { resumeQueue } from "../../src/queues/application/resume-queue.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { QueueStatus } from "../../src/queues/domain/queue-status.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { queuesMigration } from "../../src/queues/infrastructure/queues-migration.js";
import { scheduledJobsDueIndexMigration } from "../../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { EVENTS_OUTBOX_TABLE, eventsOutboxMigration } from "../../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("queue resume", () => {
  let database: Database;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>>;
  let projectRepository: PostgresProjectRepository;
  let queueRepository: PostgresQueueRepository;
  let jobRepository: PostgresJobRepository;
  let executionRepository: PostgresExecutionRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let outboxRepository: PostgresOutboxRepository;
  let outboxService: PostgresOutboxService;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [
      projectsMigration,
      queuesMigration,
      jobsMigration,
      scheduledJobsDueIndexMigration,
      jobRetryLifecycleMigration,
      jobCancellationMigration,
      jobCancellationValidationMigration,
      executionsMigration,
      executionStartedAtMigration,
      executionCompletionMigration,
      executionFailureMigration,
      executionReliabilityMigration,
      eventsOutboxMigration,
      jobEventsMigration,
    ]);
    projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    jobRepository = new PostgresJobRepository(database);
    executionRepository = new PostgresExecutionRepository(database);
    jobEventRepository = new PostgresJobEventRepository(database);
    outboxRepository = new PostgresOutboxRepository(database);
    outboxService = new PostgresOutboxService(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createScenario = async (slug: string, pendingCount = 0) => {
    const project = createProject({ slug });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: false,
    });
    await projectRepository.create(project);
    await queueRepository.create(queue);
    const jobs = Array.from({ length: pendingCount }, (_, index) => createJob({
      projectId: project.id,
      queueId: queue.id,
      type: "demo.echo",
      payload: { index },
    }));
    await Promise.all(jobs.map((job) => jobRepository.create(job)));

    return { project, queue, jobs };
  };

  const resume = (projectId: string, queueId: string) => resumeQueue({
    projectLookup: createProjectLookup(projectRepository),
    queueRepository,
    jobRepository,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
    projectId,
    queueId,
  });

  it("activates a paused queue and atomically dispatches every pending job", async () => {
    const { project, queue, jobs } = await createScenario("resume-multiple", 3);

    await expect(resume(project.id, queue.id)).resolves.toMatchObject({
      ok: true,
      queue: { status: QueueStatus.ACTIVE, enabled: true },
      dispatched: 3,
    });

    for (const job of jobs) {
      await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({ status: JobStatus.QUEUED });
      await expect(executionRepository.listByJob(job.id)).resolves.toHaveLength(1);
    }

    const outbox = await database.query<{ count: string }>(
      `SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE} WHERE project_id = $1`,
      [project.id],
    );
    expect(outbox.rows).toEqual([{ count: "3" }]);
  }, TEST_TIMEOUT);

  it("is idempotent when active and under concurrent resume calls", async () => {
    const { project, queue, jobs } = await createScenario("resume-concurrent", 2);

    const results = await Promise.all([resume(project.id, queue.id), resume(project.id, queue.id)]);
    expect(results).toEqual([
      expect.objectContaining({ ok: true, queue: expect.objectContaining({ status: QueueStatus.ACTIVE }) }),
      expect.objectContaining({ ok: true, queue: expect.objectContaining({ status: QueueStatus.ACTIVE }) }),
    ]);
    expect(results.flatMap((result) => result.ok ? [result.dispatched] : []).reduce((sum, count) => sum + count, 0)).toBe(2);

    await expect(resume(project.id, queue.id)).resolves.toMatchObject({ ok: true, dispatched: 0 });
    for (const job of jobs) {
      await expect(executionRepository.listByJob(job.id)).resolves.toHaveLength(1);
    }
  }, TEST_TIMEOUT);

  it("does not dispatch scheduled, retrying, cancelled, or queued jobs directly", async () => {
    const { project, queue } = await createScenario("resume-status-scope");
    const statuses = [JobStatus.SCHEDULED, JobStatus.RETRYING, JobStatus.CANCELLED, JobStatus.QUEUED] as const;
    const jobs = statuses.map((status) => ({
      ...createJob({
        projectId: project.id,
        queueId: queue.id,
        payload: {},
        scheduledAt: status === JobStatus.SCHEDULED ? new Date("2026-01-01T00:00:00.000Z") : undefined,
      }),
      status,
      nextAttemptAt: status === JobStatus.RETRYING ? "2026-01-01T00:00:00.000Z" : null,
    }));
    await Promise.all(jobs.map((job) => jobRepository.create(job)));

    await expect(resume(project.id, queue.id)).resolves.toMatchObject({ ok: true, dispatched: 0 });
    for (const job of jobs) {
      await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({ status: job.status });
      await expect(executionRepository.listByJob(job.id)).resolves.toEqual([]);
    }
  }, TEST_TIMEOUT);

  it("serializes resume and pause so the committed order remains coherent", async () => {
    const first = await createScenario("resume-then-pause", 1);
    await Promise.all([
      resume(first.project.id, first.queue.id),
      pauseQueue({
        projectLookup: createProjectLookup(projectRepository),
        queueRepository,
        projectId: first.project.id,
        queueId: first.queue.id,
      }),
    ]);
    const firstQueue = await queueRepository.findByIdAndProjectId(first.queue.id, first.project.id);
    const firstExecutions = await executionRepository.listByJob(first.jobs[0]!.id);
    expect(firstQueue?.status === QueueStatus.ACTIVE || firstQueue?.status === QueueStatus.PAUSED).toBe(true);
    expect(firstExecutions).toHaveLength(1);
    await expect(jobRepository.findById(first.project.id, first.jobs[0]!.id)).resolves.toMatchObject({
      status: JobStatus.QUEUED,
    });

    const second = await createScenario("pause-then-resume", 1);
    await pauseQueue({
      projectLookup: createProjectLookup(projectRepository),
      queueRepository,
      projectId: second.project.id,
      queueId: second.queue.id,
    });
    await resume(second.project.id, second.queue.id);
    await expect(queueRepository.findByIdAndProjectId(second.queue.id, second.project.id)).resolves.toMatchObject({
      status: QueueStatus.ACTIVE,
    });
    await expect(executionRepository.listByJob(second.jobs[0]!.id)).resolves.toHaveLength(1);
  }, TEST_TIMEOUT);

  it("dispatches an immediate submission that observed the queue before resume", async () => {
    const { project, queue } = await createScenario("resume-submit-race");
    let releaseLookup = (): void => undefined;
    let lookupObserved = (): void => undefined;
    const lookupObservedPromise = new Promise<void>((resolve) => {
      lookupObserved = resolve;
    });
    const releaseLookupPromise = new Promise<void>((resolve) => {
      releaseLookup = resolve;
    });
    const queueLookup = {
      getById: (projectId: string, queueId: string) => queueRepository.findByIdAndProjectId(queueId, projectId),
      getByName: async (projectId: string, queueName: string) => {
        const found = await queueRepository.findByNameAndProjectId(queueName, projectId);
        lookupObserved();
        await releaseLookupPromise;
        return found;
      },
    };
    const submitting = submitJob({
      projectLookup: createProjectLookup(projectRepository),
      queueLookup,
      jobRepository,
      executionCoordinator: createExecutionCoordinator({
        queueRepository,
        jobRepository,
        executionRepository,
        jobEventRepository,
        outboxRepository,
        outboxService,
      }),
      job: { projectId: project.id, queueName: queue.name, type: "demo.echo", payload: {} },
    });
    await lookupObservedPromise;
    await resume(project.id, queue.id);
    releaseLookup();

    const result = await submitting;
    expect(result).toMatchObject({ ok: true, job: { status: JobStatus.QUEUED } });
    if (!result.ok) {
      throw new Error(result.error);
    }
    await expect(executionRepository.listByJob(result.job.id)).resolves.toHaveLength(1);
  }, TEST_TIMEOUT);

  it("accepts an HTTP submission when resume dispatches its persisted job first", async () => {
    const { project, queue } = await createScenario("resume-wins-submit-dispatch");
    await queueRepository.setStatus(queue.id, project.id, QueueStatus.ACTIVE);
    const coordinator = createExecutionCoordinator({
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });
    let releaseDispatch = (): void => undefined;
    let dispatchRequested = (): void => undefined;
    const dispatchRequestedPromise = new Promise<void>((resolve) => {
      dispatchRequested = resolve;
    });
    const releaseDispatchPromise = new Promise<void>((resolve) => {
      releaseDispatch = resolve;
    });
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
      executionCoordinator: {
        dispatchJob: async (job) => {
          dispatchRequested();
          await releaseDispatchPromise;
          return coordinator.dispatchJob(job);
        },
      },
    });

    try {
      const submitting = app.inject({
        method: "POST",
        url: `/api/v1/projects/${project.id}/jobs`,
        payload: { type: "demo.echo", queue: queue.name, payload: {} },
      });
      await dispatchRequestedPromise;
      await pauseQueue({
        projectLookup: createProjectLookup(projectRepository),
        queueRepository,
        projectId: project.id,
        queueId: queue.id,
      });
      await resume(project.id, queue.id);
      releaseDispatch();
      const response = await submitting;
      const body = response.json<{ id: string; status: string }>();

      expect(response.statusCode).toBe(201);
      expect(body.status).toBe(JobStatus.QUEUED);
      await expect(executionRepository.listByJob(body.id)).resolves.toHaveLength(1);
      const outbox = await database.query<{ count: string }>(
        `SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE} WHERE aggregate_id IN (
          SELECT id FROM executions_executions WHERE job_id = $1
        )`,
        [body.id],
      );
      expect(outbox.rows).toEqual([{ count: "1" }]);
    } finally {
      releaseDispatch();
      await app.close();
    }
  }, TEST_TIMEOUT);

  it("serves resume through HTTP with idempotency and project isolation", async () => {
    const { project, queue, jobs } = await createScenario("resume-http", 1);
    const other = createProject({ slug: "resume-http-other" });
    await projectRepository.create(other);
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository,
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

    try {
      const response = await app.inject({
        method: "POST",
        url: `/api/v1/projects/${project.id}/queues/${queue.id}/resume`,
      });
      expect(response.statusCode).toBe(200);
      expect(response.json()).toMatchObject({ status: QueueStatus.ACTIVE, enabled: true });
      await expect(executionRepository.listByJob(jobs[0]!.id)).resolves.toHaveLength(1);

      const repeated = await app.inject({ method: "POST", url: `/api/v1/projects/${project.id}/queues/${queue.id}/resume` });
      expect(repeated.statusCode).toBe(200);
      await expect(executionRepository.listByJob(jobs[0]!.id)).resolves.toHaveLength(1);

      const isolated = await app.inject({ method: "POST", url: `/api/v1/projects/${other.id}/queues/${queue.id}/resume` });
      expect(isolated.statusCode).toBe(404);
      expect(isolated.json().error.code).toBe("QUEUE_NOT_FOUND");

      const missingProject = await app.inject({
        method: "POST",
        url: `/api/v1/projects/prj_550e8400-e29b-41d4-a716-446655440000/queues/${queue.id}/resume`,
      });
      expect(missingProject.statusCode).toBe(404);
      expect(missingProject.json().error.code).toBe("PROJECT_NOT_FOUND");

      const malformedQueue = await app.inject({
        method: "POST",
        url: `/api/v1/projects/${project.id}/queues/nope/resume`,
      });
      expect(malformedQueue.statusCode).toBe(404);
      expect(malformedQueue.json().error.code).toBe("QUEUE_NOT_FOUND");
    } finally {
      await app.close();
    }
  }, TEST_TIMEOUT);
});
