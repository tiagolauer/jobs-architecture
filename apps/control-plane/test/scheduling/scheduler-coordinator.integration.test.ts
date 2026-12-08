import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { executionAttemptsMigration } from "../../src/executions/infrastructure/execution-attempts-migration.js";
import { executionCompletionMigration } from "../../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../src/executions/infrastructure/execution-reliability-migration.js";
import { executionStartedAtMigration } from "../../src/executions/infrastructure/execution-started-at-migration.js";
import { EXECUTIONS_TABLE, executionsMigration } from "../../src/executions/infrastructure/executions-migration.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { cancelJob } from "../../src/jobs/application/cancel-job.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobEventType } from "../../src/jobs/domain/job-event.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { JOB_EVENTS_TABLE, jobEventsMigration } from "../../src/jobs/infrastructure/job-events-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobCancellationMigration } from "../../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { createProject } from "../../src/projects/domain/project.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../../src/queues/application/queue-lookup.js";
import { resumeQueue } from "../../src/queues/application/resume-queue.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { queuesMigration } from "../../src/queues/infrastructure/queues-migration.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { QueueStatus } from "../../src/queues/domain/queue-status.js";
import { SchedulerCoordinator } from "../../src/scheduling/application/scheduler-coordinator.js";
import {
  SCHEDULED_JOBS_DUE_INDEX,
  scheduledJobsDueIndexMigration,
} from "../../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import {
  PENDING_JOBS_ACTIVE_INDEX,
  pendingJobsActiveIndexMigration,
} from "../../src/scheduling/infrastructure/pending-jobs-active-index-migration.js";
import { pendingJobsQueueClaimIndexMigration } from "../../src/scheduling/infrastructure/pending-jobs-queue-claim-index-migration.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { EVENTS_OUTBOX_TABLE, eventsOutboxMigration } from "../../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const NOW = new Date("2030-01-01T12:00:00.000Z");
const LATER = new Date("2030-01-01T14:00:00.000Z");
const CANCELLATION_NOW = new Date("2029-01-01T12:00:00.000Z");
const RACE_NOW = new Date("2028-01-01T12:00:00.000Z");
const describeDocker = isDockerAvailable() ? describe : describe.skip;

const createDeferred = () => {
  let resolve = (): void => undefined;
  const promise = new Promise<void>((promiseResolve) => {
    resolve = promiseResolve;
  });

  return { promise, resolve };
};

describeDocker("SchedulerCoordinator", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let jobRepository: PostgresJobRepository;
  let executionRepository: PostgresExecutionRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let outboxRepository: PostgresOutboxRepository;
  let outboxService: PostgresOutboxService;
  let queueLookup: ReturnType<typeof createQueueLookup>;
  let queueRepository: PostgresQueueRepository;
  let projectRepository: PostgresProjectRepository;
  let projectLookup: ReturnType<typeof createProjectLookup>;
  let projectId: string;
  let queueId: string;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [
      projectsMigration,
      queuesMigration,
      jobsMigration,
      scheduledJobsDueIndexMigration,
      pendingJobsActiveIndexMigration,
      pendingJobsQueueClaimIndexMigration,
      jobRetryLifecycleMigration,
      jobCancellationMigration,
      jobCancellationValidationMigration,
      executionsMigration,
      executionStartedAtMigration,
      executionCompletionMigration,
      executionFailureMigration,
      executionReliabilityMigration,
      executionAttemptsMigration,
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
    queueLookup = createQueueLookup(queueRepository);
    projectLookup = createProjectLookup(projectRepository);

    const project = createProject({ slug: "scheduled-jobs" });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 10,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await projectRepository.create(project);
    await queueRepository.create(queue);
    projectId = project.id;
    queueId = queue.id;

    const createScheduledJob = (scheduledAt: Date): Job => ({
      ...createJob({ projectId: project.id, queueId: queue.id, type: "demo.echo", payload: { ok: true }, scheduledAt }),
      status: JobStatus.SCHEDULED,
    });
    await jobRepository.create(createScheduledJob(new Date(NOW.getTime() - 60_000)));
    await jobRepository.create(createScheduledJob(new Date(NOW.getTime() + 60 * 60_000)));
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createCoordinator = (): SchedulerCoordinator => new SchedulerCoordinator({
    jobRepository,
    queueLookup,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  });

  it("indexes globally due scheduled jobs", async () => {
    if (!database) {
      throw new Error("Scheduler database was not initialized");
    }

    const { rows } = await database.query<{ indexdef: string; indexname: string }>(
      "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1",
      [SCHEDULED_JOBS_DUE_INDEX],
    );

    expect(rows).toEqual([{
      indexname: SCHEDULED_JOBS_DUE_INDEX,
      indexdef: expect.stringContaining("(scheduled_at, id) WHERE (status = 'scheduled'::text)"),
    }]);

    const client = await database.connect();

    try {
      await client.query("SET enable_seqscan = off");
      const plan = await client.query<{ "QUERY PLAN": string }>(
        `EXPLAIN (COSTS OFF)
        SELECT id, project_id, queue_id, type, payload, options, status, scheduled_at, next_attempt_at, created_at
        FROM jobs_jobs
        WHERE status = 'scheduled' AND scheduled_at <= $1
        ORDER BY scheduled_at, id
        FOR UPDATE SKIP LOCKED
        LIMIT 1`,
        [NOW],
      );

      expect(plan.rows.map((row) => row["QUERY PLAN"]).join("\n"))
        .toContain(`Index Scan using ${SCHEDULED_JOBS_DUE_INDEX}`);
    } finally {
      await client.query("RESET enable_seqscan");
      client.release();
    }
  });

  it("indexes pending jobs in deterministic claim order", async () => {
    if (!database) {
      throw new Error("Scheduler database was not initialized");
    }

    const { rows } = await database.query<{ indexdef: string; indexname: string }>(
      "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1",
      [PENDING_JOBS_ACTIVE_INDEX],
    );

    expect(rows).toEqual([{
      indexname: PENDING_JOBS_ACTIVE_INDEX,
      indexdef: expect.stringContaining("(queue_id, created_at, id) WHERE (status = 'pending'::text)"),
    }]);
  });

  it("skips a locked pending job and dispatches the next job from the same queue", async () => {
    if (!database) {
      throw new Error("Scheduler database was not initialized");
    }

    const project = createProject({ slug: "pending-skip-locked" });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 10,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const firstJob = {
      ...createJob({ projectId: project.id, queueId: queue.id, type: "demo.echo", payload: { order: 1 } }),
      createdAt: "2000-01-01T00:00:00.000Z",
    };
    const secondJob = {
      ...createJob({ projectId: project.id, queueId: queue.id, type: "demo.echo", payload: { order: 2 } }),
      createdAt: "2000-01-01T00:00:01.000Z",
    };
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(firstJob);
    await jobRepository.create(secondJob);
    const lockingClient = await database.connect();

    try {
      await lockingClient.query("BEGIN");
      await lockingClient.query("SELECT id FROM jobs_jobs WHERE id = $1 FOR UPDATE", [firstJob.id]);

      await expect(createCoordinator().runOnce(NOW)).resolves.toBe(1);

      await expect(jobRepository.findById(project.id, firstJob.id)).resolves.toMatchObject({
        status: JobStatus.PENDING,
      });
      await expect(jobRepository.findById(project.id, secondJob.id)).resolves.toMatchObject({
        status: JobStatus.QUEUED,
      });
      await expect(executionRepository.listByJob(firstJob.id)).resolves.toEqual([]);
      await expect(executionRepository.listByJob(secondJob.id)).resolves.toHaveLength(1);
      await expect(jobEventRepository.listByJob(project.id, firstJob.id)).resolves.toEqual([]);
      await expect(jobEventRepository.listByJob(project.id, secondJob.id)).resolves.toMatchObject([
        { type: JobEventType.JOB_QUEUED },
      ]);
      const cardinality = await database.query<{ executions: string; outbox: string; events: string }>(
        `SELECT
          (SELECT count(*) FROM ${EXECUTIONS_TABLE} WHERE job_id = $1) AS executions,
          (SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE}
            WHERE event_type = 'execution.requested'
            AND aggregate_id IN (SELECT id FROM ${EXECUTIONS_TABLE} WHERE job_id = $1)) AS outbox,
          (SELECT count(*) FROM ${JOB_EVENTS_TABLE} WHERE job_id = $1 AND type = 'JOB_QUEUED') AS events`,
        [secondJob.id],
      );
      expect(cardinality.rows).toEqual([{ executions: "1", outbox: "1", events: "1" }]);
    } finally {
      await lockingClient.query("ROLLBACK");
      lockingClient.release();
      await database.query(`DELETE FROM ${EVENTS_OUTBOX_TABLE} WHERE project_id = $1`, [project.id]);
      await database.query(`DELETE FROM ${JOB_EVENTS_TABLE} WHERE project_id = $1`, [project.id]);
      await database.query(
        `DELETE FROM ${EXECUTIONS_TABLE} WHERE job_id IN (SELECT id FROM jobs_jobs WHERE project_id = $1)`,
        [project.id],
      );
      await database.query("DELETE FROM jobs_jobs WHERE project_id = $1", [project.id]);
      await database.query("DELETE FROM queues_queues WHERE project_id = $1", [project.id]);
      await database.query("DELETE FROM projects_projects WHERE id = $1", [project.id]);
    }
  }, TEST_TIMEOUT);

  it("dispatches each persisted due job exactly once across concurrent and restarted coordinators", async () => {
    if (!database) {
      throw new Error("Scheduler database was not initialized");
    }

    const processed = await Promise.all([
      createCoordinator().runOnce(NOW),
      createCoordinator().runOnce(NOW),
    ]);

    expect(processed.reduce((total, count) => total + count, 0)).toBe(1);

    const firstRun = await database.query<{ id: string; project_id: string; status: string }>(
      "SELECT id, project_id, status FROM jobs_jobs ORDER BY scheduled_at",
    );
    expect(firstRun.rows.map(({ status }) => status)).toEqual([JobStatus.QUEUED, JobStatus.SCHEDULED]);
    await expect(executionRepository.listByJob(firstRun.rows[0]!.id)).resolves.toHaveLength(1);
    await expect(jobEventRepository.listByJob(firstRun.rows[0]!.project_id, firstRun.rows[0]!.id)).resolves.toMatchObject([
      { type: JobEventType.JOB_QUEUED },
    ]);
    const firstOutbox = await database.query<{ count: string }>(
      `SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE}`,
    );
    expect(firstOutbox.rows[0]!.count).toBe("1");

    await expect(createCoordinator().runOnce(LATER)).resolves.toBe(1);

    const secondRun = await database.query<{ id: string; status: string }>(
      "SELECT id, status FROM jobs_jobs ORDER BY scheduled_at",
    );
    expect(secondRun.rows.map(({ status }) => status)).toEqual([JobStatus.QUEUED, JobStatus.QUEUED]);
    await expect(executionRepository.listByJob(secondRun.rows[1]!.id)).resolves.toHaveLength(1);
    const secondOutbox = await database.query<{ count: string }>(
      `SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE}`,
    );
    expect(secondOutbox.rows[0]!.count).toBe("2");
  }, TEST_TIMEOUT);

  it("ignores a scheduled job cancelled before it becomes due", async () => {
    const job = {
      ...createJob({
        projectId,
        queueId,
        type: "demo.echo",
        payload: { cancelled: true },
        scheduledAt: new Date(CANCELLATION_NOW.getTime() - 60_000),
      }),
      status: JobStatus.SCHEDULED,
    } as const;
    await jobRepository.create(job);

    await expect(cancelJob({ projectLookup, jobRepository, projectId, jobId: job.id })).resolves.toMatchObject({
      ok: true,
      job: { status: JobStatus.CANCELLED },
    });
    await expect(createCoordinator().runOnce(CANCELLATION_NOW)).resolves.toBe(0);
    await expect(jobRepository.findById(projectId, job.id)).resolves.toMatchObject({ status: JobStatus.CANCELLED });
    await expect(executionRepository.listByJob(job.id)).resolves.toEqual([]);
  }, TEST_TIMEOUT);

  it("skips paused queues without starving due work in active queues", async () => {
    const project = createProject({ slug: "scheduled-paused-queue" });
    const pausedQueue = createQueue({
      projectId: project.id,
      name: "paused",
      concurrency: 10,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const activeQueue = createQueue({ ...pausedQueue, name: "active" });
    await projectRepository.create(project);
    await queueRepository.create(pausedQueue);
    await queueRepository.create(activeQueue);
    await queueRepository.setStatus(pausedQueue.id, project.id, QueueStatus.PAUSED);
    const pausedJob = {
      ...createJob({
        projectId: project.id,
        queueId: pausedQueue.id,
        type: "demo.echo",
        payload: {},
        scheduledAt: new Date(NOW.getTime() - 120_000),
      }),
      status: JobStatus.SCHEDULED,
    } as const;
    const activeJob = {
      ...createJob({
        projectId: project.id,
        queueId: activeQueue.id,
        type: "demo.echo",
        payload: {},
        scheduledAt: new Date(NOW.getTime() - 60_000),
      }),
      status: JobStatus.SCHEDULED,
    } as const;
    await jobRepository.create(pausedJob);
    await jobRepository.create(activeJob);

    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(1);
    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(0);
    await expect(jobRepository.findById(project.id, pausedJob.id)).resolves.toMatchObject({ status: JobStatus.SCHEDULED });
    await expect(jobRepository.findById(project.id, activeJob.id)).resolves.toMatchObject({ status: JobStatus.QUEUED });
    await expect(executionRepository.listByJob(pausedJob.id)).resolves.toEqual([]);
    await expect(executionRepository.listByJob(activeJob.id)).resolves.toHaveLength(1);
  }, TEST_TIMEOUT);

  it("considers due scheduled jobs again after their queue resumes", async () => {
    const project = createProject({ slug: "scheduled-resumed-queue" });
    const queue = createQueue({
      projectId: project.id,
      name: "resumed",
      concurrency: 10,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: false,
    });
    const job = {
      ...createJob({
        projectId: project.id,
        queueId: queue.id,
        type: "demo.echo",
        payload: {},
        scheduledAt: new Date(NOW.getTime() - 60_000),
      }),
      status: JobStatus.SCHEDULED,
    } as const;
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);

    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(0);
    await expect(resumeQueue({
      projectLookup,
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
      projectId: project.id,
      queueId: queue.id,
    })).resolves.toMatchObject({ ok: true, queue: { status: QueueStatus.ACTIVE } });
    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(1);
    await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({ status: JobStatus.QUEUED });
    await expect(executionRepository.listByJob(job.id)).resolves.toHaveLength(1);
  }, TEST_TIMEOUT);

  it("alternates pending and due scheduled work under continuous pending load", async () => {
    const project = createProject({ slug: "scheduler-fairness" });
    const queue = createQueue({
      projectId: project.id,
      name: "fair",
      concurrency: 10,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const pendingJobs = [0, 1].map((index) => createJob({
      projectId: project.id,
      queueId: queue.id,
      type: "demo.echo",
      payload: { index },
    }));
    const scheduledJob = {
      ...createJob({
        projectId: project.id,
        queueId: queue.id,
        type: "demo.echo",
        payload: { scheduled: true },
        scheduledAt: new Date(NOW.getTime() - 60_000),
      }),
      status: JobStatus.SCHEDULED,
    } as const;
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await Promise.all([...pendingJobs, scheduledJob].map((job) => jobRepository.create(job)));
    const coordinator = createCoordinator();

    await expect(coordinator.runOnce(NOW)).resolves.toBe(1);
    await expect(jobRepository.findById(project.id, scheduledJob.id)).resolves.toMatchObject({
      status: JobStatus.SCHEDULED,
    });
    await expect(coordinator.runOnce(NOW)).resolves.toBe(1);
    await expect(jobRepository.findById(project.id, scheduledJob.id)).resolves.toMatchObject({
      status: JobStatus.QUEUED,
    });
    const remainingPending = await Promise.all(pendingJobs.map((job) => jobRepository.findById(project.id, job.id)));
    expect(remainingPending.filter((job) => job?.status === JobStatus.PENDING)).toHaveLength(1);
    await expect(coordinator.runOnce(NOW)).resolves.toBe(1);
  }, TEST_TIMEOUT);

  it("keeps a scheduled job untouched when pause commits after claim", async () => {
    if (!database) {
      throw new Error("Scheduler database was not initialized");
    }

    const project = createProject({ slug: "scheduled-pause-race" });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 10,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = {
      ...createJob({
        projectId: project.id,
        queueId: queue.id,
        type: "demo.echo",
        payload: {},
        scheduledAt: new Date(NOW.getTime() - 60_000),
      }),
      status: JobStatus.SCHEDULED,
    } as const;
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    const claimed = createDeferred();
    const releaseClaim = createDeferred();
    const coordinator = new SchedulerCoordinator({
      jobRepository: {
        findPendingQueueCandidate: (transaction) =>
          jobRepository.findPendingQueueCandidate(transaction),
        claimPendingForActiveQueue: (queueId, transaction) =>
          jobRepository.claimPendingForActiveQueue(queueId, transaction),
        countSlotHoldingByQueue: (queueId, transaction) =>
          jobRepository.countSlotHoldingByQueue(queueId, transaction),
        transitionStatus: (ownerProjectId, jobId, expectedStatuses, status, transaction) =>
          jobRepository.transitionStatus(ownerProjectId, jobId, expectedStatuses, status, transaction),
        claimDueScheduled: async (now, transaction) => {
          const dueJob = await jobRepository.claimDueScheduled(now, transaction);

          if (dueJob?.id === job.id) {
            claimed.resolve();
            await releaseClaim.promise;
          }

          return dueJob;
        },
      },
      queueLookup,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });

    const scheduling = coordinator.runOnce(NOW);
    await claimed.promise;
    await queueRepository.setStatus(queue.id, project.id, QueueStatus.PAUSED);
    releaseClaim.resolve();

    await expect(scheduling).resolves.toBe(0);
    await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({ status: JobStatus.SCHEDULED });
    await expect(executionRepository.listByJob(job.id)).resolves.toEqual([]);
    const outbox = await database.query<{ count: string }>(
      `SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE} WHERE project_id = $1`,
      [project.id],
    );
    expect(outbox.rows).toEqual([{ count: "0" }]);
  }, TEST_TIMEOUT);

  it("keeps cancellation and scheduler dispatch consistent when they race", async () => {
    const job = {
      ...createJob({
        projectId,
        queueId,
        type: "demo.echo",
        payload: { race: true },
        scheduledAt: new Date(RACE_NOW.getTime() - 60_000),
      }),
      status: JobStatus.SCHEDULED,
    } as const;
    await jobRepository.create(job);

    const schedulerClaimed = createDeferred();
    const releaseScheduler = createDeferred();
    const cancellationAttempted = createDeferred();
    const coordinator = new SchedulerCoordinator({
      jobRepository: {
        findPendingQueueCandidate: (database) =>
          jobRepository.findPendingQueueCandidate(database),
        claimPendingForActiveQueue: (queueId, database) =>
          jobRepository.claimPendingForActiveQueue(queueId, database),
        countSlotHoldingByQueue: (queueId, database) =>
          jobRepository.countSlotHoldingByQueue(queueId, database),
        transitionStatus: (ownerProjectId, jobId, expectedStatuses, status, database) =>
          jobRepository.transitionStatus(ownerProjectId, jobId, expectedStatuses, status, database),
        claimDueScheduled: async (now, database) => {
          const claimedJob = await jobRepository.claimDueScheduled(now, database);

          if (claimedJob?.id === job.id) {
            schedulerClaimed.resolve();
            await releaseScheduler.promise;
          }

          return claimedJob;
        },
      },
      queueLookup,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });
    const cancellationRepository: Pick<JobRepository, "findById" | "transitionStatus"> = {
      findById: (ownerProjectId, jobId) => jobRepository.findById(ownerProjectId, jobId),
      transitionStatus: async (ownerProjectId, jobId, expectedStatuses, status, database) => {
        cancellationAttempted.resolve();
        return jobRepository.transitionStatus(ownerProjectId, jobId, expectedStatuses, status, database);
      },
    };

    const scheduling = coordinator.runOnce(RACE_NOW);
    await schedulerClaimed.promise;
    const cancellation = cancelJob({ projectLookup, jobRepository: cancellationRepository, projectId, jobId: job.id });
    await cancellationAttempted.promise;
    releaseScheduler.resolve();

    const [cancelResult, processed] = await Promise.all([cancellation, scheduling]);
    const persistedJob = await jobRepository.findById(projectId, job.id);
    const executions = await executionRepository.listByJob(job.id);

    if (cancelResult.ok) {
      expect(processed).toBe(0);
      expect(persistedJob?.status).toBe(JobStatus.CANCELLED);
      expect(executions).toEqual([]);
    } else {
      expect(cancelResult).toEqual({ ok: false, error: "JOB_NOT_CANCELLABLE" });
      expect(processed).toBe(1);
      expect(persistedJob?.status).toBe(JobStatus.QUEUED);
      expect(executions).toHaveLength(1);
    }
  }, TEST_TIMEOUT);
});
