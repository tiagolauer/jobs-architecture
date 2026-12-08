import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { buildApp } from "../../src/app.js";
import { createExecutionCoordinator } from "../../src/executions/application/execution-coordinator.js";
import { executionsMigration, EXECUTIONS_TABLE } from "../../src/executions/infrastructure/executions-migration.js";
import { executionStartedAtMigration } from "../../src/executions/infrastructure/execution-started-at-migration.js";
import { executionCompletionMigration } from "../../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../src/executions/infrastructure/execution-reliability-migration.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob } from "../../src/jobs/domain/job.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { jobCancellationMigration } from "../../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { JOB_EVENTS_TABLE, jobEventsMigration } from "../../src/jobs/infrastructure/job-events-migration.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { createProject } from "../../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { pauseQueue } from "../../src/queues/application/pause-queue.js";
import type { QueueRepository } from "../../src/queues/application/queue-repository.js";
import { resumeQueue } from "../../src/queues/application/resume-queue.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { QueueStatus } from "../../src/queues/domain/queue-status.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { queuesMigration } from "../../src/queues/infrastructure/queues-migration.js";
import { SchedulerCoordinator } from "../../src/scheduling/application/scheduler-coordinator.js";
import { pendingJobsActiveIndexMigration } from "../../src/scheduling/infrastructure/pending-jobs-active-index-migration.js";
import { pendingJobsQueueClaimIndexMigration } from "../../src/scheduling/infrastructure/pending-jobs-queue-claim-index-migration.js";
import { scheduledJobsDueIndexMigration } from "../../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { EVENTS_OUTBOX_TABLE, eventsOutboxMigration } from "../../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

const createDeferred = () => {
  let resolve = (): void => undefined;
  const promise = new Promise<void>((promiseResolve) => {
    resolve = promiseResolve;
  });

  return { promise, resolve };
};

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

  const createScenario = async (slug: string, pendingCount = 0, enabled = false) => {
    const project = createProject({ slug });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 10,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled,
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

  const resume = (projectId: string, queueId: string, repository: QueueRepository = queueRepository) => resumeQueue({
    projectLookup: createProjectLookup(projectRepository),
    queueRepository: repository,
    projectId,
    queueId,
  });

  const createScheduler = () => new SchedulerCoordinator({
    jobRepository,
    queueLookup: {
      getById: (projectId, queueId, session, options) =>
        queueRepository.findByIdAndProjectId(queueId, projectId, session, options),
      getByName: (projectId, name, session, options) =>
        queueRepository.findByNameAndProjectId(name, projectId, session, options),
    },
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  });

  const expectSingleDispatch = async (jobId: string) => {
    const { rows } = await database.query<{ executions: string; outbox: string; events: string }>(
      `SELECT
        (SELECT count(*) FROM ${EXECUTIONS_TABLE} WHERE job_id = $1) AS executions,
        (SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE}
          WHERE event_type = 'execution.requested'
          AND aggregate_id IN (SELECT id FROM ${EXECUTIONS_TABLE} WHERE job_id = $1)) AS outbox,
        (SELECT count(*) FROM ${JOB_EVENTS_TABLE} WHERE job_id = $1 AND type = 'JOB_QUEUED') AS events`,
      [jobId],
    );
    expect(rows).toEqual([{ executions: "1", outbox: "1", events: "1" }]);
  };

  it("atomically activates the queue without dispatching pending jobs inline", async () => {
    const { project, queue, jobs } = await createScenario("resume-only-activates", 1);

    await expect(resume(project.id, queue.id)).resolves.toMatchObject({
      ok: true,
      queue: { status: QueueStatus.ACTIVE, enabled: true },
    });
    await expect(jobRepository.findById(project.id, jobs[0]!.id)).resolves.toMatchObject({ status: JobStatus.PENDING });
    await expect(executionRepository.listByJob(jobs[0]!.id)).resolves.toEqual([]);
  }, TEST_TIMEOUT);

  it("drains multiple pending jobs through bounded concurrent scheduler transactions", async () => {
    const { project, queue, jobs } = await createScenario("resume-scheduler-drain", 5);
    const schedulers = [createScheduler(), createScheduler()];

    await Promise.all([
      resume(project.id, queue.id),
      resume(project.id, queue.id),
      schedulers[0]!.runOnce(),
      schedulers[1]!.runOnce(),
    ]);
    for (let index = 0; index < jobs.length; index += 1) {
      await Promise.all(schedulers.map((scheduler) => scheduler.runOnce()));
    }

    for (const job of jobs) {
      await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({ status: JobStatus.QUEUED });
      await expectSingleDispatch(job.id);
    }
  }, TEST_TIMEOUT);

  it("returns a pending submission when dispatch sees pause, then schedules it after resume", async () => {
    const { project, queue } = await createScenario("paused-dispatch-resume");
    const dispatchLockedQueue = createDeferred();
    const releaseDispatch = createDeferred();
    const resumeAttempted = createDeferred();
    const dispatchQueueRepository: QueueRepository = {
      create: (value) => queueRepository.create(value),
      findByIdAndProjectId: async (queueId, projectId, session, options) => {
        const found = await queueRepository.findByIdAndProjectId(queueId, projectId, session, options);

        if (options?.forUpdate) {
          dispatchLockedQueue.resolve();
          await releaseDispatch.promise;
        }

        return found;
      },
      findByNameAndProjectId: (name, projectId, session, options) =>
        queueRepository.findByNameAndProjectId(name, projectId, session, options),
      setStatus: (queueId, projectId, status) => queueRepository.setStatus(queueId, projectId, status),
    };
    const resumeQueueRepository: QueueRepository = {
      ...dispatchQueueRepository,
      findByIdAndProjectId: (queueId, projectId, session, options) =>
        queueRepository.findByIdAndProjectId(queueId, projectId, session, options),
      setStatus: (queueId, projectId, status) => {
        resumeAttempted.resolve();
        return queueRepository.setStatus(queueId, projectId, status);
      },
    };
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
      executionCoordinator: createExecutionCoordinator({
        queueRepository: dispatchQueueRepository,
        jobRepository,
        executionRepository,
        jobEventRepository,
        outboxRepository,
        outboxService,
      }),
    });

    try {
      const submitting = app.inject({
        method: "POST",
        url: `/api/v1/projects/${project.id}/jobs`,
        payload: { type: "demo.echo", queue: queue.name, payload: {} },
      });
      await dispatchLockedQueue.promise;
      const resuming = resume(project.id, queue.id, resumeQueueRepository);
      await resumeAttempted.promise;
      releaseDispatch.resolve();
      const [response] = await Promise.all([submitting, resuming]);
      const body = response.json<{ id: string; status: string }>();

      expect(response.statusCode).toBe(201);
      expect(body.status).toBe(JobStatus.PENDING);
      await expect(createScheduler().runOnce()).resolves.toBe(1);
      await expectSingleDispatch(body.id);
    } finally {
      releaseDispatch.resolve();
      await app.close();
    }
  }, TEST_TIMEOUT);

  it("returns the queued Job when Scheduler wins before submit dispatch", async () => {
    const { project, queue } = await createScenario("scheduler-wins-submit", 0, true);
    const coordinator = createExecutionCoordinator({
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });
    const dispatchRequested = createDeferred();
    const releaseDispatch = createDeferred();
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
          dispatchRequested.resolve();
          await releaseDispatch.promise;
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
      await dispatchRequested.promise;
      await pauseQueue({
        projectLookup: createProjectLookup(projectRepository),
        queueRepository,
        projectId: project.id,
        queueId: queue.id,
      });
      await resume(project.id, queue.id);
      await expect(createScheduler().runOnce()).resolves.toBe(1);
      releaseDispatch.resolve();
      const response = await submitting;
      const body = response.json<{ id: string; status: string }>();

      expect(response.statusCode).toBe(201);
      expect(body.status).toBe(JobStatus.QUEUED);
      await expectSingleDispatch(body.id);
    } finally {
      releaseDispatch.resolve();
      await app.close();
    }
  }, TEST_TIMEOUT);

  it("keeps submit and Scheduler on queue-before-job lock order without deadlock", async () => {
    const { project, queue } = await createScenario("submit-scheduler-lock-order", 0, true);
    const dispatchTransitionReached = createDeferred();
    const releaseDispatchTransition = createDeferred();
    const schedulerReachedQueue = createDeferred();
    const releaseSchedulerQueue = createDeferred();
    const delayedJobRepository: JobRepository = {
      create: (job) => jobRepository.create(job),
      save: (job, session) => jobRepository.save(job, session),
      transitionStatus: async (projectId, jobId, expectedStatuses, status, session) => {
        dispatchTransitionReached.resolve();
        await releaseDispatchTransition.promise;
        return jobRepository.transitionStatus(projectId, jobId, expectedStatuses, status, session);
      },
      createIdempotently: (job, idempotency) => jobRepository.createIdempotently(job, idempotency),
      findById: (projectId, jobId) => jobRepository.findById(projectId, jobId),
      findByJobId: (jobId, session) => jobRepository.findByJobId(jobId, session),
      findPendingQueueCandidate: (session) =>
        jobRepository.findPendingQueueCandidate(session),
      claimPendingForActiveQueue: (queueId, session) =>
        jobRepository.claimPendingForActiveQueue(queueId, session),
      claimDueRetry: (now, session) => jobRepository.claimDueRetry(now, session),
      countSlotHoldingByQueue: (queueId, session) => jobRepository.countSlotHoldingByQueue(queueId, session),
      hasPendingAhead: (job, session) => jobRepository.hasPendingAhead(job, session),
    };
    const coordinator = createExecutionCoordinator({
      queueRepository,
      jobRepository: delayedJobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });
    const scheduler = new SchedulerCoordinator({
      jobRepository,
      queueLookup: {
        getById: async (projectId, queueId, session, options) => {
          schedulerReachedQueue.resolve();
          await releaseSchedulerQueue.promise;
          return queueRepository.findByIdAndProjectId(queueId, projectId, session, options);
        },
        getByName: (projectId, name, session, options) =>
          queueRepository.findByNameAndProjectId(name, projectId, session, options),
      },
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      executionCoordinator: coordinator,
    });

    try {
      const submitting = app.inject({
        method: "POST",
        url: `/api/v1/projects/${project.id}/jobs`,
        payload: { type: "demo.echo", queue: queue.name, payload: {} },
      });
      await dispatchTransitionReached.promise;
      const scheduling = scheduler.runOnce();
      await schedulerReachedQueue.promise;
      releaseSchedulerQueue.resolve();
      releaseDispatchTransition.resolve();
      const [response, processed] = await Promise.all([submitting, scheduling]);
      const body = response.json<{ id: string; status: string }>();

      expect(response.statusCode).toBe(201);
      expect(body.status).toBe(JobStatus.QUEUED);
      expect(processed).toBe(0);
      await expectSingleDispatch(body.id);
    } finally {
      releaseSchedulerQueue.resolve();
      releaseDispatchTransition.resolve();
      await app.close();
    }
  }, TEST_TIMEOUT);

  it("keeps pause and resume races coherent without duplicate dispatch", async () => {
    const { project, queue, jobs } = await createScenario("pause-resume-race", 1);
    await Promise.all([
      resume(project.id, queue.id),
      pauseQueue({
        projectLookup: createProjectLookup(projectRepository),
        queueRepository,
        projectId: project.id,
        queueId: queue.id,
      }),
    ]);

    const racedQueue = await queueRepository.findByIdAndProjectId(queue.id, project.id);
    await createScheduler().runOnce();
    const executionsAfterRace = await executionRepository.listByJob(jobs[0]!.id);
    expect(executionsAfterRace).toHaveLength(racedQueue?.status === QueueStatus.ACTIVE ? 1 : 0);

    await resume(project.id, queue.id);
    await createScheduler().runOnce();
    await expectSingleDispatch(jobs[0]!.id);
  }, TEST_TIMEOUT);
});
