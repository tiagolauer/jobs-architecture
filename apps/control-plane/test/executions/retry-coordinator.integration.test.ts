import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { ExecutionFailed, ExecutionStarted, ExecutionSucceeded } from "@jobs-architecture/protocol";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { handleExecutionFailed } from "../../src/executions/application/handle-execution-failed.js";
import { handleExecutionStarted } from "../../src/executions/application/handle-execution-started.js";
import { handleExecutionSucceeded } from "../../src/executions/application/handle-execution-succeeded.js";
import { RetryCoordinator } from "../../src/executions/application/retry-coordinator.js";
import { createExecution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import { executionAttemptsMigration } from "../../src/executions/infrastructure/execution-attempts-migration.js";
import { executionCompletionMigration } from "../../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../src/executions/infrastructure/execution-reliability-migration.js";
import { executionStartedAtMigration } from "../../src/executions/infrastructure/execution-started-at-migration.js";
import { executionsMigration } from "../../src/executions/infrastructure/executions-migration.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobCancellationMigration } from "../../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { jobEventsMigration } from "../../src/jobs/infrastructure/job-events-migration.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { createProject } from "../../src/projects/domain/project.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { createQueueLookup } from "../../src/queues/application/queue-lookup.js";
import { resumeQueue } from "../../src/queues/application/resume-queue.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { queuesMigration } from "../../src/queues/infrastructure/queues-migration.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { QueueStatus } from "../../src/queues/domain/queue-status.js";
import { scheduledJobsDueIndexMigration } from "../../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { EVENTS_OUTBOX_TABLE, eventsOutboxMigration } from "../../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const NOW = new Date("2026-08-20T12:00:00.000Z");
const describeDocker = isDockerAvailable() ? describe : describe.skip;

const createDeferred = () => {
  let resolve = (): void => undefined;
  const promise = new Promise<void>((promiseResolve) => {
    resolve = promiseResolve;
  });

  return { promise, resolve };
};

type OutboxRow = Readonly<{
  aggregate_id: string;
  payload: Readonly<{
    payload: Readonly<{ attempt: number; leaseId: string; fencingToken: number }>;
  }>;
}>;

describeDocker("RetryCoordinator", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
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
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createScenario = async (slug: string): Promise<Job> => {
    const project = createProject({ slug });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, type: "demo.echo", payload: { ok: true } }),
      status: JobStatus.RETRYING,
      nextAttemptAt: NOW.toISOString(),
    } as const;
    const firstExecution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.FAILED,
      finishedAt: NOW.toISOString(),
      error: { type: "Error", message: "temporary", retryable: true },
    } as const;

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(firstExecution);

    return job;
  };

  const createCoordinator = (): RetryCoordinator => new RetryCoordinator({
    jobRepository,
    queueLookup: createQueueLookup(queueRepository),
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
    pollIntervalMs: 10,
  });

  it("creates attempt two, queues the job and persists its outbox event", async () => {
    const job = await createScenario("retry-due");

    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(1);

    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({
      status: JobStatus.QUEUED,
      nextAttemptAt: null,
    });
    const executions = await executionRepository.listByJob(job.id);
    expect(executions).toHaveLength(2);
    expect(executions[1]).toMatchObject({
      attempt: 2,
      fencingToken: 2,
      status: ExecutionStatus.DISPATCHED,
    });
    const { rows } = await database!.query<OutboxRow>(
      `SELECT aggregate_id, payload FROM ${EVENTS_OUTBOX_TABLE} WHERE aggregate_id = $1`,
      [executions[1]!.id],
    );
    expect(rows).toEqual([{
      aggregate_id: executions[1]!.id,
      payload: expect.objectContaining({
        payload: expect.objectContaining({
          attempt: 2,
          leaseId: executions[1]!.leaseId,
          fencingToken: 2,
        }),
      }),
    }]);
  }, TEST_TIMEOUT);

  it("allows only one coordinator to create the next attempt", async () => {
    const job = await createScenario("retry-concurrent");

    const processed = await Promise.all([
      createCoordinator().runOnce(NOW),
      createCoordinator().runOnce(NOW),
    ]);

    expect(processed.reduce((total, count) => total + count, 0)).toBe(1);
    await expect(executionRepository.listByJob(job.id)).resolves.toHaveLength(2);
  }, TEST_TIMEOUT);

  it("skips paused queues without starving due retries in active queues", async () => {
    const pausedJob = await createScenario("retry-paused");
    const activeJob = await createScenario("retry-active-after-paused");
    await queueRepository.setStatus(pausedJob.queueId, pausedJob.projectId, QueueStatus.PAUSED);

    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(1);
    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(0);
    await expect(jobRepository.findById(pausedJob.projectId, pausedJob.id)).resolves.toMatchObject({
      status: JobStatus.RETRYING,
    });
    await expect(jobRepository.findById(activeJob.projectId, activeJob.id)).resolves.toMatchObject({
      status: JobStatus.QUEUED,
    });
    await expect(executionRepository.listByJob(pausedJob.id)).resolves.toHaveLength(1);
    await expect(executionRepository.listByJob(activeJob.id)).resolves.toHaveLength(2);
  }, TEST_TIMEOUT);

  it("considers due retries again after their queue resumes", async () => {
    const job = await createScenario("retry-resumed");
    await queueRepository.setStatus(job.queueId, job.projectId, QueueStatus.PAUSED);

    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(0);
    await expect(resumeQueue({
      projectLookup: createProjectLookup(projectRepository),
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
      projectId: job.projectId,
      queueId: job.queueId,
    })).resolves.toMatchObject({ ok: true, queue: { status: QueueStatus.ACTIVE } });
    await expect(createCoordinator().runOnce(NOW)).resolves.toBe(1);
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({ status: JobStatus.QUEUED });
    await expect(executionRepository.listByJob(job.id)).resolves.toHaveLength(2);
  }, TEST_TIMEOUT);

  it("keeps a retrying job untouched when pause commits after claim", async () => {
    const job = await createScenario("retry-pause-race");
    const claimed = createDeferred();
    const releaseClaim = createDeferred();
    const coordinator = new RetryCoordinator({
      jobRepository: {
        save: (persistedJob, transaction) => jobRepository.save(persistedJob, transaction),
        countSlotHoldingByQueue: (queueId, transaction) =>
          jobRepository.countSlotHoldingByQueue(queueId, transaction),
        claimDueRetry: async (now, transaction) => {
          const dueJob = await jobRepository.claimDueRetry(now, transaction);

          if (dueJob?.id === job.id) {
            claimed.resolve();
            await releaseClaim.promise;
          }

          return dueJob;
        },
      },
      queueLookup: createQueueLookup(queueRepository),
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });

    const retrying = coordinator.runOnce(NOW);
    await claimed.promise;
    await queueRepository.setStatus(job.queueId, job.projectId, QueueStatus.PAUSED);
    releaseClaim.resolve();

    await expect(retrying).resolves.toBe(0);
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({ status: JobStatus.RETRYING });
    await expect(executionRepository.listByJob(job.id)).resolves.toHaveLength(1);
    const outbox = await database!.query<{ count: string }>(
      `SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE} WHERE project_id = $1`,
      [job.projectId],
    );
    expect(outbox.rows).toEqual([{ count: "0" }]);
  }, TEST_TIMEOUT);

  it("prepares a third attempt after two failures and allows it to succeed", async () => {
    const job = await createScenario("retry-third-success");
    const coordinator = createCoordinator();
    const queueLookup = createQueueLookup(queueRepository);
    await coordinator.runOnce(NOW);
    const secondExecution = (await executionRepository.listByJob(job.id))[1]!;
    const startedAt = new Date(NOW.getTime() + 1_000).toISOString();
    const started: ExecutionStarted = {
      messageId: "msg_started_2",
      messageType: "execution.started",
      version: 1,
      occurredAt: startedAt,
      correlationId: job.id,
      payload: { executionId: secondExecution.id, jobId: job.id, projectId: job.projectId, workerId: "wrk_2", startedAt },
    };
    await outboxService.transaction((transaction) => handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: started,
      database: transaction,
    }));
    const failedAt = new Date(NOW.getTime() + 2_000).toISOString();
    const failed: ExecutionFailed = {
      messageId: "msg_failed_2",
      messageType: "execution.failed",
      version: 1,
      occurredAt: failedAt,
      correlationId: job.id,
      payload: {
        executionId: secondExecution.id,
        completedAt: failedAt,
        error: { type: "Error", message: "temporary", retryable: true },
      },
    };
    await outboxService.transaction((transaction) => handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: failed,
      database: transaction,
      now: () => new Date(failedAt),
    }));

    await expect(coordinator.runOnce(new Date(failedAt))).resolves.toBe(1);
    const thirdExecution = (await executionRepository.listByJob(job.id))[2]!;
    expect(thirdExecution).toMatchObject({ attempt: 3, fencingToken: 3, status: ExecutionStatus.DISPATCHED });

    const thirdStartedAt = new Date(NOW.getTime() + 3_000).toISOString();
    await outboxService.transaction((transaction) => handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: {
        ...started,
        messageId: "msg_started_3",
        occurredAt: thirdStartedAt,
        payload: {
          executionId: thirdExecution.id,
          jobId: job.id,
          projectId: job.projectId,
          workerId: "wrk_3",
          startedAt: thirdStartedAt,
        },
      },
      database: transaction,
    }));
    const succeededAt = new Date(NOW.getTime() + 4_000).toISOString();
    const succeeded: ExecutionSucceeded = {
      messageId: "msg_succeeded_3",
      messageType: "execution.succeeded",
      version: 1,
      occurredAt: succeededAt,
      correlationId: job.id,
      payload: { executionId: thirdExecution.id, completedAt: succeededAt, result: { ok: true } },
    };
    await outboxService.transaction((transaction) => handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: succeeded,
      database: transaction,
    }));

    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({ status: JobStatus.SUCCEEDED });
    await expect(executionRepository.findById(thirdExecution.id)).resolves.toMatchObject({
      status: ExecutionStatus.SUCCEEDED,
      result: { ok: true },
    });
    expect((await executionRepository.listByJob(job.id)).map(({ fencingToken }) => fencingToken)).toEqual([1, 2, 3]);
  }, TEST_TIMEOUT);
});
