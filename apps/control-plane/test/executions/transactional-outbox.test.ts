import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { cancelJob } from "../../src/jobs/application/cancel-job.js";
import { dispatchJob } from "../../src/executions/application/dispatch-job.js";
import type { ExecutionRepository } from "../../src/executions/application/execution-repository.js";
import { executionsMigration } from "../../src/executions/infrastructure/executions-migration.js";
import { executionStartedAtMigration } from "../../src/executions/infrastructure/execution-started-at-migration.js";
import { executionCompletionMigration } from "../../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../src/executions/infrastructure/execution-reliability-migration.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { jobEventsMigration } from "../../src/jobs/infrastructure/job-events-migration.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { createProject } from "../../src/projects/domain/project.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { queuesMigration } from "../../src/queues/infrastructure/queues-migration.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { scheduledJobsDueIndexMigration } from "../../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import type { OutboxRepository } from "../../src/shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../src/shared/outbox/application/outbox-service.js";
import type { OutboxEvent } from "../../src/shared/outbox/domain/outbox-event.js";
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

class FailingOutboxRepository implements OutboxRepository {
  async create(_event: OutboxEvent): Promise<void> {
    throw new Error("Outbox insert failed");
  }
}

describeDocker("transactional dispatch", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository | undefined;
  let queueRepository: PostgresQueueRepository | undefined;
  let jobRepository: PostgresJobRepository | undefined;
  let executionRepository: ExecutionRepository | undefined;
  let jobEventRepository: PostgresJobEventRepository | undefined;
  let outboxRepository: PostgresOutboxRepository | undefined;
  let outboxService: PostgresOutboxService | undefined;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [
      projectsMigration,
      queuesMigration,
      jobsMigration,
      scheduledJobsDueIndexMigration,
      jobRetryLifecycleMigration,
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

  it("rolls back the job update and execution insert when outbox persistence fails", async () => {
    if (!projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository || !outboxService) {
      throw new Error("Transactional dispatch dependencies were not initialized");
    }

    const project = createProject({ slug: "transactional-outbox" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job: Job = createJob({ projectId: project.id, queueId: queue.id, payload: { recipient: "ada@example.com" } });

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);

    await expect(
      dispatchJob({
        job,
        queueName: queue.name,
        jobRepository,
        executionRepository,
        jobEventRepository,
        outboxRepository: new FailingOutboxRepository(),
        outboxService,
      }),
    ).rejects.toThrow("Outbox insert failed");

    await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({ status: JobStatus.PENDING });
    await expect(executionRepository.listByJob(job.id)).resolves.toEqual([]);
    await expect(jobEventRepository.listByJob(project.id, job.id)).resolves.toEqual([]);
  }, TEST_TIMEOUT);

  it("keeps cancellation and immediate dispatch consistent when they race", async () => {
    if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository || !outboxRepository || !outboxService) {
      throw new Error("Transactional dispatch dependencies were not initialized");
    }

    const project = createProject({ slug: "cancel-dispatch-race" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = createJob({ projectId: project.id, queueId: queue.id, payload: { recipient: "ada@example.com" } });
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);

    const dispatchTransactionStarted = createDeferred();
    const releaseDispatch = createDeferred();
    const delayedOutboxService: OutboxService = {
      transaction: (operation) => outboxService.transaction(async (transaction) => {
        dispatchTransactionStarted.resolve();
        await releaseDispatch.promise;
        return operation(transaction);
      }),
    };
    const dispatching = dispatchJob({
      job,
      queueName: queue.name,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService: delayedOutboxService,
    });
    await dispatchTransactionStarted.promise;
    const cancelResult = await cancelJob({
      projectLookup: createProjectLookup(projectRepository),
      jobRepository,
      projectId: project.id,
      jobId: job.id,
    });
    releaseDispatch.resolve();
    const dispatchResult = await dispatching;
    const persistedJob = await jobRepository.findById(project.id, job.id);
    const executions = await executionRepository.listByJob(job.id);
    const outbox = await database.query<{ count: string }>(
      `SELECT count(*) FROM ${EVENTS_OUTBOX_TABLE} WHERE project_id = $1`,
      [project.id],
    );

    if (cancelResult.ok) {
      expect(persistedJob?.status).toBe(JobStatus.CANCELLED);
      expect(executions).toEqual([]);
      expect(outbox.rows[0]!.count).toBe("0");
      expect(dispatchResult).toEqual({ ok: false, error: "JOB_NOT_DISPATCHABLE" });
    } else {
      expect(cancelResult).toEqual({ ok: false, error: "JOB_NOT_CANCELLABLE" });
      expect(persistedJob?.status).toBe(JobStatus.QUEUED);
      expect(executions).toHaveLength(1);
      expect(outbox.rows[0]!.count).toBe("1");
      expect(dispatchResult).toMatchObject({ ok: true });
    }
  }, TEST_TIMEOUT);
});
