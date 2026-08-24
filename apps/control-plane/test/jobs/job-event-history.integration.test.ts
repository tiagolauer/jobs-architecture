import type { ExecutionFailed, ExecutionStarted, ExecutionSucceeded } from "@jobs-architecture/protocol";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { dispatchJob } from "../../src/executions/application/dispatch-job.js";
import { handleExecutionFailed } from "../../src/executions/application/handle-execution-failed.js";
import { handleExecutionStarted } from "../../src/executions/application/handle-execution-started.js";
import { handleExecutionSucceeded } from "../../src/executions/application/handle-execution-succeeded.js";
import { LeaseReaper } from "../../src/executions/application/lease-reaper.js";
import { RetryCoordinator } from "../../src/executions/application/retry-coordinator.js";
import { executionAttemptsMigration } from "../../src/executions/infrastructure/execution-attempts-migration.js";
import { executionCompletionMigration } from "../../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../src/executions/infrastructure/execution-reliability-migration.js";
import { executionStartedAtMigration } from "../../src/executions/infrastructure/execution-started-at-migration.js";
import { executionsMigration } from "../../src/executions/infrastructure/executions-migration.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import type { Job } from "../../src/jobs/domain/job.js";
import { createJob } from "../../src/jobs/domain/job.js";
import { JobEventType } from "../../src/jobs/domain/job-event.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { jobEventsMigration } from "../../src/jobs/infrastructure/job-events-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobCancellationMigration } from "../../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { createProject } from "../../src/projects/domain/project.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../../src/queues/application/queue-lookup.js";
import { createQueue, type Queue } from "../../src/queues/domain/queue.js";
import { queuesMigration } from "../../src/queues/infrastructure/queues-migration.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { scheduledJobsDueIndexMigration } from "../../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import type { OutboxRepository } from "../../src/shared/outbox/application/outbox-repository.js";
import type { OutboxEvent } from "../../src/shared/outbox/domain/outbox-event.js";
import { eventsOutboxMigration } from "../../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;
const waitForClock = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 5));

class FailingOutboxRepository implements OutboxRepository {
  async create(_event: OutboxEvent): Promise<void> {
    throw new Error("Outbox insert failed");
  }
}

describeDocker("job reliability event history", () => {
  let database: Database;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>>;
  let projectRepository: PostgresProjectRepository;
  let queueRepository: PostgresQueueRepository;
  let jobRepository: PostgresJobRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let executionRepository: PostgresExecutionRepository;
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
    jobEventRepository = new PostgresJobEventRepository(database);
    executionRepository = new PostgresExecutionRepository(database);
    outboxRepository = new PostgresOutboxRepository(database);
    outboxService = new PostgresOutboxService(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createScenario = async (slug: string, maxAttempts = 3): Promise<Readonly<{ job: Job; queue: Queue }>> => {
    const project = createProject({ slug });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 1,
      maxAttempts,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = createJob({ projectId: project.id, queueId: queue.id, type: "demo.echo", payload: { ok: true } });
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    return { job, queue };
  };

  const dispatch = async (job: Job, queue: Queue, repository: OutboxRepository = outboxRepository): Promise<string> => {
    const result = await dispatchJob({
      job,
      queueName: queue.name,
      timeoutMs: queue.timeoutMs,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository: repository,
      outboxService,
    });

    if (!result.ok) {
      throw new Error(result.error);
    }

    return result.executionId;
  };

  const startExecution = async (job: Job, executionId: string, leaseDurationMs = 30_000): Promise<void> => {
    await waitForClock();
    const startedAt = new Date().toISOString();
    const message: ExecutionStarted = {
      messageId: `msg_started_${executionId}`,
      messageType: "execution.started",
      version: 1,
      occurredAt: startedAt,
      correlationId: job.id,
      payload: { executionId, jobId: job.id, workerId: "wrk_history", startedAt },
    };
    await outboxService.transaction((transaction) => handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message,
      database: transaction,
      leaseDurationMs,
    }));
  };

  it("records ordered and linked events for a successful execution", async () => {
    const { job, queue } = await createScenario("history-success");
    const executionId = await dispatch(job, queue);
    await startExecution(job, executionId);
    await waitForClock();
    const completedAt = new Date().toISOString();
    const message: ExecutionSucceeded = {
      messageId: `msg_succeeded_${executionId}`,
      messageType: "execution.succeeded",
      version: 1,
      occurredAt: completedAt,
      correlationId: job.id,
      payload: { executionId, completedAt, result: { ok: true } },
    };
    await outboxService.transaction((transaction) => handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message,
      database: transaction,
    }));

    const events = await jobEventRepository.listByJob(job.projectId, job.id);
    expect(events.map(({ type }) => type)).toEqual([
      JobEventType.JOB_QUEUED,
      JobEventType.EXECUTION_STARTED,
      JobEventType.EXECUTION_SUCCEEDED,
    ]);
    expect(events.every((event) => event.executionId === executionId)).toBe(true);
  }, TEST_TIMEOUT);

  it("records failure, retry scheduling and the queued retry with their executions", async () => {
    const { job, queue } = await createScenario("history-retry");
    const firstExecutionId = await dispatch(job, queue);
    await startExecution(job, firstExecutionId);
    await waitForClock();
    const completedAt = new Date().toISOString();
    const decisionAt = new Date(Date.parse(completedAt) + 1);
    const message: ExecutionFailed = {
      messageId: `msg_failed_${firstExecutionId}`,
      messageType: "execution.failed",
      version: 1,
      occurredAt: completedAt,
      correlationId: job.id,
      payload: {
        executionId: firstExecutionId,
        completedAt,
        error: { type: "Error", message: "temporary", retryable: true },
      },
    };
    await outboxService.transaction((transaction) => handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup: createQueueLookup(queueRepository),
      message,
      database: transaction,
      now: () => decisionAt,
    }));
    await waitForClock();
    const coordinator = new RetryCoordinator({
      jobRepository,
      queueLookup: createQueueLookup(queueRepository),
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });
    await expect(coordinator.runOnce(new Date())).resolves.toBe(1);

    const executions = await executionRepository.listByJob(job.id);
    const events = await jobEventRepository.listByJob(job.projectId, job.id);
    expect(events.map(({ type }) => type)).toEqual([
      JobEventType.JOB_QUEUED,
      JobEventType.EXECUTION_STARTED,
      JobEventType.EXECUTION_FAILED,
      JobEventType.RETRY_SCHEDULED,
      JobEventType.JOB_QUEUED,
    ]);
    expect(events.slice(0, 4).every((event) => event.executionId === firstExecutionId)).toBe(true);
    expect(events[4]?.executionId).toBe(executions[1]?.id);
  }, TEST_TIMEOUT);

  it("records abandonment and death against the expired execution", async () => {
    const { job, queue } = await createScenario("history-abandoned-dead", 1);
    const executionId = await dispatch(job, queue);
    await startExecution(job, executionId, 5);
    await waitForClock();
    const reaper = new LeaseReaper({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup: createQueueLookup(queueRepository),
      outboxService,
      clock: () => new Date(),
    });
    await expect(reaper.runOnce()).resolves.toBe(1);

    const events = await jobEventRepository.listByJob(job.projectId, job.id);
    expect(events.map(({ type }) => type)).toEqual([
      JobEventType.JOB_QUEUED,
      JobEventType.EXECUTION_STARTED,
      JobEventType.EXECUTION_ABANDONED,
      JobEventType.JOB_DEAD,
    ]);
    expect(events.every((event) => event.executionId === executionId)).toBe(true);
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({ status: JobStatus.DEAD });
  }, TEST_TIMEOUT);

  it("rolls back history when dispatch fails after the event insert", async () => {
    const { job, queue } = await createScenario("history-rollback");

    await expect(dispatch(job, queue, new FailingOutboxRepository())).rejects.toThrow("Outbox insert failed");

    await expect(jobEventRepository.listByJob(job.projectId, job.id)).resolves.toEqual([]);
    await expect(executionRepository.listByJob(job.id)).resolves.toEqual([]);
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({ status: JobStatus.PENDING });
  }, TEST_TIMEOUT);
});
