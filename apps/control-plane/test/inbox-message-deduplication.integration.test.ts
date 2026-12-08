import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { ExecutionCancelled, ExecutionFailed, ExecutionStarted, ExecutionSucceeded, WorkerRegistered } from "@jobs-architecture/protocol";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { handleExecutionFailed } from "../src/executions/application/handle-execution-failed.js";
import { handleExecutionCancelled } from "../src/executions/application/handle-execution-cancelled.js";
import { handleExecutionStarted } from "../src/executions/application/handle-execution-started.js";
import { handleExecutionSucceeded } from "../src/executions/application/handle-execution-succeeded.js";
import { createExecution } from "../src/executions/domain/execution.js";
import { ExecutionStatus } from "../src/executions/domain/execution-status.js";
import { executionCompletionMigration } from "../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../src/executions/infrastructure/execution-reliability-migration.js";
import { executionCancellationMigration } from "../src/executions/infrastructure/execution-cancellation-migration.js";
import { executionCancellationValidationMigration } from "../src/executions/infrastructure/execution-cancellation-validation-migration.js";
import { executionTimeoutMigration } from "../src/executions/infrastructure/execution-timeout-migration.js";
import { executionTimeoutValidationMigration } from "../src/executions/infrastructure/execution-timeout-validation-migration.js";
import { executionStartedAtMigration } from "../src/executions/infrastructure/execution-started-at-migration.js";
import { executionsMigration } from "../src/executions/infrastructure/executions-migration.js";
import { PostgresExecutionRepository } from "../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob } from "../src/jobs/domain/job.js";
import { cancelJob } from "../src/jobs/application/cancel-job.js";
import { JobEventType } from "../src/jobs/domain/job-event.js";
import { JobStatus } from "../src/jobs/domain/job-status.js";
import { jobRetryLifecycleMigration } from "../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobCancellationMigration } from "../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobsMigration } from "../src/jobs/infrastructure/jobs-migration.js";
import { PostgresJobRepository } from "../src/jobs/infrastructure/postgres-job-repository.js";
import { jobEventsMigration } from "../src/jobs/infrastructure/job-events-migration.js";
import { jobEventTerminalConflictMigration } from "../src/jobs/infrastructure/job-event-terminal-conflict-migration.js";
import { jobEventTerminalConflictValidationMigration } from "../src/jobs/infrastructure/job-event-terminal-conflict-validation-migration.js";
import { PostgresJobEventRepository } from "../src/jobs/infrastructure/postgres-job-event-repository.js";
import { createProjectLookup } from "../src/projects/application/project-lookup.js";
import { createProject } from "../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "../src/projects/infrastructure/projects-migration.js";
import { createQueue } from "../src/queues/domain/queue.js";
import { queuesMigration } from "../src/queues/infrastructure/queues-migration.js";
import { PostgresQueueRepository } from "../src/queues/infrastructure/postgres-queue-repository.js";
import { scheduledJobsDueIndexMigration } from "../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { createQueueLookup } from "../src/queues/application/queue-lookup.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import type { Database } from "../src/shared/database/types.js";
import { messagingInboxMigration } from "../src/shared/inbox/messaging-inbox-migration.js";
import { processInboxMessage } from "../src/shared/inbox/process-inbox-message.js";
import { eventsOutboxMigration } from "../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../src/shared/outbox/infrastructure/postgres-outbox-service.js";
import { handleWorkerRegistered } from "../src/workers/application/handle-worker-registered.js";
import { PostgresWorkerRepository } from "../src/workers/infrastructure/postgres-worker-repository.js";
import { workersMigration } from "../src/workers/infrastructure/workers-migration.js";
import { workerHeartbeatMigration } from "../src/workers/infrastructure/worker-heartbeat-migration.js";

const TEST_TIMEOUT = 120_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type InboxRow = Readonly<{
  message_id: string;
  message_type: string;
  received_at: Date;
  processed_at: Date | null;
}>;

describeDocker("inbox message deduplication", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository | undefined;
  let queueRepository: PostgresQueueRepository | undefined;
  let jobRepository: PostgresJobRepository | undefined;
  let executionRepository: PostgresExecutionRepository | undefined;
  let jobEventRepository: PostgresJobEventRepository | undefined;
  let workerRepository: PostgresWorkerRepository | undefined;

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
      executionCancellationMigration,
      executionCancellationValidationMigration,
      eventsOutboxMigration,
      workersMigration,
      workerHeartbeatMigration,
      messagingInboxMigration,
      jobEventsMigration,
      jobEventTerminalConflictMigration,
      jobEventTerminalConflictValidationMigration,
      executionTimeoutMigration,
      executionTimeoutValidationMigration,
    ]);
    projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    jobRepository = new PostgresJobRepository(database);
    executionRepository = new PostgresExecutionRepository(database);
    jobEventRepository = new PostgresJobEventRepository(database);
    workerRepository = new PostgresWorkerRepository(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("applies two deliveries with the same messageId once", async () => {
    if (!database || !projectRepository || !workerRepository) {
      throw new Error("Inbox test dependencies were not initialized");
    }

    const project = createProject({ slug: "inbox-deduplication" });
    const message: WorkerRegistered = {
      messageId: "msg_inbox_duplicate",
      messageType: "worker.registered",
      version: 1,
      occurredAt: "2026-08-20T12:00:00.000Z",
      correlationId: project.id,
      payload: {
        workerId: "wrk_550e8400-e29b-41d4-a716-446655440001",
        name: "email-worker",
        queues: ["emails"],
        capabilities: ["email.send"],
        runtimeVersion: "0.1.0",
      },
    };
    const projectLookup = createProjectLookup(projectRepository);
    let handled = 0;

    await projectRepository.create(project);
    const deliver = () => processInboxMessage({
      database,
      messageId: message.messageId,
      messageType: message.messageType,
      handler: async (transaction) => {
        handled += 1;
        await handleWorkerRegistered({
          projectLookup,
          workerRepository,
          message,
          database: transaction,
        });
      },
    });

    await expect(deliver()).resolves.toBe(true);
    await expect(deliver()).resolves.toBe(false);

    const inbox = await database.query<InboxRow>(
      "SELECT message_id, message_type, received_at, processed_at FROM messaging_inbox WHERE message_id = $1",
      [message.messageId],
    );
    const workers = await database.query<{ count: string }>(
      "SELECT count(*) FROM workers_workers WHERE id = $1",
      [message.payload.workerId],
    );

    expect(handled).toBe(1);
    expect(workers.rows).toEqual([{ count: "1" }]);
    expect(inbox.rows).toHaveLength(1);
    expect(inbox.rows[0]).toMatchObject({
      message_id: message.messageId,
      message_type: message.messageType,
    });
    expect(inbox.rows[0]?.received_at).toBeInstanceOf(Date);
    expect(inbox.rows[0]?.processed_at).toBeInstanceOf(Date);
  }, TEST_TIMEOUT);

  it("rolls back the inbox and domain writes when the handler fails", async () => {
    if (!database || !projectRepository || !workerRepository) {
      throw new Error("Inbox test dependencies were not initialized");
    }

    const project = createProject({ slug: "inbox-rollback" });
    const message: WorkerRegistered = {
      messageId: "msg_inbox_rollback",
      messageType: "worker.registered",
      version: 1,
      occurredAt: "2026-08-20T12:00:00.000Z",
      correlationId: project.id,
      payload: {
        workerId: "wrk_550e8400-e29b-41d4-a716-446655440002",
        name: "rollback-worker",
        queues: ["default"],
        capabilities: [],
        runtimeVersion: "0.1.0",
      },
    };
    const projectLookup = createProjectLookup(projectRepository);

    await projectRepository.create(project);
    await expect(processInboxMessage({
      database,
      messageId: message.messageId,
      messageType: message.messageType,
      handler: async (transaction) => {
        await handleWorkerRegistered({
          projectLookup,
          workerRepository,
          message,
          database: transaction,
        });
        throw new Error("Handler failed");
      },
    })).rejects.toThrow("Handler failed");

    const inbox = await database.query(
      "SELECT message_id FROM messaging_inbox WHERE message_id = $1",
      [message.messageId],
    );
    const workers = await database.query(
      "SELECT id FROM workers_workers WHERE id = $1",
      [message.payload.workerId],
    );

    expect(inbox.rows).toEqual([]);
    expect(workers.rows).toEqual([]);
  }, TEST_TIMEOUT);

  it("persists a retryable failure and its next attempt atomically", async () => {
    if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository) {
      throw new Error("Retry lifecycle dependencies were not initialized");
    }

    const project = createProject({ slug: "retry-lifecycle-inbox" });
    const queue = createQueue({
      projectId: project.id,
      name: "retry-lifecycle-inbox",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 5_000 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, payload: {} }),
      status: JobStatus.RUNNING,
    } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
    } as const;
    const message: ExecutionFailed = {
      messageId: "msg_retry_lifecycle",
      messageType: "execution.failed",
      version: 1,
      occurredAt: "2026-08-20T12:00:00.000Z",
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt: "2026-08-20T12:00:00.000Z",
        error: { type: "Error", message: "Temporary failure", retryable: true },
      },
    };

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(execution);
    const queueLookup = createQueueLookup(queueRepository);

    await processInboxMessage({
      database,
      messageId: message.messageId,
      messageType: message.messageType,
      handler: (transaction) => handleExecutionFailed({
        executionRepository,
        jobRepository,
        jobEventRepository,
        queueLookup,
        message,
        database: transaction,
        now: () => new Date("2026-08-20T12:00:00.000Z"),
        random: () => 0,
      }),
    });

    await expect(executionRepository.findById(execution.id)).resolves.toMatchObject({
      status: ExecutionStatus.FAILED,
    });
    await expect(jobRepository.findByJobId(job.id)).resolves.toMatchObject({
      status: JobStatus.RETRYING,
      nextAttemptAt: "2026-08-20T12:00:05.000Z",
    });
  }, TEST_TIMEOUT);

  it("rolls back the failed execution when retry policy lookup fails", async () => {
    if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository) {
      throw new Error("Retry rollback dependencies were not initialized");
    }

    const project = createProject({ slug: "retry-lifecycle-rollback" });
    const queue = createQueue({
      projectId: project.id,
      name: "retry-lifecycle-rollback",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 5_000 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, payload: {} }),
      status: JobStatus.RUNNING,
    } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
    } as const;
    const message: ExecutionFailed = {
      messageId: "msg_retry_lifecycle_rollback",
      messageType: "execution.failed",
      version: 1,
      occurredAt: "2026-08-20T12:00:00.000Z",
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt: "2026-08-20T12:00:00.000Z",
        error: { type: "Error", message: "Temporary failure", retryable: true },
      },
    };

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(execution);

    await expect(processInboxMessage({
      database,
      messageId: message.messageId,
      messageType: message.messageType,
      handler: (transaction) => handleExecutionFailed({
        executionRepository,
        jobRepository,
        jobEventRepository,
        queueLookup: {
          getById: async () => undefined,
          getByName: async () => undefined,
        },
        message,
        database: transaction,
      }),
    })).rejects.toThrow(`Queue not found: ${queue.id}`);

    await expect(executionRepository.findById(execution.id)).resolves.toMatchObject({
      status: ExecutionStatus.RUNNING,
    });
    await expect(jobRepository.findByJobId(job.id)).resolves.toMatchObject({
      status: JobStatus.RUNNING,
      nextAttemptAt: null,
    });
    await expect(database.query(
      "SELECT message_id FROM messaging_inbox WHERE message_id = $1",
      [message.messageId],
    )).resolves.toMatchObject({ rows: [] });
  }, TEST_TIMEOUT);

  it.each([JobStatus.RUNNING, JobStatus.CANCELLING] as const)(
    "serializes different terminal messages for the same execution while the job is %s",
    async (jobStatus) => {
      if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository) {
        throw new Error("Concurrent terminal event dependencies were not initialized");
      }

      const project = createProject({ slug: `concurrent-terminal-events-${jobStatus}` });
      const queue = createQueue({
        projectId: project.id,
        name: "terminal-events",
        concurrency: 2,
        maxAttempts: 1,
        timeoutMs: 1_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      });
      const job = {
        ...createJob({ projectId: project.id, queueId: queue.id, payload: {} }),
        status: jobStatus,
      } as const;
      const execution = {
        ...createExecution({ jobId: job.id }),
        status: ExecutionStatus.RUNNING,
      } as const;
      const completedAt = "2026-08-20T12:00:01.000Z";
      const processedAt = "2026-08-24T11:00:00.000Z";
      const success: ExecutionSucceeded = {
        messageId: `msg_concurrent_success_${jobStatus}`,
        messageType: "execution.succeeded",
        version: 1,
        occurredAt: completedAt,
        correlationId: job.id,
        payload: { executionId: execution.id, completedAt, result: { delivered: true } },
      };
      const failure: ExecutionFailed = {
        messageId: `msg_concurrent_failure_${jobStatus}`,
        messageType: "execution.failed",
        version: 1,
        occurredAt: completedAt,
        correlationId: job.id,
        payload: {
          executionId: execution.id,
          completedAt,
          error: { type: "Error", message: "Concurrent failure", retryable: true },
        },
      };

      await projectRepository.create(project);
      await queueRepository.create(queue);
      await jobRepository.create(job);
      await executionRepository.create(execution);
      const queueLookup = createQueueLookup(queueRepository);

      const outcomes = await Promise.allSettled([
        processInboxMessage({
          database,
          messageId: success.messageId,
          messageType: success.messageType,
          handler: (transaction) => handleExecutionSucceeded({
            executionRepository,
            jobRepository,
            jobEventRepository,
            message: success,
            database: transaction,
            now: () => new Date(processedAt),
            random: () => 0,
          }),
        }),
        processInboxMessage({
          database,
          messageId: failure.messageId,
          messageType: failure.messageType,
          handler: (transaction) => handleExecutionFailed({
            executionRepository,
            jobRepository,
            jobEventRepository,
            queueLookup,
            message: failure,
            database: transaction,
            now: () => new Date(processedAt),
            random: () => 0,
          }),
        }),
      ]);
      const persistedExecution = await executionRepository.findById(execution.id);
      const persistedJob = await jobRepository.findByJobId(job.id);

      expect(outcomes).toEqual([
        { status: "fulfilled", value: true },
        { status: "fulfilled", value: true },
      ]);
      expect([ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED]).toContain(persistedExecution?.status);
      expect(persistedJob?.status).toBe(
        persistedExecution?.status === ExecutionStatus.FAILED ? JobStatus.DEAD : JobStatus.SUCCEEDED,
      );
      const events = await jobEventRepository.listByJob(project.id, job.id);
      expect(events.filter(({ type }) => type === JobEventType.EXECUTION_TERMINAL_CONFLICT)).toEqual([
        expect.objectContaining({
          occurredAt: processedAt,
          metadata: {
            currentStatus: persistedExecution?.status,
            requestedStatus: persistedExecution?.status === ExecutionStatus.FAILED
              ? ExecutionStatus.SUCCEEDED
              : ExecutionStatus.FAILED,
            messageId: persistedExecution?.status === ExecutionStatus.FAILED
              ? success.messageId
              : failure.messageId,
            originalOccurredAt: completedAt,
          },
        }),
      ]);
    },
    TEST_TIMEOUT,
  );

  it("processes a duplicate start after cancellation without restoring the job", async () => {
    if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository) {
      throw new Error("Cancelling start dependencies were not initialized");
    }

    const project = createProject({ slug: "cancelling-start-inbox" });
    const queue = createQueue({
      projectId: project.id,
      name: "cancelling-start",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, payload: {} }),
      status: JobStatus.QUEUED,
    } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.DISPATCHED,
    } as const;
    const startedAt = "2026-08-20T12:00:00.000Z";
    const firstMessage: ExecutionStarted = {
      messageId: "msg_cancelling_start_first",
      messageType: "execution.started",
      version: 1,
      occurredAt: startedAt,
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        jobId: job.id,
        projectId: job.projectId,
        workerId: "wrk_cancelling_start",
        startedAt,
      },
    };
    const secondMessage: ExecutionStarted = {
      ...firstMessage,
      messageId: "msg_cancelling_start_second",
    };
    const deliver = (message: ExecutionStarted, now: Date) => processInboxMessage({
      database,
      messageId: message.messageId,
      messageType: message.messageType,
      handler: (transaction) => handleExecutionStarted({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message,
        database: transaction,
        now: () => now,
      }),
    });

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(execution);

    await expect(deliver(firstMessage, new Date(startedAt))).resolves.toBe(true);
    const startedExecution = await executionRepository.findById(execution.id);
    await expect(cancelJob({
      projectLookup: createProjectLookup(projectRepository),
      jobRepository,
      executionRepository,
      outboxRepository: new PostgresOutboxRepository(database),
      outboxService: new PostgresOutboxService(database),
      projectId: project.id,
      jobId: job.id,
    })).resolves.toMatchObject({ ok: true, job: { status: JobStatus.CANCELLING } });

    await expect(deliver(secondMessage, new Date("2026-08-20T13:00:00.000Z"))).resolves.toBe(true);
    await expect(jobRepository.findByJobId(job.id)).resolves.toMatchObject({ status: JobStatus.CANCELLING });
    await expect(executionRepository.findById(execution.id)).resolves.toEqual(startedExecution);
  }, TEST_TIMEOUT);

  it("persists a cancelled execution once through the inbox", async () => {
    if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository) {
      throw new Error("Cancellation inbox dependencies were not initialized");
    }

    const project = createProject({ slug: "execution-cancelled-inbox" });
    const queue = createQueue({
      projectId: project.id,
      name: "cancelled-inbox",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, payload: {} }),
      status: JobStatus.CANCELLING,
    } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
    } as const;
    const message: ExecutionCancelled = {
      messageId: "msg_execution_cancelled_inbox",
      messageType: "execution.cancelled",
      version: 1,
      occurredAt: "2026-08-20T12:00:02.000Z",
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt: "2026-08-20T12:00:02.000Z",
      },
    };
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(execution);
    const deliver = () => processInboxMessage({
      database,
      messageId: message.messageId,
      messageType: message.messageType,
      handler: (transaction) => handleExecutionCancelled({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message,
        database: transaction,
      }),
    });

    await expect(deliver()).resolves.toBe(true);
    await expect(deliver()).resolves.toBe(false);
    await expect(executionRepository.findById(execution.id)).resolves.toMatchObject({
      status: ExecutionStatus.CANCELLED,
      finishedAt: message.payload.completedAt,
    });
    await expect(jobRepository.findByJobId(job.id)).resolves.toMatchObject({ status: JobStatus.CANCELLED });
  }, TEST_TIMEOUT);

  it.each([
    {
      first: "success",
      expectedExecutionStatus: ExecutionStatus.SUCCEEDED,
      expectedJobStatus: JobStatus.SUCCEEDED,
      requestedStatus: ExecutionStatus.CANCELLED,
    },
    {
      first: "cancellation",
      expectedExecutionStatus: ExecutionStatus.CANCELLED,
      expectedJobStatus: JobStatus.CANCELLED,
      requestedStatus: ExecutionStatus.SUCCEEDED,
    },
  ] as const)("keeps the first terminal result when $first wins through the inbox", async ({
    first,
    expectedExecutionStatus,
    expectedJobStatus,
    requestedStatus,
  }) => {
    if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository) {
      throw new Error("Terminal race inbox dependencies were not initialized");
    }

    const project = createProject({ slug: `terminal-race-${first}` });
    const queue = createQueue({
      projectId: project.id,
      name: `terminal-race-${first}`,
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, payload: {} }),
      status: JobStatus.CANCELLING,
    } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
    } as const;
    const processedAt = "2026-08-24T12:00:00.000Z";
    const success: ExecutionSucceeded = {
      messageId: `msg_terminal_race_success_${first}`,
      messageType: "execution.succeeded",
      version: 1,
      occurredAt: "2026-08-20T12:00:01.000Z",
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt: "2026-08-20T12:00:01.000Z",
        result: { delivered: true },
      },
    };
    const cancellation: ExecutionCancelled = {
      messageId: `msg_terminal_race_cancelled_${first}`,
      messageType: "execution.cancelled",
      version: 1,
      occurredAt: "2026-08-20T12:00:02.000Z",
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt: "2026-08-20T12:00:02.000Z",
      },
    };
    const deliverSuccess = () => processInboxMessage({
      database,
      messageId: success.messageId,
      messageType: success.messageType,
      handler: (transaction) => handleExecutionSucceeded({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message: success,
        database: transaction,
        now: () => new Date(processedAt),
      }),
    });
    const deliverCancellation = () => processInboxMessage({
      database,
      messageId: cancellation.messageId,
      messageType: cancellation.messageType,
      handler: (transaction) => handleExecutionCancelled({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message: cancellation,
        database: transaction,
        now: () => new Date(processedAt),
      }),
    });

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(execution);

    const secondDelivery = first === "success" ? deliverCancellation : deliverSuccess;
    await expect(first === "success" ? deliverSuccess() : deliverCancellation()).resolves.toBe(true);
    await expect(secondDelivery()).resolves.toBe(true);
    await expect(secondDelivery()).resolves.toBe(false);

    await expect(executionRepository.findById(execution.id)).resolves.toMatchObject({
      status: expectedExecutionStatus,
    });
    await expect(jobRepository.findByJobId(job.id)).resolves.toMatchObject({ status: expectedJobStatus });
    const events = await jobEventRepository.listByJob(project.id, job.id);
    expect(events).toHaveLength(first === "success" ? 2 : 1);
    expect(events.filter(({ type }) => type === JobEventType.EXECUTION_TERMINAL_CONFLICT)).toEqual([
      expect.objectContaining({
        type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
        occurredAt: processedAt,
        metadata: {
          currentStatus: expectedExecutionStatus,
          requestedStatus,
          messageId: first === "success" ? cancellation.messageId : success.messageId,
          originalOccurredAt: first === "success" ? cancellation.occurredAt : success.occurredAt,
        },
      }),
    ]);
    const { rows } = await database.query<Readonly<{ message_id: string; processed_at: Date | null }>>(
      `SELECT message_id, processed_at FROM messaging_inbox
      WHERE message_id = ANY($1::text[])
      ORDER BY message_id`,
      [[success.messageId, cancellation.messageId]],
    );
    expect(rows).toHaveLength(2);
    expect(rows.every((row) => row.processed_at !== null)).toBe(true);
  }, TEST_TIMEOUT);

  it("serializes concurrent success and cancellation through the inbox", async () => {
    if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository) {
      throw new Error("Concurrent cancellation race dependencies were not initialized");
    }

    const project = createProject({ slug: "terminal-race-concurrent" });
    const queue = createQueue({
      projectId: project.id,
      name: "terminal-race-concurrent",
      concurrency: 2,
      maxAttempts: 1,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, payload: {} }),
      status: JobStatus.CANCELLING,
    } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
    } as const;
    const processedAt = "2026-08-24T12:01:00.000Z";
    const success: ExecutionSucceeded = {
      messageId: "msg_terminal_race_concurrent_success",
      messageType: "execution.succeeded",
      version: 1,
      occurredAt: "2026-08-20T12:01:01.000Z",
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt: "2026-08-20T12:01:01.000Z",
        result: { delivered: true },
      },
    };
    const cancellation: ExecutionCancelled = {
      messageId: "msg_terminal_race_concurrent_cancelled",
      messageType: "execution.cancelled",
      version: 1,
      occurredAt: "2026-08-20T12:01:02.000Z",
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt: "2026-08-20T12:01:02.000Z",
      },
    };
    const deliverSuccess = () => processInboxMessage({
      database,
      messageId: success.messageId,
      messageType: success.messageType,
      handler: (transaction) => handleExecutionSucceeded({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message: success,
        database: transaction,
        now: () => new Date(processedAt),
      }),
    });
    const deliverCancellation = () => processInboxMessage({
      database,
      messageId: cancellation.messageId,
      messageType: cancellation.messageType,
      handler: (transaction) => handleExecutionCancelled({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message: cancellation,
        database: transaction,
        now: () => new Date(processedAt),
      }),
    });

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(execution);

    const outcomes = await Promise.allSettled([deliverSuccess(), deliverCancellation()]);
    expect(outcomes).toEqual([
      { status: "fulfilled", value: true },
      { status: "fulfilled", value: true },
    ]);

    const persistedExecution = await executionRepository.findById(execution.id);
    const persistedJob = await jobRepository.findByJobId(job.id);
    expect([ExecutionStatus.SUCCEEDED, ExecutionStatus.CANCELLED]).toContain(persistedExecution?.status);
    expect(persistedJob?.status).toBe(
      persistedExecution?.status === ExecutionStatus.SUCCEEDED ? JobStatus.SUCCEEDED : JobStatus.CANCELLED,
    );
    const successWon = persistedExecution?.status === ExecutionStatus.SUCCEEDED;
    const events = await jobEventRepository.listByJob(project.id, job.id);
    expect(events.filter(({ type }) => type === JobEventType.EXECUTION_TERMINAL_CONFLICT)).toEqual([
      expect.objectContaining({
        occurredAt: processedAt,
        metadata: {
          currentStatus: persistedExecution?.status,
          requestedStatus: successWon ? ExecutionStatus.CANCELLED : ExecutionStatus.SUCCEEDED,
          messageId: successWon ? cancellation.messageId : success.messageId,
          originalOccurredAt: successWon ? cancellation.occurredAt : success.occurredAt,
        },
      }),
    ]);
    const { rows } = await database.query<Readonly<{ message_id: string; processed_at: Date | null }>>(
      `SELECT message_id, processed_at FROM messaging_inbox
      WHERE message_id = ANY($1::text[])
      ORDER BY message_id`,
      [[success.messageId, cancellation.messageId]],
    );
    expect(rows).toHaveLength(2);
    expect(rows.every((row) => row.processed_at !== null)).toBe(true);
  }, TEST_TIMEOUT);

  it("processes and deduplicates success after cancellation without retry loops", async () => {
    if (!database || !projectRepository || !queueRepository || !jobRepository || !executionRepository || !jobEventRepository) {
      throw new Error("Cancelling inbox dependencies were not initialized");
    }

    const project = createProject({ slug: "cancelling-success-inbox" });
    const queue = createQueue({
      projectId: project.id,
      name: "cancelling-success",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, payload: {} }),
      status: JobStatus.CANCELLING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    const message: ExecutionSucceeded = {
      messageId: "msg_cancelling_success",
      messageType: "execution.succeeded",
      version: 1,
      occurredAt: "2026-08-20T12:00:01.000Z",
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt: "2026-08-20T12:00:01.000Z",
        result: { delivered: true },
      },
    };
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(execution);
    const deliver = () => processInboxMessage({
      database,
      messageId: message.messageId,
      messageType: message.messageType,
      handler: (transaction) => handleExecutionSucceeded({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message,
        database: transaction,
      }),
    });

    await expect(deliver()).resolves.toBe(true);
    await expect(deliver()).resolves.toBe(false);
    await expect(jobRepository.findByJobId(job.id)).resolves.toMatchObject({ status: JobStatus.SUCCEEDED });
  }, TEST_TIMEOUT);
});
