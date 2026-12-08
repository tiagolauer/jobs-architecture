import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { ExecutionStarted, WorkerHeartbeat } from "@jobs-architecture/protocol";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { LeaseReaper } from "../../src/executions/application/lease-reaper.js";
import { handleExecutionStarted } from "../../src/executions/application/handle-execution-started.js";
import { RetryCoordinator } from "../../src/executions/application/retry-coordinator.js";
import { createExecution, type Execution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import { executionAttemptsMigration } from "../../src/executions/infrastructure/execution-attempts-migration.js";
import { executionCompletionMigration } from "../../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../src/executions/infrastructure/execution-reliability-migration.js";
import { executionStartedAtMigration } from "../../src/executions/infrastructure/execution-started-at-migration.js";
import { executionsMigration } from "../../src/executions/infrastructure/executions-migration.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobEventType } from "../../src/jobs/domain/job-event.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { jobCancellationMigration } from "../../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { jobEventsMigration } from "../../src/jobs/infrastructure/job-events-migration.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { createProject } from "../../src/projects/domain/project.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../../src/queues/application/queue-lookup.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { queuesMigration } from "../../src/queues/infrastructure/queues-migration.js";
import { scheduledJobsDueIndexMigration } from "../../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { messagingInboxMigration } from "../../src/shared/inbox/messaging-inbox-migration.js";
import { processInboxMessage } from "../../src/shared/inbox/process-inbox-message.js";
import { eventsOutboxMigration } from "../../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";
import { handleWorkerHeartbeat } from "../../src/workers/application/handle-worker-heartbeat.js";
import { createWorker } from "../../src/workers/domain/worker.js";
import { PostgresWorkerRepository } from "../../src/workers/infrastructure/postgres-worker-repository.js";
import { workerHeartbeatMigration } from "../../src/workers/infrastructure/worker-heartbeat-migration.js";
import { workersMigration } from "../../src/workers/infrastructure/workers-migration.js";

const TEST_TIMEOUT = 120_000;
const NOW = new Date("2026-08-20T12:00:00.000Z");
const WORKER_ID = "wrk_550e8400-e29b-41d4-a716-446655440001";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("execution lease recovery", () => {
  let database: Database;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>>;
  let projectRepository: PostgresProjectRepository;
  let queueRepository: PostgresQueueRepository;
  let jobRepository: PostgresJobRepository;
  let executionRepository: PostgresExecutionRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let workerRepository: PostgresWorkerRepository;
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
      workersMigration,
      workerHeartbeatMigration,
      messagingInboxMigration,
      jobEventsMigration,
      eventsOutboxMigration,
    ]);
    projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    jobRepository = new PostgresJobRepository(database);
    executionRepository = new PostgresExecutionRepository(database);
    jobEventRepository = new PostgresJobEventRepository(database);
    workerRepository = new PostgresWorkerRepository(database);
    outboxRepository = new PostgresOutboxRepository(database);
    outboxService = new PostgresOutboxService(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database.end();
    await postgres.stop();
  }, TEST_TIMEOUT);

  const createScenario = async (
    slug: string,
    maxAttempts = 3,
    executionCount = 1,
    expired = true,
  ): Promise<Readonly<{ job: Job; executions: readonly Execution[] }>> => {
    const project = createProject({ slug });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 10,
      maxAttempts,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = {
      ...createJob({ projectId: project.id, queueId: queue.id, type: "demo.echo", payload: {} }),
      status: JobStatus.RUNNING,
    } as const;
    const executions = Array.from({ length: executionCount }, (_, index) => ({
      ...createExecution({ jobId: job.id, attempt: index + 1 }),
      status: ExecutionStatus.RUNNING,
      workerId: WORKER_ID,
      startedAt: new Date(NOW.getTime() - 60_000).toISOString(),
      leaseExpiresAt: new Date(NOW.getTime() + (expired ? -1 : 10_000)).toISOString(),
    } as const));

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    for (const execution of executions) {
      await executionRepository.create(execution);
    }

    return { job, executions };
  };

  const createReaper = (): LeaseReaper => new LeaseReaper({
    executionRepository,
    jobRepository,
    jobEventRepository,
    queueLookup: createQueueLookup(queueRepository),
    outboxService,
    pollIntervalMs: 10,
    clock: () => NOW,
  });

  it("persists a heartbeat through Inbox and renews only matching active leases", async () => {
    const { job, executions } = await createScenario("heartbeat-leases", 5, 4, false);
    const createdWorker = createWorker({
      workerId: WORKER_ID,
      projectId: job.projectId,
      name: "lease-worker",
      queues: ["default"],
      capabilities: ["demo.echo"],
      runtimeVersion: "v1",
    });

    if (!createdWorker.ok) {
      throw new Error("Worker creation should succeed");
    }

    await workerRepository.create(createdWorker.worker);
    await executionRepository.save({ ...executions[2]!, workerId: "wrk_other" });
    const validExecution = executions[3]!;
    const heartbeat: WorkerHeartbeat = {
      messageId: "msg_heartbeat_leases",
      messageType: "worker.heartbeat",
      version: 1,
      occurredAt: NOW.toISOString(),
      correlationId: job.projectId,
      payload: {
        workerId: WORKER_ID,
        timestamp: NOW.toISOString(),
        activeExecutions: [
          {
            executionId: validExecution.id,
            leaseId: validExecution.leaseId,
            fencingToken: validExecution.fencingToken,
          },
          {
            executionId: executions[0]!.id,
            leaseId: "lease_wrong",
            fencingToken: executions[0]!.fencingToken,
          },
          {
            executionId: executions[1]!.id,
            leaseId: executions[1]!.leaseId,
            fencingToken: 999,
          },
          {
            executionId: executions[2]!.id,
            leaseId: executions[2]!.leaseId,
            fencingToken: executions[2]!.fencingToken,
          },
        ],
      },
    };
    const process = (clock: Date) => processInboxMessage({
      database,
      messageId: heartbeat.messageId,
      messageType: heartbeat.messageType,
      handler: (transaction) => handleWorkerHeartbeat({
        workerRepository,
        executionRepository,
        message: heartbeat,
        database: transaction,
        now: () => clock,
      }),
    });

    await expect(process(NOW)).resolves.toBe(true);
    await expect(process(new Date(NOW.getTime() + 5_000))).resolves.toBe(false);

    await expect(workerRepository.findById(job.projectId, WORKER_ID)).resolves.toMatchObject({
      lastHeartbeat: NOW.toISOString(),
    });
    await expect(executionRepository.findById(validExecution.id)).resolves.toMatchObject({
      leaseExpiresAt: new Date(NOW.getTime() + 30_000).toISOString(),
    });
    for (const execution of executions.slice(0, 3)) {
      await expect(executionRepository.findById(execution.id)).resolves.toMatchObject({
        leaseExpiresAt: execution.leaseExpiresAt,
      });
    }
  }, TEST_TIMEOUT);

  it("abandons an expired execution and dispatches the next fenced attempt", async () => {
    const { job, executions } = await createScenario("lease-retry");

    await expect(createReaper().runOnce()).resolves.toBe(1);
    await expect(executionRepository.findById(executions[0]!.id)).resolves.toMatchObject({
      status: ExecutionStatus.ABANDONED,
    });
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({
      status: JobStatus.RETRYING,
      nextAttemptAt: NOW.toISOString(),
    });

    const retryCoordinator = new RetryCoordinator({
      jobRepository,
      queueLookup: createQueueLookup(queueRepository),
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });
    await expect(retryCoordinator.runOnce(NOW)).resolves.toBe(1);
    await expect(executionRepository.listByJob(job.id)).resolves.toEqual([
      expect.objectContaining({ attempt: 1, fencingToken: 1, status: ExecutionStatus.ABANDONED }),
      expect.objectContaining({ attempt: 2, fencingToken: 2, status: ExecutionStatus.DISPATCHED }),
    ]);
  }, TEST_TIMEOUT);

  it("allows only one reaper to recover an expired lease", async () => {
    const { job } = await createScenario("lease-concurrent");
    const processed = await Promise.all([createReaper().runOnce(), createReaper().runOnce()]);

    expect(processed.reduce((total, count) => total + count, 0)).toBe(1);
    await expect(executionRepository.listByJob(job.id)).resolves.toEqual([
      expect.objectContaining({ status: ExecutionStatus.ABANDONED }),
    ]);
  }, TEST_TIMEOUT);

  it("lets cancellation win when a cancelling job lease expires", async () => {
    const { job, executions } = await createScenario("lease-cancelling");
    await jobRepository.save({ ...job, status: JobStatus.CANCELLING });

    await expect(createReaper().runOnce()).resolves.toBe(1);

    await expect(executionRepository.findById(executions[0]!.id)).resolves.toMatchObject({
      status: ExecutionStatus.ABANDONED,
    });
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({
      status: JobStatus.CANCELLED,
      nextAttemptAt: null,
    });
    await expect(jobEventRepository.listByJob(job.projectId, job.id)).resolves.toMatchObject([
      { type: JobEventType.EXECUTION_ABANDONED },
    ]);
  }, TEST_TIMEOUT);

  it("keeps an abandoned execution terminal when a late started event arrives", async () => {
    const { job, executions } = await createScenario("lease-late-start");
    const execution = executions[0]!;
    await createReaper().runOnce();
    const started: ExecutionStarted = {
      messageId: "msg_late_started",
      messageType: "execution.started",
      version: 1,
      occurredAt: NOW.toISOString(),
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        jobId: job.id,
        projectId: job.projectId,
        workerId: WORKER_ID,
        startedAt: NOW.toISOString(),
      },
    };

    await expect(outboxService.transaction((transaction) => handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: started,
      database: transaction,
      now: () => NOW,
    }))).resolves.toBe("rejected");
    await expect(executionRepository.findById(execution.id)).resolves.toMatchObject({
      status: ExecutionStatus.ABANDONED,
    });
  }, TEST_TIMEOUT);

  it("marks the job dead when an abandoned attempt exhausts retries", async () => {
    const { job } = await createScenario("lease-dead", 1);

    await expect(createReaper().runOnce()).resolves.toBe(1);
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({
      status: JobStatus.DEAD,
      nextAttemptAt: null,
    });
  }, TEST_TIMEOUT);
});
