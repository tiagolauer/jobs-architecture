import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { executionRequestedSchema } from "@jobs-architecture/protocol";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { dispatchJob } from "../../src/executions/application/dispatch-job.js";
import { DispatchRedelivery } from "../../src/executions/application/dispatch-redelivery.js";
import { handleExecutionStarted } from "../../src/executions/application/handle-execution-started.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { cancelJob } from "../../src/jobs/application/cancel-job.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobEventType } from "../../src/jobs/domain/job-event.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { controlPlaneMigrations } from "../../src/migrations.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { createProject } from "../../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../../src/queues/application/queue-lookup.js";
import { createQueue, type Queue } from "../../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const REDELIVERY_INTERVAL_MS = 60_000;
const WORKER_ID = "wrk_550e8400-e29b-41d4-a716-446655440000";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("dispatch redelivery", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository;
  let queueRepository: PostgresQueueRepository;
  let jobRepository: PostgresJobRepository;
  let executionRepository: PostgresExecutionRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let outboxRepository: PostgresOutboxRepository;
  let outboxService: PostgresOutboxService;
  let queue: Queue;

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
    const project = createProject({ slug: "dispatch-redelivery" });
    queue = createQueue({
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
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createRedelivery = (elapsedMs: number): DispatchRedelivery => new DispatchRedelivery({
    executionRepository,
    jobRepository,
    jobEventRepository,
    queueLookup: createQueueLookup(queueRepository),
    outboxRepository,
    outboxService,
    redeliveryIntervalMs: REDELIVERY_INTERVAL_MS,
    clock: () => new Date(Date.now() + elapsedMs),
  });

  const dispatchNewJob = async (): Promise<Readonly<{ job: Job; executionId: string }>> => {
    const job = createJob({ projectId: queue.projectId, queueId: queue.id, type: "demo.echo", payload: { value: 1 } });
    await jobRepository.create(job);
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

    return { job, executionId: dispatched.executionId };
  };

  const requestsOf = async (executionId: string) => {
    const { rows } = await database!.query<{ payload: unknown }>(
      "SELECT payload FROM events_outbox WHERE aggregate_id = $1 AND event_type = 'execution.requested' ORDER BY created_at",
      [executionId],
    );

    return rows.map(({ payload }) => executionRequestedSchema.parse(payload));
  };

  const eventTypesOf = async (jobId: string): Promise<readonly string[]> => {
    const { rows } = await database!.query<{ type: string }>(
      "SELECT type FROM job_events WHERE job_id = $1 ORDER BY occurred_at, type",
      [jobId],
    );

    return rows.map(({ type }) => type);
  };

  it("requests a dispatched execution again once per interval until a worker starts it", async () => {
    const { job, executionId } = await dispatchNewJob();

    await expect(createRedelivery(REDELIVERY_INTERVAL_MS - 5_000).runBatch()).resolves.toBe(0);
    await expect(createRedelivery(REDELIVERY_INTERVAL_MS + 1_000).runBatch()).resolves.toBe(1);
    await expect(createRedelivery(REDELIVERY_INTERVAL_MS + 2_000).runBatch()).resolves.toBe(0);
    await expect(createRedelivery(2 * REDELIVERY_INTERVAL_MS + 2_000).runBatch()).resolves.toBe(1);

    const requests = await requestsOf(executionId);
    expect(requests).toHaveLength(3);
    expect(new Set(requests.map(({ messageId }) => messageId)).size).toBe(3);
    expect(requests[0]?.messageId).toBe(executionId);
    expect(requests.map(({ payload }) => payload)).toEqual([requests[0]?.payload, requests[0]?.payload, requests[0]?.payload]);
    expect(requests[0]?.payload).toMatchObject({ executionId, jobId: job.id, queue: "default", attempt: 1 });
    await expect(eventTypesOf(job.id)).resolves.toEqual([
      JobEventType.JOB_QUEUED,
      JobEventType.EXECUTION_REDELIVERED,
      JobEventType.EXECUTION_REDELIVERED,
    ]);
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({ status: JobStatus.QUEUED });
    await expect(executionRepository.findById(executionId)).resolves.toMatchObject({
      status: ExecutionStatus.DISPATCHED,
      attempt: 1,
    });

    await outboxService.transaction((transaction) => handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: {
        messageId: `started-${executionId}`,
        messageType: "execution.started",
        version: 1,
        occurredAt: new Date().toISOString(),
        correlationId: job.id,
        payload: {
          executionId,
          jobId: job.id,
          projectId: job.projectId,
          workerId: WORKER_ID,
          startedAt: new Date().toISOString(),
        },
      },
      database: transaction,
    }));

    await expect(createRedelivery(10 * REDELIVERY_INTERVAL_MS).runBatch()).resolves.toBe(0);
    await expect(requestsOf(executionId)).resolves.toHaveLength(3);
  }, TEST_TIMEOUT);

  it("leaves a cancelled execution alone and redelivers every other stale dispatch in one batch", async () => {
    const cancelled = await dispatchNewJob();
    const first = await dispatchNewJob();
    const second = await dispatchNewJob();
    await cancelJob({
      projectLookup: createProjectLookup(projectRepository),
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      projectId: queue.projectId,
      jobId: cancelled.job.id,
    });

    await expect(createRedelivery(20 * REDELIVERY_INTERVAL_MS).runBatch()).resolves.toBe(2);

    await expect(requestsOf(cancelled.executionId)).resolves.toHaveLength(1);
    await expect(requestsOf(first.executionId)).resolves.toHaveLength(2);
    await expect(requestsOf(second.executionId)).resolves.toHaveLength(2);
  }, TEST_TIMEOUT);
});
