import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { ExecutionStartDecision, type ExecutionStarted, type MessageEnvelope } from "@jobs-architecture/protocol";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { dispatchJob } from "../../src/executions/application/dispatch-job.js";
import { handleExecutionStarted } from "../../src/executions/application/handle-execution-started.js";
import { publishExecutionStartDecision } from "../../src/executions/application/publish-execution-start-decision.js";
import { RetryCoordinator } from "../../src/executions/application/retry-coordinator.js";
import { createExecution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { cancelJob } from "../../src/jobs/application/cancel-job.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus, type JobStatus as JobStatusValue } from "../../src/jobs/domain/job-status.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { controlPlaneMigrations } from "../../src/migrations.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { createProject } from "../../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../../src/queues/application/queue-lookup.js";
import { createQueue, type Queue } from "../../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { SchedulerCoordinator } from "../../src/scheduling/application/scheduler-coordinator.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const NOW = new Date("2031-01-01T12:00:00.000Z");
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("queue concurrency limit", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository;
  let queueRepository: PostgresQueueRepository;
  let jobRepository: PostgresJobRepository;
  let executionRepository: PostgresExecutionRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let outboxRepository: PostgresOutboxRepository;
  let outboxService: PostgresOutboxService;
  let sequence = 0;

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
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createScenarioQueue = async (concurrency: number): Promise<Queue> => {
    sequence += 1;
    const project = createProject({ slug: `concurrency-${sequence}` });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await projectRepository.create(project);
    await queueRepository.create(queue);

    return queue;
  };

  const createStoredJob = async (
    queue: Queue,
    overrides: Partial<Pick<Job, "status" | "scheduledAt" | "nextAttemptAt">> = {},
  ): Promise<Job> => {
    sequence += 1;
    const job: Job = {
      ...createJob({ projectId: queue.projectId, queueId: queue.id, type: "demo.echo", payload: { sequence } }),
      createdAt: new Date(NOW.getTime() + sequence).toISOString(),
      ...overrides,
    };
    await jobRepository.create(job);

    return job;
  };

  const dispatch = (job: Job) => dispatchJob({
    job,
    queueRepository,
    jobRepository,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  });

  const createScheduler = (): SchedulerCoordinator => new SchedulerCoordinator({
    jobRepository,
    queueLookup: createQueueLookup(queueRepository),
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  });

  const createRetryCoordinator = (): RetryCoordinator => new RetryCoordinator({
    jobRepository,
    queueLookup: createQueueLookup(queueRepository),
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
  });

  const drainScheduler = async (): Promise<number> => {
    const scheduler = createScheduler();
    let processed = 0;

    for (let attempts = 0; attempts < 50; attempts += 1) {
      const result = await scheduler.runOnce(NOW);

      if (result === 0) {
        return processed;
      }

      processed += result;
    }

    throw new Error("Scheduler did not settle");
  };

  const statusOf = async (job: Job): Promise<JobStatusValue | undefined> =>
    (await jobRepository.findById(job.projectId, job.id))?.status;

  const finish = async (job: Job): Promise<void> => {
    const current = await jobRepository.findById(job.projectId, job.id);

    if (!current) {
      throw new Error(`Job not found: ${job.id}`);
    }

    await jobRepository.save({ ...current, status: JobStatus.SUCCEEDED });
  };

  it("queues at most the configured number of jobs and leaves the rest pending", async () => {
    const queue = await createScenarioQueue(2);
    const jobs = [await createStoredJob(queue), await createStoredJob(queue), await createStoredJob(queue)];

    await expect(dispatch(jobs[0]!)).resolves.toMatchObject({ ok: true });
    await expect(dispatch(jobs[1]!)).resolves.toMatchObject({ ok: true });
    await expect(dispatch(jobs[2]!)).resolves.toMatchObject({
      ok: false,
      error: "QUEUE_AT_CAPACITY",
      job: { status: JobStatus.PENDING },
    });
    await expect(executionRepository.listByJob(jobs[2]!.id)).resolves.toEqual([]);
  }, TEST_TIMEOUT);

  it("never exceeds the limit when dispatches race for the last slots", async () => {
    const queue = await createScenarioQueue(3);
    const jobs = await Promise.all(Array.from({ length: 12 }, () => createStoredJob(queue)));

    const results = await Promise.all(jobs.map((job) => dispatch(job)));
    const scheduled = await Promise.all(Array.from({ length: 6 }, () => createScheduler().runOnce(NOW)));

    const statuses = await Promise.all(jobs.map(statusOf));
    expect(statuses.filter((status) => status === JobStatus.QUEUED)).toHaveLength(3);
    expect(statuses.filter((status) => status === JobStatus.PENDING)).toHaveLength(9);
    expect(results.filter((result) => result.ok).length + scheduled.reduce((total, count) => total + count, 0))
      .toBe(3);
  }, TEST_TIMEOUT);

  it("releases pending jobs in submission order as slots free up", async () => {
    const queue = await createScenarioQueue(1);
    const first = await createStoredJob(queue);
    const second = await createStoredJob(queue);
    const third = await createStoredJob(queue);

    await expect(dispatch(first)).resolves.toMatchObject({ ok: true });
    await expect(drainScheduler()).resolves.toBe(0);
    await expect(statusOf(second)).resolves.toBe(JobStatus.PENDING);

    await finish(first);
    await expect(drainScheduler()).resolves.toBe(1);
    await expect(statusOf(second)).resolves.toBe(JobStatus.QUEUED);
    await expect(statusOf(third)).resolves.toBe(JobStatus.PENDING);

    await finish(second);
    await expect(drainScheduler()).resolves.toBe(1);
    await expect(statusOf(third)).resolves.toBe(JobStatus.QUEUED);
  }, TEST_TIMEOUT);

  it("applies a changed concurrency on the next dispatch without touching running work", async () => {
    const queue = await createScenarioQueue(1);
    const first = await createStoredJob(queue);
    const second = await createStoredJob(queue);
    const third = await createStoredJob(queue);
    await expect(drainScheduler()).resolves.toBe(1);

    await expect(queueRepository.updateSettings(queue.id, queue.projectId, { concurrency: 2, timeoutMs: 5_000 }))
      .resolves.toMatchObject({ concurrency: 2, timeoutMs: 5_000, maxAttempts: 3, name: "default" });
    await expect(drainScheduler()).resolves.toBe(1);
    await expect(queueRepository.updateSettings(queue.id, queue.projectId, { concurrency: 1 }))
      .resolves.toMatchObject({ concurrency: 1, timeoutMs: 5_000 });
    await expect(drainScheduler()).resolves.toBe(0);

    await expect(Promise.all([statusOf(first), statusOf(second), statusOf(third)])).resolves.toEqual([
      JobStatus.QUEUED,
      JobStatus.QUEUED,
      JobStatus.PENDING,
    ]);
    await expect(queueRepository.updateSettings(queue.id, "prj_550e8400-e29b-41d4-a716-446655440000", { concurrency: 9 }))
      .resolves.toBeUndefined();
  }, TEST_TIMEOUT);

  it("defers a new submission behind the pending backlog when a slot is free", async () => {
    const queue = await createScenarioQueue(2);
    const older = await createStoredJob(queue);
    const newer = await createStoredJob(queue);

    await expect(dispatch(newer)).resolves.toMatchObject({ ok: false, error: "QUEUE_BACKLOGGED" });
    await expect(dispatch(older)).resolves.toMatchObject({ ok: true });
    await expect(dispatch(newer)).resolves.toMatchObject({ ok: true });
  }, TEST_TIMEOUT);

  it("frees the slot when a queued job is cancelled before any worker starts it", async () => {
    const queue = await createScenarioQueue(1);
    const stuck = await createStoredJob(queue);
    const waiting = await createStoredJob(queue);
    await expect(dispatch(stuck)).resolves.toMatchObject({ ok: true });
    await expect(drainScheduler()).resolves.toBe(0);

    await expect(cancelJob({
      projectLookup: createProjectLookup(projectRepository),
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      projectId: queue.projectId,
      jobId: stuck.id,
    })).resolves.toMatchObject({ ok: true, job: { status: JobStatus.CANCELLED } });

    await expect(executionRepository.listByJob(stuck.id)).resolves.toEqual([
      expect.objectContaining({ status: ExecutionStatus.CANCELLED, workerId: null, finishedAt: expect.any(String) }),
    ]);
    await expect(drainScheduler()).resolves.toBe(1);
    await expect(statusOf(waiting)).resolves.toBe(JobStatus.QUEUED);
    await expect(statusOf(stuck)).resolves.toBe(JobStatus.CANCELLED);
  }, TEST_TIMEOUT);

  it("cancels a job waiting for its next attempt so the retry is never dispatched", async () => {
    const queue = await createScenarioQueue(1);
    const job = await createStoredJob(queue, {
      status: JobStatus.RETRYING,
      nextAttemptAt: new Date(NOW.getTime() - 1_000).toISOString(),
    });
    await executionRepository.create({
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.FAILED,
      finishedAt: NOW.toISOString(),
    });

    await expect(cancelJob({
      projectLookup: createProjectLookup(projectRepository),
      jobRepository,
      projectId: queue.projectId,
      jobId: job.id,
    })).resolves.toMatchObject({ ok: true, job: { status: JobStatus.CANCELLED, nextAttemptAt: null } });
    await createRetryCoordinator().runOnce(NOW);

    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({
      status: JobStatus.CANCELLED,
      nextAttemptAt: null,
    });
    await expect(executionRepository.listByJob(job.id)).resolves.toHaveLength(1);
  }, TEST_TIMEOUT);

  it("rejects a late start of a cancelled execution and tells the worker so", async () => {
    const queue = await createScenarioQueue(1);
    const job = await createStoredJob(queue);
    const dispatched = await dispatch(job);

    if (!dispatched.ok) {
      throw new Error("Dispatch should succeed");
    }

    await cancelJob({
      projectLookup: createProjectLookup(projectRepository),
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      projectId: queue.projectId,
      jobId: job.id,
    });
    const started: ExecutionStarted = {
      messageId: `late-start-${job.id}`,
      messageType: "execution.started",
      version: 1,
      occurredAt: NOW.toISOString(),
      correlationId: job.id,
      payload: {
        executionId: dispatched.executionId,
        jobId: job.id,
        projectId: queue.projectId,
        workerId: "wrk_550e8400-e29b-41d4-a716-446655440000",
        startedAt: NOW.toISOString(),
      },
    };
    const published: Array<Readonly<{ routingKey: string; message: MessageEnvelope<unknown, string> }>> = [];

    await expect(outboxService.transaction((transaction) => handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: started,
      database: transaction,
    }))).resolves.toBe(ExecutionStartDecision.REJECTED);
    await publishExecutionStartDecision({
      executionRepository,
      jobRepository,
      messageBus: { publish: async (routingKey, message) => { published.push({ routingKey, message }); } },
      message: started,
      now: () => NOW,
    });

    const { rows: rejections } = await database!.query<{ metadata: unknown }>(
      "SELECT metadata FROM job_events WHERE job_id = $1 AND type = 'EXECUTION_START_REJECTED'",
      [job.id],
    );
    expect(rejections).toEqual([{
      metadata: {
        workerId: "wrk_550e8400-e29b-41d4-a716-446655440000",
        attempt: 1,
        executionStatus: ExecutionStatus.CANCELLED,
      },
    }]);
    expect(published).toEqual([{
      routingKey: `project.${queue.projectId}.worker.wrk_550e8400-e29b-41d4-a716-446655440000.execution.start.decided`,
      message: expect.objectContaining({
        messageType: "execution.start.decided",
        correlationId: job.id,
        payload: {
          executionId: dispatched.executionId,
          jobId: job.id,
          workerId: "wrk_550e8400-e29b-41d4-a716-446655440000",
          decision: ExecutionStartDecision.REJECTED,
        },
      }),
    }]);
    await expect(statusOf(job)).resolves.toBe(JobStatus.CANCELLED);
    await expect(executionRepository.listByJob(job.id)).resolves.toEqual([
      expect.objectContaining({ status: ExecutionStatus.CANCELLED, workerId: null, startedAt: null }),
    ]);
  }, TEST_TIMEOUT);

  it("keeps dispatching other queues while one queue is saturated", async () => {
    const saturated = await createScenarioQueue(1);
    const free = await createScenarioQueue(1);
    const running = await createStoredJob(saturated);
    const blocked = await createStoredJob(saturated);
    const unblocked = await createStoredJob(free);
    await expect(dispatch(running)).resolves.toMatchObject({ ok: true });

    await expect(drainScheduler()).resolves.toBe(1);

    await expect(statusOf(blocked)).resolves.toBe(JobStatus.PENDING);
    await expect(statusOf(unblocked)).resolves.toBe(JobStatus.QUEUED);
  }, TEST_TIMEOUT);

  it("parks a due scheduled job as pending while its queue is saturated", async () => {
    const queue = await createScenarioQueue(1);
    const running = await createStoredJob(queue);
    const due = await createStoredJob(queue, {
      status: JobStatus.SCHEDULED,
      scheduledAt: new Date(NOW.getTime() - 60_000),
    });
    await expect(dispatch(running)).resolves.toMatchObject({ ok: true });

    await expect(drainScheduler()).resolves.toBe(1);
    await expect(statusOf(due)).resolves.toBe(JobStatus.PENDING);
    await expect(executionRepository.listByJob(due.id)).resolves.toEqual([]);

    await finish(running);
    await expect(drainScheduler()).resolves.toBe(1);
    await expect(statusOf(due)).resolves.toBe(JobStatus.QUEUED);
  }, TEST_TIMEOUT);

  it("holds a due retry until a slot frees without starving retries of other queues", async () => {
    const saturated = await createScenarioQueue(1);
    const free = await createScenarioQueue(1);
    const createRetrying = async (queue: Queue): Promise<Job> => {
      const job = await createStoredJob(queue, { status: JobStatus.RETRYING, nextAttemptAt: NOW.toISOString() });
      await executionRepository.create({
        ...createExecution({ jobId: job.id }),
        status: ExecutionStatus.FAILED,
        finishedAt: NOW.toISOString(),
        error: { type: "Error", message: "temporary", retryable: true },
      });

      return job;
    };
    const running = await createStoredJob(saturated);
    await expect(dispatch(running)).resolves.toMatchObject({ ok: true });
    const heldRetry = await createRetrying(saturated);
    const freeRetry = await createRetrying(free);

    await expect(createRetryCoordinator().runOnce(NOW)).resolves.toBe(1);
    await expect(createRetryCoordinator().runOnce(NOW)).resolves.toBe(0);
    await expect(statusOf(heldRetry)).resolves.toBe(JobStatus.RETRYING);
    await expect(statusOf(freeRetry)).resolves.toBe(JobStatus.QUEUED);

    await finish(running);
    await expect(createRetryCoordinator().runOnce(NOW)).resolves.toBe(1);
    await expect(statusOf(heldRetry)).resolves.toBe(JobStatus.QUEUED);
    await expect(executionRepository.listByJob(heldRetry.id)).resolves.toHaveLength(2);
  }, TEST_TIMEOUT);
});
