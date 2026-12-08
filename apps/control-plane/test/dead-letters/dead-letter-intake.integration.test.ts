import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { connect, type ChannelModel, type ConfirmChannel } from "amqplib";
import { createDeadLetterHeaders, DEAD_LETTER_EXCHANGE, DeadLetterReason } from "@jobs-architecture/protocol";
import { createTestPostgres, createTestRabbitMq, isDockerAvailable } from "@jobs-architecture/testing";
import { buildApp } from "../../src/app.js";
import { handleDeadLetter } from "../../src/dead-letters/application/handle-dead-letter.js";
import { PostgresDeadLetterRepository } from "../../src/dead-letters/infrastructure/postgres-dead-letter-repository.js";
import { dispatchJob } from "../../src/executions/application/dispatch-job.js";
import { UNDELIVERABLE_EXECUTION_ERROR_TYPE } from "../../src/executions/application/fail-undeliverable-execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobEventType } from "../../src/jobs/domain/job-event.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { controlPlaneMigrations } from "../../src/migrations.js";
import { PostgresPlatformStateReader } from "../../src/observability/infrastructure/postgres-platform-state-reader.js";
import { createProject } from "../../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueueLookup } from "../../src/queues/application/queue-lookup.js";
import { createQueue, type Queue } from "../../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { RabbitMqMessageBus } from "../../src/shared/messaging/rabbitmq-message-bus.js";
import { PostgresOutboxRepository } from "../../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { PostgresOutboxService } from "../../src/shared/outbox/infrastructure/postgres-outbox-service.js";

const TEST_TIMEOUT = 120_000;
const WAIT_TIMEOUT_MS = 10_000;
const WAIT_INTERVAL_MS = 50;
const REQUEUE_DELAY_MS = 50;
const ADMIN_TOKEN = "test-admin-token-0123456789abcdef0123";
const WORK_QUEUE = "work.prj_test.default";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

const waitFor = async <TValue>(read: () => Promise<TValue | undefined>): Promise<TValue> => {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;

  while (Date.now() < deadline) {
    const value = await read();

    if (value !== undefined) {
      return value;
    }

    await new Promise((resolve) => {
      setTimeout(resolve, WAIT_INTERVAL_MS);
    });
  }

  throw new Error("Condition was not met in time");
};

describeDocker("dead-letter intake", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let rabbitMq: Awaited<ReturnType<typeof createTestRabbitMq>> | undefined;
  let messageBus: RabbitMqMessageBus | undefined;
  let observer: ChannelModel | undefined;
  let channel: ConfirmChannel;
  let queueRepository: PostgresQueueRepository;
  let jobRepository: PostgresJobRepository;
  let executionRepository: PostgresExecutionRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let outboxRepository: PostgresOutboxRepository;
  let outboxService: PostgresOutboxService;
  let deadLetterRepository: PostgresDeadLetterRepository;
  let queue: Queue;
  let failuresBeforeSuccess = 0;

  beforeAll(async () => {
    [postgres, rabbitMq] = await Promise.all([createTestPostgres(), createTestRabbitMq()]);
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, controlPlaneMigrations);
    const projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    jobRepository = new PostgresJobRepository(database);
    executionRepository = new PostgresExecutionRepository(database);
    jobEventRepository = new PostgresJobEventRepository(database);
    outboxRepository = new PostgresOutboxRepository(database);
    outboxService = new PostgresOutboxService(database);
    deadLetterRepository = new PostgresDeadLetterRepository(database);
    const project = createProject({ slug: "dead-letter-intake" });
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
    messageBus = await RabbitMqMessageBus.connect({
      url: rabbitMq.connectionString,
      requeueDelayMs: REQUEUE_DELAY_MS,
    });
    const queueLookup = createQueueLookup(queueRepository);
    await messageBus.consumeDeadLetters(async (delivery) => {
      if (failuresBeforeSuccess > 0) {
        failuresBeforeSuccess -= 1;
        throw new Error("Intake failed on purpose");
      }

      await handleDeadLetter({
        deadLetterRepository,
        outboxService,
        executionRepository,
        jobRepository,
        jobEventRepository,
        queueLookup,
        delivery,
      });
    });
    observer = await connect(rabbitMq.connectionString);
    channel = await observer.createConfirmChannel();
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await observer?.close();
    await messageBus?.close();
    await database?.end();
    await Promise.all([postgres?.stop(), rabbitMq?.stop()]);
  }, TEST_TIMEOUT);

  const dispatchNewJob = async (): Promise<Readonly<{ job: Job; executionId: string; request: Buffer }>> => {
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

    const { rows } = await database!.query<{ payload: unknown }>(
      "SELECT payload FROM events_outbox WHERE aggregate_id = $1 AND event_type = 'execution.requested'",
      [dispatched.executionId],
    );

    return { job, executionId: dispatched.executionId, request: Buffer.from(JSON.stringify(rows[0]?.payload)) };
  };

  const deadLetter = async (content: Buffer, reason: DeadLetterReason, messageType = "execution.requested") => {
    channel.publish(DEAD_LETTER_EXCHANGE, `project.${queue.projectId}.queue.default`, content, {
      contentType: "application/json",
      persistent: true,
      type: messageType,
      headers: createDeadLetterHeaders(reason, WORK_QUEUE, new Date()),
    });
    await channel.waitForConfirms();
  };

  const storedFor = (messageId: string) => waitFor(async () => {
    const stored = await deadLetterRepository.listRecent(200);

    return stored.find((entry) => entry.messageId === messageId);
  });

  const eventTypesOf = async (jobId: string): Promise<readonly string[]> => {
    const { rows } = await database!.query<{ type: string }>(
      "SELECT type FROM job_events WHERE job_id = $1 ORDER BY occurred_at, type",
      [jobId],
    );

    return rows.map(({ type }) => type);
  };

  it("fails a dispatched execution whose request a worker could not read", async () => {
    const { job, executionId, request } = await dispatchNewJob();

    await deadLetter(request, DeadLetterReason.INVALID_MESSAGE);

    await expect(storedFor(executionId)).resolves.toMatchObject({
      messageType: "execution.requested",
      reason: DeadLetterReason.INVALID_MESSAGE,
      sourceQueue: WORK_QUEUE,
      routingKey: `project.${queue.projectId}.queue.default`,
      bodyTruncated: false,
    });
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({ status: JobStatus.DEAD });
    await expect(executionRepository.findById(executionId)).resolves.toMatchObject({
      status: ExecutionStatus.FAILED,
      workerId: null,
      startedAt: null,
      error: { type: UNDELIVERABLE_EXECUTION_ERROR_TYPE, retryable: false },
    });
    await expect(eventTypesOf(job.id)).resolves.toEqual([
      JobEventType.JOB_QUEUED,
      JobEventType.EXECUTION_FAILED,
      JobEventType.JOB_DEAD,
    ]);
  }, TEST_TIMEOUT);

  it("records a request rejected for another reason and leaves the job to redelivery", async () => {
    const { job, executionId, request } = await dispatchNewJob();

    await deadLetter(request, DeadLetterReason.REJECTED_BY_CONSUMER);

    await expect(storedFor(executionId)).resolves.toMatchObject({ reason: DeadLetterReason.REJECTED_BY_CONSUMER });
    await expect(jobRepository.findById(job.projectId, job.id)).resolves.toMatchObject({ status: JobStatus.QUEUED });
    await expect(executionRepository.findById(executionId)).resolves.toMatchObject({
      status: ExecutionStatus.DISPATCHED,
    });
  }, TEST_TIMEOUT);

  it("keeps a message when the first attempt to store it fails", async () => {
    failuresBeforeSuccess = 1;

    await deadLetter(Buffer.from(JSON.stringify({ messageId: "msg_retried" })), DeadLetterReason.INVALID_MESSAGE, "test.message");

    await expect(storedFor("msg_retried")).resolves.toMatchObject({ messageType: "test.message" });
    expect(failuresBeforeSuccess).toBe(0);
  }, TEST_TIMEOUT);

  it("counts stored messages by reason, lists them to the admin only and trims them", async () => {
    const app = buildApp({
      projectRepository: new PostgresProjectRepository(database!),
      queueRepository,
      jobRepository,
      deadLetterRepository,
      auth: { adminToken: ADMIN_TOKEN, findProjectIdByApiKey: async () => queue.projectId },
    });

    try {
      const state = await new PostgresPlatformStateReader(database!).read(new Date());
      const listed = await app.inject({
        method: "GET",
        url: "/api/v1/dead-letters?limit=2",
        headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      });
      const asProject = await app.inject({
        method: "GET",
        url: "/api/v1/dead-letters",
        headers: { authorization: "Bearer rk_some-project-key" },
      });

      expect(state.deadLetters).toEqual(expect.arrayContaining([
        { reason: DeadLetterReason.INVALID_MESSAGE, count: 2 },
        { reason: DeadLetterReason.REJECTED_BY_CONSUMER, count: 1 },
      ]));
      expect(listed.statusCode).toBe(200);
      expect(listed.json<{ deadLetters: readonly { messageId: string }[] }>().deadLetters).toHaveLength(2);
      expect(listed.json<{ deadLetters: readonly { messageId: string }[] }>().deadLetters[0]?.messageId)
        .toBe("msg_retried");
      expect(asProject.statusCode).toBe(403);
      await expect(deadLetterRepository.deleteReceivedBefore(new Date(Date.now() - 60_000), 100)).resolves.toBe(0);
      await expect(deadLetterRepository.deleteReceivedBefore(new Date(Date.now() + 60_000), 100)).resolves.toBe(3);
      await expect(deadLetterRepository.listRecent(10)).resolves.toEqual([]);
    } finally {
      await app.close();
    }
  }, TEST_TIMEOUT);
});
