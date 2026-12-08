import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { connect, type Channel, type ChannelModel } from "amqplib";
import {
  DEAD_LETTER_QUEUE,
  DeadLetterHeader,
  DeadLetterReason,
  workerRegisteredPayloadSchema,
  workerRegisteredSchema,
  type WorkerRegisteredMessage,
} from "@jobs-architecture/protocol";
import { createTestPostgres, createTestRabbitMq, isDockerAvailable } from "@jobs-architecture/testing";
import { RabbitMqWorkerTransport } from "../../../../packages/worker/src/transport.js";
import { buildApp } from "../../src/app.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { controlPlaneMigrations } from "../../src/migrations.js";
import { createProjectLookup } from "../../src/projects/application/project-lookup.js";
import { createProject } from "../../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { processInboxMessage } from "../../src/shared/inbox/process-inbox-message.js";
import { RabbitMqMessageBus } from "../../src/shared/messaging/rabbitmq-message-bus.js";
import { createWorkerMessageAuthenticator } from "../../src/workers/application/authenticate-worker-message.js";
import { handleWorkerRegistered } from "../../src/workers/application/handle-worker-registered.js";
import { PostgresWorkerKeyRepository } from "../../src/workers/infrastructure/postgres-worker-key-repository.js";
import { PostgresWorkerRepository } from "../../src/workers/infrastructure/postgres-worker-repository.js";

const TEST_TIMEOUT = 120_000;
const WAIT_TIMEOUT_MS = 10_000;
const WAIT_INTERVAL_MS = 50;
const SIGNING_SECRET = "test-worker-key-secret-0123456789abcdef";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type IssuedKey = Readonly<{ workerKey: string; version: number }>;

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

describeDocker("worker message signatures", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let rabbitMq: Awaited<ReturnType<typeof createTestRabbitMq>> | undefined;
  let messageBus: RabbitMqMessageBus | undefined;
  let observer: ChannelModel | undefined;
  let channel: Channel;
  let app: ReturnType<typeof buildApp>;
  let workerRepository: PostgresWorkerRepository;
  let signedProjectId: string;
  let openProjectId: string;
  let firstKey: string;
  const transports: RabbitMqWorkerTransport[] = [];

  beforeAll(async () => {
    [postgres, rabbitMq] = await Promise.all([createTestPostgres(), createTestRabbitMq()]);
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, controlPlaneMigrations);
    const projectRepository = new PostgresProjectRepository(database);
    const projectLookup = createProjectLookup(projectRepository);
    const workerKeyRepository = new PostgresWorkerKeyRepository(database);
    workerRepository = new PostgresWorkerRepository(database);
    const signedProject = createProject({ slug: "signed-workers" });
    const openProject = createProject({ slug: "open-workers" });
    signedProjectId = signedProject.id;
    openProjectId = openProject.id;
    await projectRepository.create(signedProject);
    await projectRepository.create(openProject);
    app = buildApp({
      projectRepository,
      queueRepository: new PostgresQueueRepository(database),
      jobRepository: new PostgresJobRepository(database),
      workerKeys: { signingSecret: SIGNING_SECRET, workerKeyRepository },
    });
    messageBus = await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString });
    const authenticator = createWorkerMessageAuthenticator({
      signingSecret: SIGNING_SECRET,
      workerKeyRepository,
      belongsToAnotherProject: async () => false,
    });
    const activeDatabase = database;
    await messageBus.subscribe({
      queueName: "control-plane.worker-registrations",
      routingKey: "project.*.worker.registered",
      authenticate: authenticator.workerIdentity,
      parsePayload: (payload) => workerRegisteredPayloadSchema.parse(payload),
      onMessage: async (message, acknowledgement) => {
        const parsedMessage = workerRegisteredSchema.parse(message);
        await processInboxMessage({
          database: activeDatabase,
          messageId: parsedMessage.messageId,
          messageType: parsedMessage.messageType,
          handler: (transaction) => handleWorkerRegistered({
            projectLookup,
            workerRepository,
            message: parsedMessage,
            database: transaction,
          }),
        });
        acknowledgement.ack();
      },
    });
    observer = await connect(rabbitMq.connectionString);
    channel = await observer.createChannel();
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await Promise.all(transports.map((transport) => transport.close()));
    await app?.close();
    await observer?.close();
    await messageBus?.close();
    await database?.end();
    await Promise.all([postgres?.stop(), rabbitMq?.stop()]);
  }, TEST_TIMEOUT);

  const issueKey = async (projectId: string): Promise<IssuedKey> => {
    const response = await app.inject({ method: "POST", url: `/api/v1/projects/${projectId}/worker-key` });

    expect(response.statusCode).toBe(201);

    return response.json<IssuedKey>();
  };

  const register = async (
    projectId: string,
    workerKey: string | undefined,
    correlationId = projectId,
  ): Promise<string> => {
    const transport = new RabbitMqWorkerTransport({
      url: rabbitMq!.connectionString,
      ...(workerKey === undefined ? {} : { workerKey }),
    });
    transports.push(transport);
    await transport.connect();
    const workerId = `wrk_${randomUUID()}`;
    const message: WorkerRegisteredMessage = {
      messageId: randomUUID(),
      messageType: "worker.registered",
      version: 1,
      occurredAt: new Date().toISOString(),
      correlationId,
      payload: { workerId, name: "signed-worker", queues: ["default"], capabilities: [], runtimeVersion: "v24.0.0" },
    };

    await transport.publish(`project.${projectId}.worker.registered`, message);

    return workerId;
  };

  const registered = (projectId: string, workerId: string) =>
    waitFor(async () => await workerRepository.findById(projectId, workerId));

  const unauthenticatedDeadLetter = () => waitFor(async () => {
    const deadLetter = await channel.get(DEAD_LETTER_QUEUE, { noAck: true });

    return deadLetter === false ? undefined : deadLetter;
  });

  it("accepts unsigned workers until the project issues a key", async () => {
    const status = await app.inject({ method: "GET", url: `/api/v1/projects/${signedProjectId}/worker-key` });

    expect(status.json()).toEqual({ configured: true, required: false, version: 0 });
    await expect(registered(signedProjectId, await register(signedProjectId, undefined))).resolves.toBeDefined();
  }, TEST_TIMEOUT);

  it("accepts the project's key and dead-letters unsigned, foreign and misrouted registrations", async () => {
    const issued = await issueKey(signedProjectId);
    const foreignKey = await issueKey(openProjectId);
    const status = await app.inject({ method: "GET", url: `/api/v1/projects/${signedProjectId}/worker-key` });

    firstKey = issued.workerKey;
    expect(issued).toMatchObject({ version: 1, workerKey: expect.stringMatching(/^wk_/) });
    expect(status.json()).toEqual({ configured: true, required: true, version: 1 });
    await expect(registered(signedProjectId, await register(signedProjectId, issued.workerKey))).resolves.toBeDefined();

    const rejected = [
      await register(signedProjectId, undefined),
      await register(signedProjectId, foreignKey.workerKey),
      await register(signedProjectId, issued.workerKey, openProjectId),
    ];

    for (let index = 0; index < rejected.length; index += 1) {
      const deadLetter = await unauthenticatedDeadLetter();
      expect(deadLetter.properties.headers?.[DeadLetterHeader.REASON]).toBe(DeadLetterReason.UNAUTHENTICATED);
    }
    for (const workerId of rejected) {
      await expect(workerRepository.findById(signedProjectId, workerId)).resolves.toBeUndefined();
    }
  }, TEST_TIMEOUT);

  it("keeps the previous key valid through one rotation and retires it on the next", async () => {
    const second = await issueKey(signedProjectId);

    expect(second.version).toBe(2);
    await expect(registered(signedProjectId, await register(signedProjectId, firstKey))).resolves.toBeDefined();

    const third = await issueKey(signedProjectId);
    const retiredWorker = await register(signedProjectId, firstKey);
    const deadLetter = await unauthenticatedDeadLetter();

    expect(third.version).toBe(3);
    expect(deadLetter.properties.headers?.[DeadLetterHeader.REASON]).toBe(DeadLetterReason.UNAUTHENTICATED);
    await expect(workerRepository.findById(signedProjectId, retiredWorker)).resolves.toBeUndefined();
    await expect(registered(signedProjectId, await register(signedProjectId, second.workerKey))).resolves.toBeDefined();
    await expect(registered(signedProjectId, await register(signedProjectId, third.workerKey))).resolves.toBeDefined();
  }, TEST_TIMEOUT);

  it("refuses to issue keys when the control plane has no signing secret", async () => {
    const unconfigured = buildApp({
      projectRepository: new PostgresProjectRepository(database!),
      queueRepository: new PostgresQueueRepository(database!),
      jobRepository: new PostgresJobRepository(database!),
      workerKeys: { signingSecret: undefined, workerKeyRepository: new PostgresWorkerKeyRepository(database!) },
    });

    try {
      const issued = await unconfigured.inject({ method: "POST", url: `/api/v1/projects/${openProjectId}/worker-key` });
      const status = await unconfigured.inject({ method: "GET", url: `/api/v1/projects/${openProjectId}/worker-key` });

      expect(issued.statusCode).toBe(409);
      expect(issued.json()).toMatchObject({ error: { code: "WORKER_SIGNING_NOT_CONFIGURED" } });
      expect(status.json()).toMatchObject({ configured: false, required: false });
    } finally {
      await unconfigured.close();
    }
  }, TEST_TIMEOUT);
});
