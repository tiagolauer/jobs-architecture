import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, createTestRabbitMq, isDockerAvailable } from "@jobs-architecture/testing";
import type { Database } from "../src/shared/database/types.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import { projectsMigration } from "../src/projects/infrastructure/projects-migration.js";
import { createProject } from "../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { eventsOutboxMigration } from "../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { createOutboxEvent } from "../src/shared/outbox/domain/outbox-event.js";
import { OutboxPublisher } from "../src/shared/outbox/application/outbox-publisher.js";
import { RabbitMqMessageBus } from "../src/shared/messaging/rabbitmq-message-bus.js";

const TEST_TIMEOUT = 120_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type OutboxRow = Readonly<{
  published_at: Date | null;
  publish_attempts: number;
  last_error: string | null;
}>;

describeDocker("OutboxPublisher integration", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let rabbitMq: Awaited<ReturnType<typeof createTestRabbitMq>> | undefined;
  let messageBus: RabbitMqMessageBus | undefined;
  let outboxRepository: PostgresOutboxRepository | undefined;
  let projectId: string | undefined;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [projectsMigration, eventsOutboxMigration]);
    const projectRepository = new PostgresProjectRepository(database);
    const project = createProject({ slug: "outbox-publisher" });
    await projectRepository.create(project);
    projectId = project.id;
    outboxRepository = new PostgresOutboxRepository(database);
    rabbitMq = await createTestRabbitMq();
    messageBus = await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString });
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await messageBus?.close();
    await rabbitMq?.stop();
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("claims one event across concurrent publishers and marks it after confirmation", async () => {
    if (!outboxRepository || !projectId || !rabbitMq || !database) {
      throw new Error("OutboxPublisher integration dependencies were not initialized");
    }

    const event = createOutboxEvent({
      eventType: "execution.requested",
      aggregateType: "execution",
      aggregateId: "exe_concurrent",
      projectId,
      payload: {
        messageId: "exe_concurrent",
        messageType: "execution.requested",
        version: 1,
        occurredAt: "2026-08-20T12:00:00.000Z",
        correlationId: "job_concurrent",
        payload: {
          executionId: "exe_concurrent",
          jobId: "job_concurrent",
          jobType: "email.send",
          queue: "emails",
          attempt: 1,
          timeoutMs: 30_000,
          leaseId: "lease_concurrent",
          fencingToken: 1,
          payload: { recipient: "ada@example.com" },
        },
      },
    });
    await outboxRepository.create(event);
    const consumer = await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString });
    const publisherA = new OutboxPublisher(outboxRepository, await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString }));
    const publisherB = new OutboxPublisher(outboxRepository, await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString }));
    let resolveMessage: (() => void) | undefined;
    const received = new Promise<void>((resolve) => {
      resolveMessage = resolve;
    });
    const unsubscribe = await consumer.subscribe({
      queueName: `outbox-publisher-${event.id}`,
      routingKey: `project.${projectId}.queue.emails`,
      parsePayload: (payload) => payload,
      onMessage: async (_message, acknowledgement) => {
        acknowledgement.ack();
        resolveMessage?.();
      },
    });

    const results = await Promise.all([publisherA.publishBatch(), publisherB.publishBatch()]);
    await received;
    const { rows } = await database.query<OutboxRow>(
      "SELECT published_at, publish_attempts, last_error FROM events_outbox WHERE id = $1",
      [event.id],
    );

    expect(results).toEqual(expect.arrayContaining([
      expect.objectContaining({ claimed: 1, published: 1, failed: 0 }),
      expect.objectContaining({ claimed: 0, published: 0, failed: 0 }),
    ]));
    expect(rows).toEqual([{ published_at: expect.any(Date), publish_attempts: 0, last_error: null }]);

    await unsubscribe();
    await publisherA.stop();
    await publisherB.stop();
    await consumer.close();
  }, TEST_TIMEOUT);

  it("keeps failed events pending while RabbitMQ is down and publishes after restoration", async () => {
    if (!outboxRepository || !projectId || !rabbitMq || !messageBus || !database) {
      throw new Error("OutboxPublisher integration dependencies were not initialized");
    }

    const event = createOutboxEvent({
      eventType: "execution.requested",
      aggregateType: "execution",
      aggregateId: "exe_outage",
      projectId,
      payload: {
        messageId: "exe_outage",
        messageType: "execution.requested",
        version: 1,
        occurredAt: "2026-08-20T12:00:00.000Z",
        correlationId: "job_outage",
        payload: {
          executionId: "exe_outage",
          jobId: "job_outage",
          jobType: "email.send",
          queue: "emails",
          attempt: 1,
          timeoutMs: 30_000,
          leaseId: "lease_outage",
          fencingToken: 1,
          payload: { recipient: "ada@example.com" },
        },
      },
    });
    await outboxRepository.create(event);
    await rabbitMq.stop();

    await expect(new OutboxPublisher(outboxRepository, messageBus).publishBatch()).resolves.toEqual({
      claimed: 1,
      published: 0,
      failed: 1,
    });
    const failed = await database.query<OutboxRow>(
      "SELECT published_at, publish_attempts, last_error FROM events_outbox WHERE id = $1",
      [event.id],
    );
    expect(failed.rows).toEqual([
      { published_at: null, publish_attempts: 1, last_error: expect.any(String) },
    ]);

    rabbitMq = await createTestRabbitMq();
    messageBus = await RabbitMqMessageBus.connect({ url: rabbitMq.connectionString });
    const publisher = new OutboxPublisher(outboxRepository, messageBus);

    await expect(publisher.publishBatch()).resolves.toEqual({ claimed: 1, published: 1, failed: 0 });
    const restored = await database.query<OutboxRow>(
      "SELECT published_at, publish_attempts, last_error FROM events_outbox WHERE id = $1",
      [event.id],
    );
    expect(restored.rows).toEqual([
      { published_at: expect.any(Date), publish_attempts: 1, last_error: null },
    ]);
  }, TEST_TIMEOUT);
});
