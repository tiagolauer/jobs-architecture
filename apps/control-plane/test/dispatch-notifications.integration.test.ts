import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable, type TestPostgres } from "@jobs-architecture/testing";
import { controlPlaneMigrations } from "../src/migrations.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import { NotificationChannel } from "../src/shared/database/notification-channels.js";
import { PostgresNotificationListener } from "../src/shared/database/postgres-notification-listener.js";
import type { Database } from "../src/shared/database/types.js";

const TEST_TIMEOUT = 120_000;
const POLL_INTERVAL_MS = 20;
const POLL_TIMEOUT_MS = 10_000;
const QUIET_PERIOD_MS = 300;
const PROJECT_ID = "prj_550e8400-e29b-41d4-a716-446655440000";
const QUEUE_ID = "que_550e8400-e29b-41d4-a716-446655440000";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type Counts = Record<NotificationChannel, number>;

const eventually = async (condition: () => boolean, description: string): Promise<void> => {
  const deadline = Date.now() + POLL_TIMEOUT_MS;

  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error(`Timed out waiting for ${description}`);
    }

    await new Promise<void>((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }
};

const quietPeriod = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, QUIET_PERIOD_MS));

describeDocker("dispatch notifications", () => {
  let postgres: TestPostgres | undefined;
  let database: Database | undefined;
  let listener: PostgresNotificationListener | undefined;
  const counts: Counts = {
    [NotificationChannel.OUTBOX_PENDING]: 0,
    [NotificationChannel.DISPATCH_CAPACITY]: 0,
  };
  const snapshot = (): Counts => ({ ...counts });

  const requireDatabase = (): Database => {
    if (!database) {
      throw new Error("Test database was not initialized");
    }

    return database;
  };

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, controlPlaneMigrations);
    await database.query("INSERT INTO projects_projects (id, slug) VALUES ($1, 'notifications')", [PROJECT_ID]);
    await database.query(
      `INSERT INTO queues_queues
        (id, project_id, name, concurrency, max_attempts, timeout_ms, retry_strategy, retry_base_delay_ms, enabled, created_at)
      VALUES ($1, $2, 'default', 1, 1, 30000, 'fixed', 0, true, now())`,
      [QUEUE_ID, PROJECT_ID],
    );
    listener = new PostgresNotificationListener({
      connectionString: postgres.connectionString,
      reconnectDelayMs: 100,
      handlers: {
        [NotificationChannel.OUTBOX_PENDING]: () => {
          counts[NotificationChannel.OUTBOX_PENDING] += 1;
        },
        [NotificationChannel.DISPATCH_CAPACITY]: () => {
          counts[NotificationChannel.DISPATCH_CAPACITY] += 1;
        },
      },
    });
    listener.start();
    await eventually(
      () => counts[NotificationChannel.OUTBOX_PENDING] === 1 && counts[NotificationChannel.DISPATCH_CAPACITY] === 1,
      "the catch-up wake-up after connecting",
    );
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await listener?.close();
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("announces an outbox row only after its transaction commits, and not after a rollback", async () => {
    const client = await requireDatabase().connect();
    const insertOutboxRow = (id: string) => client.query(
      `INSERT INTO events_outbox (id, event_type, aggregate_type, aggregate_id, project_id, payload, created_at)
      VALUES ($1, 'execution.requested', 'execution', $1, $2, '{}', now())`,
      [id, PROJECT_ID],
    );

    try {
      const before = snapshot();
      await client.query("BEGIN");
      await insertOutboxRow("out_rolled_back");
      await client.query("ROLLBACK");
      await quietPeriod();

      expect(snapshot()).toEqual(before);

      await client.query("BEGIN");
      await insertOutboxRow("out_committed_1");
      await insertOutboxRow("out_committed_2");
      await quietPeriod();

      expect(snapshot()).toEqual(before);

      await client.query("COMMIT");
      await eventually(
        () => counts[NotificationChannel.OUTBOX_PENDING] === before[NotificationChannel.OUTBOX_PENDING] + 1,
        "the outbox notification after commit",
      );
    } finally {
      client.release();
    }
  });

  it("announces capacity when a job leaves a slot-holding status or the queue changes, and not otherwise", async () => {
    const db = requireDatabase();
    const insertJob = (id: string, status: string) => db.query(
      `INSERT INTO jobs_jobs (id, project_id, queue_id, type, status, payload, options, created_at)
      VALUES ($1, $2, $3, 'probe', $4, '{}', '{}', now())`,
      [id, PROJECT_ID, QUEUE_ID, status],
    );
    const setStatus = (id: string, status: string) =>
      db.query("UPDATE jobs_jobs SET status = $2 WHERE id = $1", [id, status]);
    const capacity = () => counts[NotificationChannel.DISPATCH_CAPACITY];

    await insertJob("job_probe_1", "queued");
    const start = capacity();

    await setStatus("job_probe_1", "running");
    await quietPeriod();
    expect(capacity()).toBe(start);

    await setStatus("job_probe_1", "succeeded");
    await eventually(() => capacity() === start + 1, "capacity after the job finished");

    await db.query("UPDATE queues_queues SET concurrency = 2 WHERE id = $1", [QUEUE_ID]);
    await eventually(() => capacity() === start + 2, "capacity after the concurrency changed");

    await db.query("UPDATE queues_queues SET max_attempts = 2 WHERE id = $1", [QUEUE_ID]);
    await quietPeriod();
    expect(capacity()).toBe(start + 2);
  });

  it("listens again after its connection is dropped and wakes everything once to catch up", async () => {
    const before = snapshot();

    await postgres?.interruptConnections();
    await postgres?.restoreConnections();
    await eventually(
      () => counts[NotificationChannel.OUTBOX_PENDING] > before[NotificationChannel.OUTBOX_PENDING]
        && counts[NotificationChannel.DISPATCH_CAPACITY] > before[NotificationChannel.DISPATCH_CAPACITY],
      "the catch-up wake-up after reconnecting",
    );
    const afterReconnect = snapshot();
    await requireDatabase().query(
      `INSERT INTO events_outbox (id, event_type, aggregate_type, aggregate_id, project_id, payload, created_at)
      VALUES ('out_after_reconnect', 'execution.requested', 'execution', 'exe_after_reconnect', $1, '{}', now())`,
      [PROJECT_ID],
    );

    await eventually(
      () => counts[NotificationChannel.OUTBOX_PENDING] === afterReconnect[NotificationChannel.OUTBOX_PENDING] + 1,
      "a notification on the new connection",
    );
  });
});
