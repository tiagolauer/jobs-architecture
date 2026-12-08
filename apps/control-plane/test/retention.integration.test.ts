import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { createJobEvent, JobEventType } from "../src/jobs/domain/job-event.js";
import { createJob, type Job } from "../src/jobs/domain/job.js";
import { JobStatus, type JobStatus as JobStatusValue } from "../src/jobs/domain/job-status.js";
import { JOB_EVENTS_TABLE } from "../src/jobs/infrastructure/job-events-migration.js";
import { PostgresJobEventRepository } from "../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../src/jobs/infrastructure/postgres-job-repository.js";
import { controlPlaneMigrations } from "../src/migrations.js";
import { createProject } from "../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { createQueue } from "../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../src/queues/infrastructure/postgres-queue-repository.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import type { Database } from "../src/shared/database/types.js";
import { deleteProcessedInboxMessagesBefore } from "../src/shared/inbox/inbox-retention.js";
import { MESSAGING_INBOX_TABLE } from "../src/shared/inbox/messaging-inbox-migration.js";
import { createOutboxEvent } from "../src/shared/outbox/domain/outbox-event.js";
import { EVENTS_OUTBOX_TABLE } from "../src/shared/outbox/infrastructure/events-outbox-migration.js";
import { PostgresOutboxRepository } from "../src/shared/outbox/infrastructure/postgres-outbox-repository.js";

const TEST_TIMEOUT = 120_000;
const CUTOFF = new Date("2026-12-01T00:00:00.000Z");
const BEFORE_CUTOFF = "2026-11-30T23:59:59.000Z";
const AFTER_CUTOFF = "2026-12-01T00:00:01.000Z";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("retention", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectId: string;
  let queueId: string;
  let jobRepository: PostgresJobRepository;
  let jobEventRepository: PostgresJobEventRepository;
  let outboxRepository: PostgresOutboxRepository;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, controlPlaneMigrations);
    const project = createProject({ slug: "retention" });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 10,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await new PostgresProjectRepository(database).create(project);
    await new PostgresQueueRepository(database).create(queue);
    projectId = project.id;
    queueId = queue.id;
    jobRepository = new PostgresJobRepository(database);
    jobEventRepository = new PostgresJobEventRepository(database);
    outboxRepository = new PostgresOutboxRepository(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createStoredJob = async (status: JobStatusValue): Promise<Job> => {
    const job: Job = { ...createJob({ projectId, queueId, type: "demo.echo", payload: {} }), status };
    await jobRepository.create(job);

    return job;
  };

  it("removes only published outbox events older than the cutoff", async () => {
    const createEvent = (aggregateId: string, publishedAt: string | null) => ({
      ...createOutboxEvent({
        eventType: "execution.requested",
        aggregateType: "execution",
        aggregateId,
        projectId,
        payload: {},
      }),
      createdAt: BEFORE_CUTOFF,
      publishedAt,
    });
    await outboxRepository.create(createEvent("exe_old_published", BEFORE_CUTOFF));
    await outboxRepository.create(createEvent("exe_recent_published", AFTER_CUTOFF));
    await outboxRepository.create(createEvent("exe_old_pending", null));

    await expect(outboxRepository.deletePublishedBefore(CUTOFF, 100)).resolves.toBe(1);
    await expect(outboxRepository.deletePublishedBefore(CUTOFF, 100)).resolves.toBe(0);

    const { rows } = await database!.query<{ aggregate_id: string }>(
      `SELECT aggregate_id FROM ${EVENTS_OUTBOX_TABLE} ORDER BY aggregate_id`,
    );
    expect(rows.map((row) => row.aggregate_id)).toEqual(["exe_old_pending", "exe_recent_published"]);
  }, TEST_TIMEOUT);

  it("removes processed inbox messages older than the cutoff in bounded batches", async () => {
    await database!.query(
      `INSERT INTO ${MESSAGING_INBOX_TABLE} (message_id, message_type, received_at, processed_at) VALUES
        ('old-1', 'execution.started', $1, $1),
        ('old-2', 'execution.started', $1, $1),
        ('recent', 'execution.started', $2, $2),
        ('unprocessed', 'execution.started', $1, NULL)`,
      [BEFORE_CUTOFF, AFTER_CUTOFF],
    );

    await expect(deleteProcessedInboxMessagesBefore(database!, CUTOFF, 1)).resolves.toBe(1);
    await expect(deleteProcessedInboxMessagesBefore(database!, CUTOFF, 1)).resolves.toBe(1);
    await expect(deleteProcessedInboxMessagesBefore(database!, CUTOFF, 1)).resolves.toBe(0);

    const { rows } = await database!.query<{ message_id: string }>(
      `SELECT message_id FROM ${MESSAGING_INBOX_TABLE} ORDER BY message_id`,
    );
    expect(rows.map((row) => row.message_id)).toEqual(["recent", "unprocessed"]);
  }, TEST_TIMEOUT);

  it("removes old events only for jobs that reached a terminal status", async () => {
    const finishedJob = await createStoredJob(JobStatus.SUCCEEDED);
    const activeJob = await createStoredJob(JobStatus.RETRYING);
    const createEvent = async (job: Job, occurredAt: string): Promise<string> => {
      const event = createJobEvent({
        projectId,
        jobId: job.id,
        type: JobEventType.JOB_QUEUED,
        metadata: { attempt: 1 },
        occurredAt,
      });
      await jobEventRepository.create(event);

      return event.id;
    };
    await createEvent(finishedJob, BEFORE_CUTOFF);
    const recentFinishedEvent = await createEvent(finishedJob, AFTER_CUTOFF);
    const oldActiveEvent = await createEvent(activeJob, BEFORE_CUTOFF);

    await expect(jobEventRepository.deleteForFinishedJobsBefore(CUTOFF, 100)).resolves.toBe(1);

    const { rows } = await database!.query<{ id: string }>(`SELECT id FROM ${JOB_EVENTS_TABLE}`);
    expect(rows.map((row) => row.id).sort()).toEqual([recentFinishedEvent, oldActiveEvent].sort());
  }, TEST_TIMEOUT);
});
