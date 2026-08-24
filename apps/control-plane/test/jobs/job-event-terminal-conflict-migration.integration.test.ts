import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { executionsMigration } from "../../src/executions/infrastructure/executions-migration.js";
import { createJob } from "../../src/jobs/domain/job.js";
import { createJobEvent, JobEventType } from "../../src/jobs/domain/job-event.js";
import {
  JOB_EVENTS_TERMINAL_CONFLICT_CHECK_CONSTRAINT,
  jobEventTerminalConflictMigration,
} from "../../src/jobs/infrastructure/job-event-terminal-conflict-migration.js";
import { jobEventTerminalConflictValidationMigration } from "../../src/jobs/infrastructure/job-event-terminal-conflict-validation-migration.js";
import { jobEventsMigration } from "../../src/jobs/infrastructure/job-events-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { PostgresJobEventRepository } from "../../src/jobs/infrastructure/postgres-job-event-repository.js";
import { PostgresJobRepository } from "../../src/jobs/infrastructure/postgres-job-repository.js";
import { createProject } from "../../src/projects/domain/project.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { queuesMigration } from "../../src/queues/infrastructure/queues-migration.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";

const TEST_TIMEOUT = 120_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("job event terminal conflict migrations", () => {
  let database: Database;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>>;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [
      projectsMigration,
      queuesMigration,
      jobsMigration,
      jobRetryLifecycleMigration,
      executionsMigration,
      jobEventsMigration,
    ]);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database.end();
    await postgres.stop();
  }, TEST_TIMEOUT);

  const isConstraintValidated = async (): Promise<boolean | undefined> => {
    const { rows } = await database.query<Readonly<{ convalidated: boolean }>>(
      "SELECT convalidated FROM pg_constraint WHERE conname = $1",
      [JOB_EVENTS_TERMINAL_CONFLICT_CHECK_CONSTRAINT],
    );
    return rows[0]?.convalidated;
  };

  it("accepts terminal conflicts before validating the replacement constraint", async () => {
    await migrate(database, [jobEventTerminalConflictMigration]);

    expect(await isConstraintValidated()).toBe(false);
    await expect(database.query(
      "SELECT 1 FROM pg_constraint WHERE conname = 'job_events_type_check'",
    )).resolves.toMatchObject({ rowCount: 0 });

    const projectRepository = new PostgresProjectRepository(database);
    const queueRepository = new PostgresQueueRepository(database);
    const jobRepository = new PostgresJobRepository(database);
    const jobEventRepository = new PostgresJobEventRepository(database);
    const project = createProject({ slug: "job-event-terminal-conflict-migration" });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = createJob({ projectId: project.id, queueId: queue.id, payload: {} });
    const event = createJobEvent({
      projectId: project.id,
      jobId: job.id,
      type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
      metadata: {
        currentStatus: "succeeded",
        requestedStatus: "cancelled",
        messageId: "msg_terminal_conflict_migration",
      },
    });
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await jobEventRepository.create(event);
    await expect(database.query(
      "UPDATE job_events SET type = 'INVALID' WHERE id = $1",
      [event.id],
    )).rejects.toThrow();

    await migrate(database, [jobEventTerminalConflictValidationMigration]);

    expect(await isConstraintValidated()).toBe(true);
    await expect(jobEventRepository.listByJob(project.id, job.id)).resolves.toEqual([event]);
  }, TEST_TIMEOUT);
});
