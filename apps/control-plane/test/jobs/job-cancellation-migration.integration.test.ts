import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { createJob } from "../../src/jobs/domain/job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import {
  JOB_CANCELLATION_STATUS_CHECK_CONSTRAINT,
  jobCancellationMigration,
} from "../../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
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

describeDocker("job cancellation migrations", () => {
  let database: Database;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>>;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [projectsMigration, queuesMigration, jobsMigration, jobRetryLifecycleMigration]);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database.end();
    await postgres.stop();
  }, TEST_TIMEOUT);

  const isConstraintValidated = async (): Promise<boolean | undefined> => {
    const { rows } = await database.query<{ convalidated: boolean }>(
      `SELECT convalidated FROM pg_constraint WHERE conname = $1`,
      [JOB_CANCELLATION_STATUS_CHECK_CONSTRAINT],
    );

    return rows[0]?.convalidated;
  };

  it("enforces cancelling before validating the replacement constraint", async () => {
    await migrate(database, [jobCancellationMigration]);

    expect(await isConstraintValidated()).toBe(false);
    await expect(database.query("SELECT 1 FROM pg_constraint WHERE conname = 'jobs_jobs_status_check'"))
      .resolves.toMatchObject({ rowCount: 0 });

    const projectRepository = new PostgresProjectRepository(database);
    const queueRepository = new PostgresQueueRepository(database);
    const jobRepository = new PostgresJobRepository(database);
    const project = createProject({ slug: "cancellation-migration" });
    const queue = createQueue({
      projectId: project.id,
      name: "default",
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
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await expect(database.query("UPDATE jobs_jobs SET status = 'invalid' WHERE id = $1", [job.id])).rejects.toThrow();

    await migrate(database, [jobCancellationValidationMigration]);

    expect(await isConstraintValidated()).toBe(true);
    await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({ status: JobStatus.CANCELLING });
    await expect(database.query("UPDATE jobs_jobs SET status = 'invalid' WHERE id = $1", [job.id])).rejects.toThrow();
  }, TEST_TIMEOUT);
});
