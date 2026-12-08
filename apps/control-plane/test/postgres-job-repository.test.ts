import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { createJob } from "../src/jobs/domain/job.js";
import { PostgresJobRepository } from "../src/jobs/infrastructure/postgres-job-repository.js";
import { idempotencyMigration } from "../src/jobs/infrastructure/idempotency-migration.js";
import { jobsMigration } from "../src/jobs/infrastructure/jobs-migration.js";
import { jobRetryLifecycleMigration } from "../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobCancellationMigration } from "../src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { JobStatus } from "../src/jobs/domain/job-status.js";
import { createProject } from "../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "../src/projects/infrastructure/projects-migration.js";
import { createQueue } from "../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../src/queues/infrastructure/postgres-queue-repository.js";
import { queuesMigration } from "../src/queues/infrastructure/queues-migration.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import { scheduledJobsDueIndexMigration } from "../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";
import type { Database } from "../src/shared/database/types.js";

const TEST_TIMEOUT = 120_000;

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("PostgresJobRepository", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository | undefined;
  let queueRepository: PostgresQueueRepository | undefined;
  let jobRepository: PostgresJobRepository | undefined;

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
      idempotencyMigration,
    ]);
    projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    jobRepository = new PostgresJobRepository(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("stores a job and scopes lookup to its project", async () => {
    if (!projectRepository || !queueRepository || !jobRepository) {
      throw new Error("Job repository was not initialized");
    }

    const project = createProject({ slug: "control-plane" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = createJob({
      projectId: project.id,
      queueId: queue.id,
      payload: { recipient: "ada@example.com" },
      scheduledAt: new Date("2030-01-01T00:00:00.000Z"),
    });

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);

    await expect(jobRepository.findById(project.id, job.id)).resolves.toEqual(job);
    await expect(jobRepository.findById("prj_550e8400-e29b-41d4-a716-446655440000", job.id)).resolves.toBeUndefined();
  });

  it("creates one job when the same idempotency key is submitted concurrently", async () => {
    if (!database || !projectRepository || !queueRepository || !jobRepository) {
      throw new Error("Job repository was not initialized");
    }

    const project = createProject({ slug: "idempotency" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const firstJob = createJob({ projectId: project.id, queueId: queue.id, payload: { recipient: "ada@example.com" } });
    const secondJob = createJob({ projectId: project.id, queueId: queue.id, payload: { recipient: "ada@example.com" } });
    const idempotency = {
      projectId: project.id,
      key: "email-ada-1",
      requestHash: "same-request",
      createdAt: firstJob.createdAt,
    };

    await projectRepository.create(project);
    await queueRepository.create(queue);
    const submissions = await Promise.all([
      jobRepository.createIdempotently(firstJob, idempotency),
      jobRepository.createIdempotently(secondJob, idempotency),
    ]);
    const { rows } = await database.query<{ count: string }>(
      "SELECT COUNT(*)::text AS count FROM jobs_jobs WHERE project_id = $1",
      [project.id],
    );

    expect(submissions).toEqual([
      { ok: true, job: expect.any(Object), created: expect.any(Boolean) },
      { ok: true, job: expect.any(Object), created: expect.any(Boolean) },
    ]);
    expect(submissions.flatMap((submission) => (submission.ok ? [submission.created] : [])).sort()).toEqual([
      false,
      true,
    ]);
    expect(new Set(submissions.flatMap((submission) => (submission.ok ? [submission.job.id] : []))).size).toBe(1);
    expect(rows).toEqual([{ count: "1" }]);
  });

  it("persists the retry lifecycle", async () => {
    if (!projectRepository || !queueRepository || !jobRepository) {
      throw new Error("Job repository was not initialized");
    }

    const project = createProject({ slug: "retry-lifecycle" });
    const queue = createQueue({
      projectId: project.id,
      name: "retry-lifecycle",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 5_000 },
      enabled: true,
    });
    const job = createJob({ projectId: project.id, queueId: queue.id, payload: {} });
    const retryingJob = {
      ...job,
      status: JobStatus.RETRYING,
      nextAttemptAt: "2026-08-20T12:00:05.000Z",
    } as const;

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await jobRepository.save(retryingJob);

    await expect(jobRepository.findById(project.id, job.id)).resolves.toEqual(retryingJob);
  });
});
