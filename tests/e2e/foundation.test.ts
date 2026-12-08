import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "../../packages/testing/src/index.js";
import { buildApp } from "../../apps/control-plane/src/app.js";
import { PostgresJobRepository } from "../../apps/control-plane/src/jobs/infrastructure/postgres-job-repository.js";
import { idempotencyMigration } from "../../apps/control-plane/src/jobs/infrastructure/idempotency-migration.js";
import { jobsMigration } from "../../apps/control-plane/src/jobs/infrastructure/jobs-migration.js";
import { jobRetryLifecycleMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-retry-lifecycle-migration.js";
import { jobCancellationMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-cancellation-migration.js";
import { jobCancellationValidationMigration } from "../../apps/control-plane/src/jobs/infrastructure/job-cancellation-validation-migration.js";
import { PostgresProjectRepository } from "../../apps/control-plane/src/projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "../../apps/control-plane/src/projects/infrastructure/projects-migration.js";
import { PostgresQueueRepository } from "../../apps/control-plane/src/queues/infrastructure/postgres-queue-repository.js";
import { queuesMigration } from "../../apps/control-plane/src/queues/infrastructure/queues-migration.js";
import { createDatabase } from "../../apps/control-plane/src/shared/database/factory.js";
import { migrate } from "../../apps/control-plane/src/shared/database/migrate.js";
import type { Database } from "../../apps/control-plane/src/shared/database/types.js";
import { scheduledJobsDueIndexMigration } from "../../apps/control-plane/src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";

const TEST_TIMEOUT = 120_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("Control Plane foundation (requires Docker: PostgreSQL)", () => {
  let app: ReturnType<typeof buildApp> | undefined;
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
    app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionCoordinator: {
        dispatchJob: async (job) => ({
          ok: true,
          executionId: "exe_foundation",
          job,
        }),
      },
    });
    await app.ready();
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await app?.close();
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("persists a project queue and pending job through the HTTP API", async () => {
    if (!app || !projectRepository || !queueRepository || !jobRepository) {
      throw new Error("Control Plane fixture was not initialized");
    }

    const projectResponse = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      payload: { slug: "foundation" },
    });
    const project = projectResponse.json<{ id: string }>();
    const otherProjectResponse = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      payload: { slug: "foundation-other" },
    });
    const otherProject = otherProjectResponse.json<{ id: string }>();

    expect(projectResponse.statusCode).toBe(201);
    expect(otherProjectResponse.statusCode).toBe(201);
    await expect(projectRepository.findById(project.id)).resolves.toMatchObject({ id: project.id, slug: "foundation" });

    const queueResponse = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/queues`,
      payload: {
        name: "emails",
        concurrency: 10,
        maxAttempts: 3,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      },
    });
    const queue = queueResponse.json<{ id: string; projectId: string }>();

    expect(queueResponse.statusCode).toBe(201);
    expect(queue.projectId).toBe(project.id);
    await expect(queueRepository.findByIdAndProjectId(queue.id, project.id)).resolves.toMatchObject({
      id: queue.id,
      projectId: project.id,
    });

    const request = {
      method: "POST" as const,
      url: `/api/v1/projects/${project.id}/jobs`,
      headers: { "idempotency-key": "foundation-email-1" },
      payload: { type: "email.send", queue: "emails", payload: { recipient: "ada@example.com" } },
    };
    const created = await app.inject(request);
    const repeated = await app.inject(request);
    const job = created.json<{ id: string; status: string; queue: string }>();

    expect(created.statusCode).toBe(201);
    expect(job).toMatchObject({ id: expect.stringMatching(/^job_/), status: "pending", queue: "emails" });
    expect(repeated.statusCode).toBe(201);
    expect(repeated.json()).toEqual(created.json());
    await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({
      id: job.id,
      projectId: project.id,
      queueId: queue.id,
      status: "pending",
    });

    const found = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/jobs/${job.id}` });
    const crossProject = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${otherProject.id}/jobs/${job.id}`,
    });

    expect(found.statusCode).toBe(200);
    expect(found.json()).toMatchObject({
      ...created.json(),
      maxAttempts: 3,
      nextAttemptAt: null,
    });
    expect(crossProject.statusCode).toBe(404);
  });
});
