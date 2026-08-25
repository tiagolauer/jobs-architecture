import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres } from "@jobs-architecture/testing";
import type { Database } from "../src/shared/database/types.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import { createProject } from "../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "../src/projects/infrastructure/projects-migration.js";
import { createQueue } from "../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../src/queues/infrastructure/postgres-queue-repository.js";
import { queuesMigration } from "../src/queues/infrastructure/queues-migration.js";
import { queueStatusMigration } from "../src/queues/infrastructure/queue-status-migration.js";
import { queueStatusValidationMigration } from "../src/queues/infrastructure/queue-status-validation-migration.js";
import { QueueStatus } from "../src/queues/domain/queue-status.js";

const TEST_TIMEOUT = 120_000;

describe("PostgresQueueRepository", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository | undefined;
  let queueRepository: PostgresQueueRepository | undefined;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [projectsMigration, queuesMigration, queueStatusMigration, queueStatusValidationMigration]);
    projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("stores a queue under its project", async () => {
    if (!projectRepository || !queueRepository) {
      throw new Error("Queue repository was not initialized");
    }

    const project = createProject({ slug: "control-plane" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 4,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "exponential", baseDelayMs: 1_000 },
      enabled: true,
    });

    await projectRepository.create(project);
    await expect(queueRepository.create(queue)).resolves.toEqual({ ok: true });
    await expect(queueRepository.findByIdAndProjectId(queue.id, project.id)).resolves.toEqual(queue);

    await expect(queueRepository.setStatus(queue.id, project.id, QueueStatus.PAUSED)).resolves.toMatchObject({
      status: QueueStatus.PAUSED,
      enabled: false,
    });
    await expect(queueRepository.setStatus(queue.id, project.id, QueueStatus.PAUSED)).resolves.toMatchObject({
      status: QueueStatus.PAUSED,
      enabled: false,
    });
  });

  it("enforces unique queue names within a project", async () => {
    if (!projectRepository || !queueRepository) {
      throw new Error("Queue repository was not initialized");
    }

    const project = createProject({ slug: "worker" });
    await projectRepository.create(project);

    await queueRepository.create(
      createQueue({
        projectId: project.id,
        name: "emails",
        concurrency: 1,
        maxAttempts: 1,
        timeoutMs: 1,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      }),
    );

    await expect(
      queueRepository.create(
        createQueue({
          projectId: project.id,
          name: "emails",
          concurrency: 1,
          maxAttempts: 1,
          timeoutMs: 1,
          retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
          enabled: true,
        }),
      ),
    ).resolves.toEqual({ ok: false, error: "QUEUE_NAME_ALREADY_EXISTS" });
  });

  it("allows the same queue name in different projects", async () => {
    if (!projectRepository || !queueRepository) {
      throw new Error("Queue repository was not initialized");
    }

    const project = createProject({ slug: "scheduler" });
    await projectRepository.create(project);

    await expect(
      queueRepository.create(
        createQueue({
          projectId: project.id,
          name: "emails",
          concurrency: 1,
          maxAttempts: 1,
          timeoutMs: 1,
          retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
          enabled: true,
        }),
      ),
    ).resolves.toEqual({ ok: true });
  });
});
