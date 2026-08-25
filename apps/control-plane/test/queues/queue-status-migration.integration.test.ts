import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { createDatabase } from "../../src/shared/database/factory.js";
import { migrate } from "../../src/shared/database/migrate.js";
import type { Database } from "../../src/shared/database/types.js";
import { createProject } from "../../src/projects/domain/project.js";
import { projectsMigration } from "../../src/projects/infrastructure/projects-migration.js";
import { PostgresProjectRepository } from "../../src/projects/infrastructure/postgres-project-repository.js";
import { QueueStatus } from "../../src/queues/domain/queue-status.js";
import { PostgresQueueRepository } from "../../src/queues/infrastructure/postgres-queue-repository.js";
import { queueStatusMigration } from "../../src/queues/infrastructure/queue-status-migration.js";
import { queueStatusValidationMigration } from "../../src/queues/infrastructure/queue-status-validation-migration.js";

const TEST_TIMEOUT = 120_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("queue status migration", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [projectsMigration]);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("migrates legacy enabled rows to one authoritative status", async () => {
    if (!database) {
      throw new Error("Queue migration database was not initialized");
    }

    const project = createProject({ slug: "legacy-queue-status" });
    await new PostgresProjectRepository(database).create(project);
    await database.query(`
      CREATE TABLE queues_queues (
        id text PRIMARY KEY,
        project_id text NOT NULL REFERENCES projects_projects(id),
        name text NOT NULL,
        concurrency integer NOT NULL,
        max_attempts integer NOT NULL,
        timeout_ms integer NOT NULL,
        retry_strategy text NOT NULL,
        retry_base_delay_ms integer NOT NULL,
        enabled boolean NOT NULL,
        created_at timestamptz NOT NULL,
        UNIQUE (project_id, name)
      )
    `);
    const queueId = "que_550e8400-e29b-41d4-a716-446655440000";
    await database.query(
      `INSERT INTO queues_queues (
        id, project_id, name, concurrency, max_attempts, timeout_ms, retry_strategy,
        retry_base_delay_ms, enabled, created_at
      ) VALUES ($1, $2, 'default', 1, 3, 30000, 'fixed', 1000, false, now())`,
      [queueId, project.id],
    );

    await migrate(database, [queueStatusMigration, queueStatusValidationMigration]);

    await expect(new PostgresQueueRepository(database).findByIdAndProjectId(queueId, project.id)).resolves.toMatchObject({
      status: QueueStatus.PAUSED,
      enabled: false,
    });
    const column = await database.query<{ is_generated: string }>(
      `SELECT is_generated FROM information_schema.columns
      WHERE table_schema = current_schema() AND table_name = 'queues_queues' AND column_name = 'enabled'`,
    );
    expect(column.rows).toEqual([{ is_generated: "ALWAYS" }]);
  }, TEST_TIMEOUT);
});
