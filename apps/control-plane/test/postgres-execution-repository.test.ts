import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { createExecution } from "../src/executions/domain/execution.js";
import { ExecutionStatus } from "../src/executions/domain/execution-status.js";
import { executionsMigration } from "../src/executions/infrastructure/executions-migration.js";
import { executionStartedAtMigration } from "../src/executions/infrastructure/execution-started-at-migration.js";
import { executionCompletionMigration } from "../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../src/executions/infrastructure/execution-reliability-migration.js";
import { PostgresExecutionRepository } from "../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob } from "../src/jobs/domain/job.js";
import { jobsMigration } from "../src/jobs/infrastructure/jobs-migration.js";
import { createProject } from "../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "../src/projects/infrastructure/projects-migration.js";
import { createQueue } from "../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../src/queues/infrastructure/postgres-queue-repository.js";
import { queuesMigration } from "../src/queues/infrastructure/queues-migration.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import type { Database } from "../src/shared/database/types.js";
import { scheduledJobsDueIndexMigration } from "../src/scheduling/infrastructure/scheduled-jobs-due-index-migration.js";

const TEST_TIMEOUT = 120_000;

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("PostgresExecutionRepository", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository | undefined;
  let queueRepository: PostgresQueueRepository | undefined;
  let executionRepository: PostgresExecutionRepository | undefined;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [projectsMigration, queuesMigration, jobsMigration, scheduledJobsDueIndexMigration, executionsMigration, executionStartedAtMigration, executionCompletionMigration, executionFailureMigration, executionReliabilityMigration]);
    projectRepository = new PostgresProjectRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    executionRepository = new PostgresExecutionRepository(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("creates, finds, saves, and lists a job execution", async () => {
    if (!database || !projectRepository || !queueRepository || !executionRepository) {
      throw new Error("Execution repository was not initialized");
    }

    const project = createProject({ slug: "executions" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 1,
      timeoutMs: 1,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const job = createJob({ projectId: project.id, queueId: queue.id, payload: {} });
    const execution = createExecution({ jobId: job.id });
    const failedExecution = {
      ...execution,
      status: ExecutionStatus.FAILED,
      workerId: "wrk_001",
      startedAt: "2026-08-15T12:00:00.000Z",
      finishedAt: "2026-08-15T12:00:01.000Z",
      error: { type: "Error", message: "Delivery failed", retryable: true },
    } as const;

    await projectRepository.create(project);
    await queueRepository.create(queue);
    await database.query(
      `INSERT INTO jobs_jobs (id, project_id, queue_id, type, payload, options, status, scheduled_at, created_at)
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
      [
        job.id,
        job.projectId,
        job.queueId,
        job.type,
        JSON.stringify(job.payload),
        JSON.stringify(job.options),
        job.status,
        job.scheduledAt,
        job.createdAt,
      ],
    );
    await executionRepository.create(execution);

    await expect(executionRepository.findById(execution.id)).resolves.toEqual(execution);
    await executionRepository.save(failedExecution);
    await expect(executionRepository.listByJob(job.id)).resolves.toEqual([failedExecution]);
  });
});
