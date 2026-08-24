import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { createExecution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import { executionCancellationMigration } from "../../src/executions/infrastructure/execution-cancellation-migration.js";
import { executionCancellationValidationMigration } from "../../src/executions/infrastructure/execution-cancellation-validation-migration.js";
import { executionCompletionMigration } from "../../src/executions/infrastructure/execution-completion-migration.js";
import { executionFailureMigration } from "../../src/executions/infrastructure/execution-failure-migration.js";
import { executionReliabilityMigration } from "../../src/executions/infrastructure/execution-reliability-migration.js";
import { executionStartedAtMigration } from "../../src/executions/infrastructure/execution-started-at-migration.js";
import {
  EXECUTION_TIMEOUT_STATUS_CHECK_CONSTRAINT,
  executionTimeoutMigration,
} from "../../src/executions/infrastructure/execution-timeout-migration.js";
import { executionTimeoutValidationMigration } from "../../src/executions/infrastructure/execution-timeout-validation-migration.js";
import { executionsMigration } from "../../src/executions/infrastructure/executions-migration.js";
import { PostgresExecutionRepository } from "../../src/executions/infrastructure/postgres-execution-repository.js";
import { createJob } from "../../src/jobs/domain/job.js";
import { jobsMigration } from "../../src/jobs/infrastructure/jobs-migration.js";
import { jobRetryLifecycleMigration } from "../../src/jobs/infrastructure/job-retry-lifecycle-migration.js";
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

describeDocker("execution timeout migrations", () => {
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
      executionStartedAtMigration,
      executionCompletionMigration,
      executionFailureMigration,
      executionReliabilityMigration,
      executionCancellationMigration,
      executionCancellationValidationMigration,
    ]);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database.end();
    await postgres.stop();
  }, TEST_TIMEOUT);

  const isConstraintValidated = async (): Promise<boolean | undefined> => {
    const { rows } = await database.query<{ convalidated: boolean }>(
      "SELECT convalidated FROM pg_constraint WHERE conname = $1",
      [EXECUTION_TIMEOUT_STATUS_CHECK_CONSTRAINT],
    );
    return rows[0]?.convalidated;
  };

  it("accepts timed_out before validating the replacement constraint", async () => {
    await migrate(database, [executionTimeoutMigration]);

    expect(await isConstraintValidated()).toBe(false);

    const projectRepository = new PostgresProjectRepository(database);
    const queueRepository = new PostgresQueueRepository(database);
    const jobRepository = new PostgresJobRepository(database);
    const executionRepository = new PostgresExecutionRepository(database);
    const project = createProject({ slug: "execution-timeout-migration" });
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
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.TIMED_OUT,
      finishedAt: "2026-08-20T12:00:02.000Z",
      error: {
        type: "ExecutionTimeoutError",
        message: "Execution exceeded timeout of 1000ms",
        retryable: true,
      },
    } as const;
    await projectRepository.create(project);
    await queueRepository.create(queue);
    await jobRepository.create(job);
    await executionRepository.create(execution);
    await expect(database.query(
      "UPDATE executions_executions SET status = 'invalid' WHERE id = $1",
      [execution.id],
    )).rejects.toThrow();

    await migrate(database, [executionTimeoutValidationMigration]);

    expect(await isConstraintValidated()).toBe(true);
    await expect(executionRepository.findById(execution.id)).resolves.toEqual(execution);
  }, TEST_TIMEOUT);
});
