import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { controlPlaneMigrations } from "../src/migrations.js";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { createProject } from "../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import type { Database } from "../src/shared/database/types.js";
import { createWorker } from "../src/workers/domain/worker.js";
import { PostgresWorkerRepository } from "../src/workers/infrastructure/postgres-worker-repository.js";

type WorkerRow = Readonly<{
  id: string;
  project_id: string;
  name: string;
  queues: string[];
  capabilities: string[];
  runtime_version: string;
  registered_at: Date;
}>;

const TEST_TIMEOUT = 120_000;

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("PostgresWorkerRepository", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository | undefined;
  let workerRepository: PostgresWorkerRepository | undefined;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, controlPlaneMigrations);
    projectRepository = new PostgresProjectRepository(database);
    workerRepository = new PostgresWorkerRepository(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("stores a worker registration with its queue and capability arrays", async () => {
    if (!database || !projectRepository || !workerRepository) {
      throw new Error("Worker repository was not initialized");
    }

    const project = createProject({ slug: "workers" });
    const created = createWorker({
      projectId: project.id,
      name: "email-worker",
      queues: ["emails", "notifications"],
      capabilities: ["send-email", "send-notification"],
      runtimeVersion: "node-22.14.0",
    });

    if (!created.ok) {
      throw new Error("Worker creation should succeed");
    }

    await projectRepository.create(project);
    await workerRepository.create(created.worker);
    await workerRepository.create(created.worker);

    const { rows } = await database.query<WorkerRow>(
      `SELECT id, project_id, name, queues, capabilities, runtime_version, registered_at
      FROM workers_workers
      WHERE id = $1`,
      [created.worker.id],
    );

    expect(rows).toEqual([
      {
        id: created.worker.id,
        project_id: project.id,
        name: "email-worker",
        queues: ["emails", "notifications"],
        capabilities: ["send-email", "send-notification"],
        runtime_version: "node-22.14.0",
        registered_at: new Date(created.worker.registeredAt),
      },
    ]);
  });

  it("refreshes the runtime and protocol revision when a worker registers again", async () => {
    if (!projectRepository || !workerRepository) {
      throw new Error("Worker repository was not initialized");
    }

    const project = createProject({ slug: "workers-upgraded" });
    const otherProject = createProject({ slug: "workers-other" });
    const created = createWorker({
      projectId: project.id,
      name: "email-worker",
      queues: ["emails"],
      capabilities: ["send-email"],
      runtimeVersion: "v22.14.0",
    });

    if (!created.ok) {
      throw new Error("Worker creation should succeed");
    }

    await projectRepository.create(project);
    await projectRepository.create(otherProject);
    await workerRepository.create(created.worker);
    await expect(workerRepository.findById(project.id, created.worker.id)).resolves.toMatchObject({
      runtimeVersion: "v22.14.0",
      protocolRevision: null,
    });

    await workerRepository.create({ ...created.worker, runtimeVersion: "v24.0.0", protocolRevision: 1 });
    await workerRepository.create({
      ...created.worker,
      projectId: otherProject.id,
      runtimeVersion: "v99.0.0",
      protocolRevision: 9,
    });

    await expect(workerRepository.findById(project.id, created.worker.id)).resolves.toMatchObject({
      runtimeVersion: "v24.0.0",
      protocolRevision: 1,
      registeredAt: created.worker.registeredAt,
    });
    await expect(workerRepository.findById(otherProject.id, created.worker.id)).resolves.toBeUndefined();
  });
});
