import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import type { Database } from "../src/shared/database/types.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import { createProject } from "../src/projects/domain/project.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { projectsMigration } from "../src/projects/infrastructure/projects-migration.js";

const TEST_TIMEOUT = 120_000;

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("PostgresProjectRepository", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository | undefined;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, [projectsMigration]);
    projectRepository = new PostgresProjectRepository(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it("stores and finds a project by ID", async () => {
    if (!projectRepository) {
      throw new Error("Project repository was not initialized");
    }

    const project = createProject({ slug: "control-plane" });

    await expect(projectRepository.create(project)).resolves.toEqual({ ok: true });
    await expect(projectRepository.findById(project.id)).resolves.toEqual(project);
  });

  it("returns the duplicate slug error", async () => {
    if (!projectRepository) {
      throw new Error("Project repository was not initialized");
    }

    await projectRepository.create(createProject({ slug: "worker" }));

    await expect(projectRepository.create(createProject({ slug: "worker" }))).resolves.toEqual({
      ok: false,
      error: "PROJECT_SLUG_ALREADY_EXISTS",
    });
  });
});
