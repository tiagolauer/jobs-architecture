import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import type { Database, Migration } from "../src/shared/database/types.js";

const TEST_TIMEOUT = 120_000;

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("database", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;

  const migration: Migration = {
    name: "create_migration_probe",
    up: async (client) => {
      await client.query("CREATE TABLE migration_probe (id integer PRIMARY KEY)");
    },
  };

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  it(
    "connects and applies each migration once",
    async () => {
      if (!database) {
        throw new Error("Test database was not initialized");
      }

      await migrate(database, [migration]);
      await migrate(database, [migration]);

      const { rows } = await database.query<{ answer: number }>("SELECT 1 AS answer");
      const { rows: migrations } = await database.query<{ name: string }>(
        "SELECT name FROM schema_migrations",
      );

      expect(rows).toEqual([{ answer: 1 }]);
      expect(migrations).toEqual([{ name: migration.name }]);
    },
    TEST_TIMEOUT,
  );
});
