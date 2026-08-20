import type { Database, Migration } from "./types.js";

const MIGRATIONS_TABLE = "schema_migrations";

export const migrate = async (database: Database, migrations: readonly Migration[]): Promise<void> => {
  await database.query(`
    CREATE TABLE IF NOT EXISTS ${MIGRATIONS_TABLE} (
      name text PRIMARY KEY,
      applied_at timestamptz NOT NULL DEFAULT now()
    )
  `);

  for (const migration of migrations) {
    const client = await database.connect();

    try {
      await client.query("BEGIN");
      await client.query(`LOCK TABLE ${MIGRATIONS_TABLE} IN EXCLUSIVE MODE`);

      const { rowCount } = await client.query(
        `SELECT 1 FROM ${MIGRATIONS_TABLE} WHERE name = $1`,
        [migration.name],
      );

      if (rowCount === 0) {
        await migration.up(client);
        await client.query(`INSERT INTO ${MIGRATIONS_TABLE} (name) VALUES ($1)`, [migration.name]);
      }

      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }
};
