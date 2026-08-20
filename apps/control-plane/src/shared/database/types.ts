import type { Pool, PoolClient } from "pg";

export type Database = Pool;
export type DatabaseSession = Pick<PoolClient, "query">;

export type DatabaseConfig = Readonly<{
  connectionString: string;
}>;

export type Migration = Readonly<{
  name: string;
  up: (database: PoolClient) => Promise<void>;
}>;
