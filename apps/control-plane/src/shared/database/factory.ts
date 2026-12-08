import { Pool } from "pg";
import type { Database, DatabaseConfig } from "./types.js";

export const createDatabase = ({ connectionString }: DatabaseConfig): Database => {
  const pool = new Pool({ connectionString });

  pool.on("error", (error) => {
    process.emitWarning(error);
  });

  return pool;
};
