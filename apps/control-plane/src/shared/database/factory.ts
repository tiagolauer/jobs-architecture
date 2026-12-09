import { Pool } from "pg";
import type { Database, DatabaseConfig } from "./types.js";

const reportConnectionError = (error: Error): void => {
  process.emitWarning(error);
};

export const createDatabase = ({ connectionString }: DatabaseConfig): Database => {
  const pool = new Pool({ connectionString });

  pool.on("error", reportConnectionError);
  pool.on("acquire", (client) => {
    client.on("error", reportConnectionError);
  });
  pool.on("release", (_error, client) => {
    client.removeListener("error", reportConnectionError);
  });

  return pool;
};
