import { Pool } from "pg";
import type { Database, DatabaseConfig } from "./types.js";

export const createDatabase = ({ connectionString }: DatabaseConfig): Database =>
  new Pool({ connectionString });
