import type { Migration } from "../../shared/database/types.js";
import { JOBS_TABLE } from "../../jobs/infrastructure/jobs-migration.js";

export const EXECUTIONS_TABLE = "executions_executions";
export const EXECUTIONS_JOB_ID_ATTEMPT_UNIQUE_CONSTRAINT = "executions_executions_job_id_attempt_key";

export const executionsMigration: Migration = {
  name: "create_executions_executions",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${EXECUTIONS_TABLE} (
        id text PRIMARY KEY,
        job_id text NOT NULL REFERENCES ${JOBS_TABLE}(id),
        attempt integer NOT NULL CHECK (attempt = 1),
        status text NOT NULL CHECK (status IN ('created', 'dispatched', 'running', 'succeeded', 'failed')),
        worker_id text,
        created_at timestamptz NOT NULL,
        CONSTRAINT ${EXECUTIONS_JOB_ID_ATTEMPT_UNIQUE_CONSTRAINT} UNIQUE (job_id, attempt)
      )
    `);
  },
};
