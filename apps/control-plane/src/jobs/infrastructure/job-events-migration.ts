import { EXECUTIONS_TABLE } from "../../executions/infrastructure/executions-migration.js";
import { PROJECTS_TABLE } from "../../projects/infrastructure/projects-migration.js";
import type { Migration } from "../../shared/database/types.js";
import { JOBS_TABLE } from "./jobs-migration.js";

export const JOB_EVENTS_TABLE = "job_events";
export const JOB_EVENTS_PROJECT_JOB_OCCURRED_INDEX = "job_events_project_job_occurred_idx";
export const JOB_EVENTS_TYPE_CHECK_CONSTRAINT = "job_events_type_check";

export const jobEventsMigration: Migration = {
  name: "012_job_events",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${JOB_EVENTS_TABLE} (
        id text PRIMARY KEY,
        project_id text NOT NULL REFERENCES ${PROJECTS_TABLE}(id),
        job_id text NOT NULL REFERENCES ${JOBS_TABLE}(id),
        execution_id text REFERENCES ${EXECUTIONS_TABLE}(id),
        type text NOT NULL CONSTRAINT ${JOB_EVENTS_TYPE_CHECK_CONSTRAINT} CHECK (type IN (
          'JOB_QUEUED',
          'EXECUTION_STARTED',
          'EXECUTION_FAILED',
          'EXECUTION_ABANDONED',
          'RETRY_SCHEDULED',
          'EXECUTION_SUCCEEDED',
          'JOB_DEAD'
        )),
        metadata jsonb NOT NULL,
        occurred_at timestamptz NOT NULL
      )
    `);
    await database.query(`
      CREATE INDEX ${JOB_EVENTS_PROJECT_JOB_OCCURRED_INDEX}
      ON ${JOB_EVENTS_TABLE} (project_id, job_id, occurred_at, id)
    `);
  },
};
