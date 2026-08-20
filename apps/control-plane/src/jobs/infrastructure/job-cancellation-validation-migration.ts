import type { Migration } from "../../shared/database/types.js";
import {
  JOB_CANCELLATION_STATUS_CHECK_CONSTRAINT,
} from "./job-cancellation-migration.js";
import { JOBS_TABLE } from "./jobs-migration.js";

export const jobCancellationValidationMigration: Migration = {
  name: "015_validate_job_cancellation",
  up: async (database) => {
    await database.query(`
      ALTER TABLE ${JOBS_TABLE}
      VALIDATE CONSTRAINT ${JOB_CANCELLATION_STATUS_CHECK_CONSTRAINT}
    `);
  },
};
