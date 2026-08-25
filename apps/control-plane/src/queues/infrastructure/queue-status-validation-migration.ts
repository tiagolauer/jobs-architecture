import type { Migration } from "../../shared/database/types.js";
import { QUEUE_STATUS_CHECK_CONSTRAINT } from "./queue-status-migration.js";
import { QUEUES_TABLE } from "./queues-migration.js";

export const queueStatusValidationMigration: Migration = {
  name: "validate_queue_operational_status",
  up: async (database) => {
    await database.query(
      `ALTER TABLE ${QUEUES_TABLE} VALIDATE CONSTRAINT ${QUEUE_STATUS_CHECK_CONSTRAINT}`,
    );
  },
};
