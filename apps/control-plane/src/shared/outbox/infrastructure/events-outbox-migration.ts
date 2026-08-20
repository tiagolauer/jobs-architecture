import type { Migration } from "../../database/types.js";
import { PROJECTS_TABLE } from "../../../projects/infrastructure/projects-migration.js";

export const EVENTS_OUTBOX_TABLE = "events_outbox";

export const eventsOutboxMigration: Migration = {
  name: "008_events_outbox",
  up: async (database) => {
    await database.query(`
      CREATE TABLE ${EVENTS_OUTBOX_TABLE} (
        id text PRIMARY KEY,
        event_type text NOT NULL,
        aggregate_type text NOT NULL,
        aggregate_id text NOT NULL,
        project_id text NOT NULL REFERENCES ${PROJECTS_TABLE}(id),
        payload jsonb NOT NULL,
        created_at timestamptz NOT NULL,
        published_at timestamptz,
        publish_attempts integer NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
        last_error text
      )
    `);
  },
};
