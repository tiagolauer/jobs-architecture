import { SLOT_HOLDING_JOB_STATUSES } from "../../jobs/domain/job-status.js";
import { JOBS_TABLE } from "../../jobs/infrastructure/jobs-migration.js";
import { QUEUES_TABLE } from "../../queues/infrastructure/queues-migration.js";
import { NotificationChannel } from "../../shared/database/notification-channels.js";
import type { Migration } from "../../shared/database/types.js";
import { EVENTS_OUTBOX_TABLE } from "../../shared/outbox/infrastructure/events-outbox-migration.js";

const slotHoldingStatuses = SLOT_HOLDING_JOB_STATUSES.map((status) => `'${status}'`).join(", ");

export const dispatchNotificationsMigration: Migration = {
  name: "042_dispatch_notifications",
  up: async (database) => {
    await database.query(`
      CREATE FUNCTION runner_notify_outbox_pending() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        PERFORM pg_notify('${NotificationChannel.OUTBOX_PENDING}', '');
        RETURN NULL;
      END
      $$
    `);
    await database.query(`
      CREATE FUNCTION runner_notify_dispatch_capacity() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        PERFORM pg_notify('${NotificationChannel.DISPATCH_CAPACITY}', '');
        RETURN NULL;
      END
      $$
    `);
    await database.query(`
      CREATE TRIGGER events_outbox_pending_notification
      AFTER INSERT ON ${EVENTS_OUTBOX_TABLE}
      FOR EACH STATEMENT EXECUTE FUNCTION runner_notify_outbox_pending()
    `);
    await database.query(`
      CREATE TRIGGER jobs_slot_released_notification
      AFTER UPDATE OF status ON ${JOBS_TABLE}
      FOR EACH ROW
      WHEN (OLD.status IN (${slotHoldingStatuses}) AND NEW.status NOT IN (${slotHoldingStatuses}))
      EXECUTE FUNCTION runner_notify_dispatch_capacity()
    `);
    await database.query(`
      CREATE TRIGGER queues_capacity_changed_notification
      AFTER UPDATE OF enabled, concurrency ON ${QUEUES_TABLE}
      FOR EACH ROW
      WHEN (OLD.enabled IS DISTINCT FROM NEW.enabled OR OLD.concurrency IS DISTINCT FROM NEW.concurrency)
      EXECUTE FUNCTION runner_notify_dispatch_capacity()
    `);
  },
};
