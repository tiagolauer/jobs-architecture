import { TERMINAL_JOB_STATUSES } from "../../jobs/domain/job-status.js";
import { JOBS_TABLE } from "../../jobs/infrastructure/jobs-migration.js";
import { QUEUES_TABLE } from "../../queues/infrastructure/queues-migration.js";
import type { Database } from "../../shared/database/types.js";
import { EVENTS_OUTBOX_TABLE } from "../../shared/outbox/infrastructure/events-outbox-migration.js";
import { DEFAULT_WORKER_TIMEOUT_MS } from "../../workers/domain/worker.js";
import { WORKERS_TABLE } from "../../workers/infrastructure/workers-migration.js";
import type { PlatformState, PlatformStateReader } from "../application/platform-state.js";

type JobBacklogRow = Readonly<{
  project_id: string;
  queue_name: string;
  status: string;
  jobs: string;
}>;

type OutboxRow = Readonly<{
  pending_events: string;
  oldest_created_at: Date | null;
}>;

type WorkersRow = Readonly<{
  workers_online: string;
}>;

const TERMINAL_STATUS_LIST = TERMINAL_JOB_STATUSES.map((status) => `'${status}'`).join(", ");
const MILLISECONDS_PER_SECOND = 1_000;

export class PostgresPlatformStateReader implements PlatformStateReader {
  constructor(private readonly database: Database) {}

  async read(now: Date): Promise<PlatformState> {
    const [jobBacklog, outbox, workers] = await Promise.all([
      this.database.query<JobBacklogRow>(
        `SELECT jobs.project_id, queues.name AS queue_name, jobs.status, count(*) AS jobs
        FROM ${JOBS_TABLE} AS jobs
        JOIN ${QUEUES_TABLE} AS queues ON queues.id = jobs.queue_id
        WHERE jobs.status NOT IN (${TERMINAL_STATUS_LIST})
        GROUP BY jobs.project_id, queues.name, jobs.status`,
      ),
      this.database.query<OutboxRow>(
        `SELECT count(*) AS pending_events, min(created_at) AS oldest_created_at
        FROM ${EVENTS_OUTBOX_TABLE}
        WHERE published_at IS NULL`,
      ),
      this.database.query<WorkersRow>(
        `SELECT count(*) AS workers_online FROM ${WORKERS_TABLE} WHERE last_heartbeat > $1`,
        [new Date(now.getTime() - DEFAULT_WORKER_TIMEOUT_MS).toISOString()],
      ),
    ]);
    const oldestPendingCreatedAt = outbox.rows[0]?.oldest_created_at ?? null;

    return {
      jobBacklog: jobBacklog.rows.map((row) => ({
        projectId: row.project_id,
        queueName: row.queue_name,
        status: row.status,
        count: Number(row.jobs),
      })),
      outboxPendingEvents: Number(outbox.rows[0]?.pending_events ?? 0),
      outboxOldestPendingAgeSeconds: oldestPendingCreatedAt === null
        ? 0
        : Math.max(0, (now.getTime() - oldestPendingCreatedAt.getTime()) / MILLISECONDS_PER_SECOND),
      workersOnline: Number(workers.rows[0]?.workers_online ?? 0),
    };
  }
}
