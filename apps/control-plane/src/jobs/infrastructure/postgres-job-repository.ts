import type { PoolClient } from "pg";
import type { Database, DatabaseSession } from "../../shared/database/types.js";
import { priorityOf, type Job, type JobOptions, type JsonValue } from "../domain/job.js";
import { SLOT_HOLDING_JOB_STATUSES, TERMINAL_JOB_STATUSES, type JobStatus } from "../domain/job-status.js";
import type {
  CreateIdempotentlyResult,
  IdempotencyRecord,
  JobListFilter,
  JobRepository,
  PendingQueueCandidate,
} from "../application/job-repository.js";
import {
  IDEMPOTENCY_KEYS_PROJECT_ID_KEY_UNIQUE_CONSTRAINT,
  IDEMPOTENCY_KEYS_TABLE,
} from "./idempotency-migration.js";
import { JOBS_TABLE } from "./jobs-migration.js";
import { JOB_EVENTS_TABLE } from "./job-events-migration.js";
import { EXECUTIONS_TABLE } from "../../executions/infrastructure/executions-migration.js";
import { QUEUES_TABLE } from "../../queues/infrastructure/queues-migration.js";

type JobRow = Readonly<{
  id: string;
  project_id: string;
  queue_id: string;
  type: string;
  payload: JsonValue;
  options: JobOptions;
  status: JobStatus;
  scheduled_at: Date | null;
  next_attempt_at: Date | null;
  created_at: Date;
}>;

type IdempotentJobRow = JobRow & Readonly<{ request_hash: string }>;

type PendingQueueCandidateRow = Readonly<{
  project_id: string;
  queue_id: string;
}>;

const SLOT_HOLDING_STATUS_LIST = SLOT_HOLDING_JOB_STATUSES.map((status) => `'${status}'`).join(", ");

const QUEUE_HAS_CAPACITY_CONDITION = `(
        SELECT count(*)
        FROM ${JOBS_TABLE} AS slot_holders
        WHERE slot_holders.queue_id = queues.id AND slot_holders.status IN (${SLOT_HOLDING_STATUS_LIST})
      ) < queues.concurrency`;

const finishedAtAssignment = (statusParameter: string, terminalStatusesParameter: string): string =>
  `finished_at = CASE WHEN ${statusParameter} = ANY(${terminalStatusesParameter}::text[]) THEN COALESCE(finished_at, CURRENT_TIMESTAMP) ELSE NULL END`;

const toJob = (row: JobRow): Job => ({
  id: row.id,
  projectId: row.project_id,
  queueId: row.queue_id,
  type: row.type,
  payload: row.payload,
  options: row.options,
  status: row.status,
  scheduledAt: row.scheduled_at === null ? null : new Date(row.scheduled_at.getTime()),
  nextAttemptAt: row.next_attempt_at?.toISOString() ?? null,
  createdAt: row.created_at.toISOString(),
});

const insertJob = async (database: Database | PoolClient, job: Job): Promise<void> => {
  await database.query(
    `INSERT INTO ${JOBS_TABLE} (id, project_id, queue_id, type, payload, options, status, scheduled_at, next_attempt_at, created_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
    [
      job.id,
      job.projectId,
      job.queueId,
      job.type,
      JSON.stringify(job.payload),
      JSON.stringify(job.options),
      job.status,
      job.scheduledAt?.toISOString() ?? null,
      job.nextAttemptAt,
      job.createdAt,
    ],
  );
};

const isIdempotencyKeyViolation = (error: unknown): boolean =>
  typeof error === "object" &&
  error !== null &&
  "code" in error &&
  error.code === "23505" &&
  "constraint" in error &&
  error.constraint === IDEMPOTENCY_KEYS_PROJECT_ID_KEY_UNIQUE_CONSTRAINT;

export class PostgresJobRepository implements JobRepository {
  constructor(private readonly database: Database) {}

  async create(job: Job): Promise<void> {
    await insertJob(this.database, job);
  }

  async save(job: Job, database: DatabaseSession = this.database): Promise<void> {
    await database.query(
      `UPDATE ${JOBS_TABLE}
      SET status = $2, next_attempt_at = $3, ${finishedAtAssignment("$2", "$4")}
      WHERE id = $1`,
      [job.id, job.status, job.nextAttemptAt, TERMINAL_JOB_STATUSES],
    );
  }

  async transitionStatus(
    projectId: string,
    jobId: string,
    expectedStatuses: readonly JobStatus[],
    status: JobStatus,
    database: DatabaseSession = this.database,
  ): Promise<Job | undefined> {
    const { rows } = await database.query<JobRow>(
      `UPDATE ${JOBS_TABLE}
      SET status = $4, next_attempt_at = NULL, ${finishedAtAssignment("$4", "$5")}
      WHERE project_id = $1 AND id = $2 AND status = ANY($3::text[])
      RETURNING id, project_id, queue_id, type, payload, options, status, scheduled_at, next_attempt_at, created_at`,
      [projectId, jobId, expectedStatuses, status, TERMINAL_JOB_STATUSES],
    );

    return rows[0] ? toJob(rows[0]) : undefined;
  }

  async createIdempotently(job: Job, idempotency: IdempotencyRecord): Promise<CreateIdempotentlyResult> {
    const client = await this.database.connect();

    try {
      await client.query("BEGIN");
      await insertJob(client, job);
      await client.query(
        `INSERT INTO ${IDEMPOTENCY_KEYS_TABLE} (project_id, key, job_id, request_hash, created_at)
        VALUES ($1, $2, $3, $4, $5)`,
        [idempotency.projectId, idempotency.key, job.id, idempotency.requestHash, idempotency.createdAt],
      );
      await client.query("COMMIT");

      return { ok: true, job, created: true };
    } catch (error) {
      await client.query("ROLLBACK");

      if (!isIdempotencyKeyViolation(error)) {
        throw error;
      }

      const existing = await this.findIdempotentJob(client, idempotency);

      if (!existing) {
        throw error;
      }

      return existing.request_hash === idempotency.requestHash
        ? { ok: true, job: toJob(existing), created: false }
        : { ok: false, error: "IDEMPOTENCY_KEY_CONFLICT" };
    } finally {
      client.release();
    }
  }

  async findById(projectId: string, jobId: string): Promise<Job | undefined> {
    const { rows } = await this.database.query<JobRow>(
      `SELECT id, project_id, queue_id, type, payload, options, status, scheduled_at, next_attempt_at, created_at
      FROM ${JOBS_TABLE}
      WHERE project_id = $1 AND id = $2`,
      [projectId, jobId],
    );

    return rows[0] ? toJob(rows[0]) : undefined;
  }

  async findByJobId(jobId: string, database: DatabaseSession = this.database): Promise<Job | undefined> {
    const { rows } = await database.query<JobRow>(
      `SELECT id, project_id, queue_id, type, payload, options, status, scheduled_at, next_attempt_at, created_at
      FROM ${JOBS_TABLE}
      WHERE id = $1`,
      [jobId],
    );

    return rows[0] ? toJob(rows[0]) : undefined;
  }

  async list({ projectId, status, queueId, after, limit }: JobListFilter): Promise<readonly Job[]> {
    const { rows } = await this.database.query<JobRow>(
      `SELECT id, project_id, queue_id, type, payload, options, status, scheduled_at, next_attempt_at, created_at
      FROM ${JOBS_TABLE}
      WHERE project_id = $1
        AND ($2::text IS NULL OR status = $2)
        AND ($3::text IS NULL OR queue_id = $3)
        AND ($4::timestamptz IS NULL OR (created_at, id) < ($4::timestamptz, $5))
      ORDER BY created_at DESC, id DESC
      LIMIT $6`,
      [projectId, status ?? null, queueId ?? null, after?.createdAt ?? null, after?.id ?? null, limit],
    );

    return rows.map(toJob);
  }

  async countSlotHoldingByQueue(queueId: string, database: DatabaseSession): Promise<number> {
    const { rows } = await database.query<Readonly<{ slot_holders: string }>>(
      `SELECT count(*) AS slot_holders
      FROM ${JOBS_TABLE}
      WHERE queue_id = $1 AND status IN (${SLOT_HOLDING_STATUS_LIST})`,
      [queueId],
    );

    return Number(rows[0]?.slot_holders ?? 0);
  }

  async hasPendingAhead(
    job: Pick<Job, "id" | "queueId" | "createdAt" | "options">,
    database: DatabaseSession,
  ): Promise<boolean> {
    const { rowCount } = await database.query(
      `SELECT 1
      FROM ${JOBS_TABLE}
      WHERE queue_id = $1 AND status = 'pending'
        AND (priority > $4 OR (priority = $4 AND (created_at, id) < ($2::timestamptz, $3)))
      LIMIT 1`,
      [job.queueId, job.createdAt, job.id, priorityOf(job)],
    );

    return (rowCount ?? 0) > 0;
  }

  async findPendingQueueCandidate(database: DatabaseSession): Promise<PendingQueueCandidate | undefined> {
    const { rows } = await database.query<PendingQueueCandidateRow>(
      `SELECT oldest_pending.project_id, oldest_pending.queue_id
      FROM ${QUEUES_TABLE} AS queues
      CROSS JOIN LATERAL (
        SELECT jobs.project_id, jobs.queue_id, jobs.created_at, jobs.id
        FROM ${JOBS_TABLE} AS jobs
        WHERE jobs.queue_id = queues.id AND jobs.status = 'pending'
        ORDER BY jobs.priority DESC, jobs.created_at, jobs.id
        LIMIT 1
      ) AS oldest_pending
      WHERE queues.status = 'ACTIVE' AND ${QUEUE_HAS_CAPACITY_CONDITION}
      ORDER BY oldest_pending.created_at, oldest_pending.id
      LIMIT 1`,
    );

    const candidate = rows[0];

    return candidate ? { projectId: candidate.project_id, queueId: candidate.queue_id } : undefined;
  }

  async claimPendingForActiveQueue(queueId: string, database: DatabaseSession): Promise<Job | undefined> {
    const { rows } = await database.query<JobRow>(
      `SELECT jobs.id, jobs.project_id, jobs.queue_id, jobs.type, jobs.payload, jobs.options, jobs.status,
        jobs.scheduled_at, jobs.next_attempt_at, jobs.created_at
      FROM ${JOBS_TABLE} AS jobs
      WHERE jobs.queue_id = $1 AND jobs.status = 'pending'
      ORDER BY jobs.priority DESC, jobs.created_at, jobs.id
      FOR NO KEY UPDATE SKIP LOCKED
      LIMIT 1`,
      [queueId],
    );

    return rows[0] ? toJob(rows[0]) : undefined;
  }

  async claimDueRetry(now: string, database: DatabaseSession): Promise<Job | undefined> {
    const { rows } = await database.query<JobRow>(
      `SELECT jobs.id, jobs.project_id, jobs.queue_id, jobs.type, jobs.payload, jobs.options, jobs.status,
        jobs.scheduled_at, jobs.next_attempt_at, jobs.created_at
      FROM ${JOBS_TABLE} AS jobs
      JOIN ${QUEUES_TABLE} AS queues ON queues.id = jobs.queue_id
      WHERE jobs.status = 'retrying' AND jobs.next_attempt_at <= $1 AND queues.status = 'ACTIVE'
        AND ${QUEUE_HAS_CAPACITY_CONDITION}
      ORDER BY jobs.next_attempt_at, jobs.id
      FOR NO KEY UPDATE OF jobs SKIP LOCKED
      LIMIT 1`,
      [now],
    );

    return rows[0] ? toJob(rows[0]) : undefined;
  }

  async claimDueScheduled(now: string, database: DatabaseSession): Promise<Job | undefined> {
    const { rows } = await database.query<JobRow>(
      `SELECT jobs.id, jobs.project_id, jobs.queue_id, jobs.type, jobs.payload, jobs.options, jobs.status,
        jobs.scheduled_at, jobs.next_attempt_at, jobs.created_at
      FROM ${JOBS_TABLE} AS jobs
      JOIN ${QUEUES_TABLE} AS queues ON queues.id = jobs.queue_id
      WHERE jobs.status = 'scheduled' AND jobs.scheduled_at <= $1 AND queues.status = 'ACTIVE'
      ORDER BY jobs.scheduled_at, jobs.id
      FOR NO KEY UPDATE OF jobs SKIP LOCKED
      LIMIT 1`,
      [now],
    );

    return rows[0] ? toJob(rows[0]) : undefined;
  }

  async deleteFinishedBefore(cutoff: Date, limit: number): Promise<number> {
    const { rowCount } = await this.database.query(
      `WITH expired AS (
        SELECT id
        FROM ${JOBS_TABLE}
        WHERE finished_at < $1
        ORDER BY finished_at
        LIMIT $2
        FOR UPDATE SKIP LOCKED
      ), removed_events AS (
        DELETE FROM ${JOB_EVENTS_TABLE} WHERE job_id IN (SELECT id FROM expired)
      ), removed_idempotency_keys AS (
        DELETE FROM ${IDEMPOTENCY_KEYS_TABLE} WHERE job_id IN (SELECT id FROM expired)
      ), removed_executions AS (
        DELETE FROM ${EXECUTIONS_TABLE} WHERE job_id IN (SELECT id FROM expired)
      )
      DELETE FROM ${JOBS_TABLE} WHERE id IN (SELECT id FROM expired)`,
      [cutoff.toISOString(), limit],
    );

    return rowCount ?? 0;
  }

  private async findIdempotentJob(
    database: Database | PoolClient,
    idempotency: IdempotencyRecord,
  ): Promise<IdempotentJobRow | undefined> {
    const { rows } = await database.query<IdempotentJobRow>(
      `SELECT jobs.id, jobs.project_id, jobs.queue_id, jobs.type, jobs.payload, jobs.options, jobs.status,
        jobs.scheduled_at, jobs.next_attempt_at, jobs.created_at, idempotency.request_hash
      FROM ${IDEMPOTENCY_KEYS_TABLE} AS idempotency
      JOIN ${JOBS_TABLE} AS jobs ON jobs.id = idempotency.job_id
      WHERE idempotency.project_id = $1 AND idempotency.key = $2`,
      [idempotency.projectId, idempotency.key],
    );

    return rows[0];
  }
}
