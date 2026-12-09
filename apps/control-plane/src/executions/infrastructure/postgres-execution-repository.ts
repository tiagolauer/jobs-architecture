import type { Database, DatabaseSession } from "../../shared/database/types.js";
import type { JsonValue } from "@jobs-architecture/protocol";
import type { Execution, ExecutionError } from "../domain/execution.js";
import type { ExecutionStatus } from "../domain/execution-status.js";
import type { ExecutionRepository } from "../application/execution-repository.js";
import { EXECUTIONS_TABLE } from "./executions-migration.js";

type ExecutionRow = Readonly<{
  id: string;
  job_id: string;
  attempt: number;
  status: ExecutionStatus;
  worker_id: string | null;
  started_at: Date | null;
  finished_at: Date | null;
  lease_id: string;
  lease_expires_at: Date | null;
  fencing_token: number;
  result: JsonValue | null;
  error: ExecutionError | null;
  created_at: Date;
}>;

const toExecution = (row: ExecutionRow): Execution => ({
  id: row.id,
  jobId: row.job_id,
  attempt: row.attempt,
  status: row.status,
  workerId: row.worker_id,
  startedAt: row.started_at?.toISOString() ?? null,
  finishedAt: row.finished_at?.toISOString() ?? null,
  leaseId: row.lease_id,
  leaseExpiresAt: row.lease_expires_at?.toISOString() ?? null,
  fencingToken: row.fencing_token,
  result: row.result,
  error: row.error,
  createdAt: row.created_at.toISOString(),
});

export class PostgresExecutionRepository implements ExecutionRepository {
  constructor(private readonly database: Database) {}

  async create(execution: Execution, database: DatabaseSession = this.database): Promise<void> {
    await database.query(
      `INSERT INTO ${EXECUTIONS_TABLE} (id, job_id, attempt, status, worker_id, started_at, finished_at, lease_id, lease_expires_at, fencing_token, result, error, created_at)
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
      [
        execution.id,
        execution.jobId,
        execution.attempt,
        execution.status,
        execution.workerId,
        execution.startedAt,
        execution.finishedAt,
        execution.leaseId,
        execution.leaseExpiresAt,
        execution.fencingToken,
        execution.result === null ? null : JSON.stringify(execution.result),
        execution.error === null ? null : JSON.stringify(execution.error),
        execution.createdAt,
      ],
    );
  }

  async findById(
    executionId: string,
    database: DatabaseSession = this.database,
    options?: Readonly<{ forUpdate?: boolean }>,
  ): Promise<Execution | undefined> {
    const { rows } = await database.query<ExecutionRow>(
      `SELECT id, job_id, attempt, status, worker_id, started_at, finished_at, lease_id, lease_expires_at, fencing_token, result, error, created_at
      FROM ${EXECUTIONS_TABLE}
      WHERE id = $1
      ${options?.forUpdate ? "FOR NO KEY UPDATE" : ""}`,
      [executionId],
    );

    return rows[0] ? toExecution(rows[0]) : undefined;
  }

  async save(execution: Execution, database: DatabaseSession = this.database): Promise<void> {
    await database.query(
      `UPDATE ${EXECUTIONS_TABLE}
      SET status = $2, worker_id = $3, started_at = $4, finished_at = $5, lease_id = $6, lease_expires_at = $7, fencing_token = $8, result = $9, error = $10
      WHERE id = $1`,
      [
        execution.id,
        execution.status,
        execution.workerId,
        execution.startedAt,
        execution.finishedAt,
        execution.leaseId,
        execution.leaseExpiresAt,
        execution.fencingToken,
        execution.result === null ? null : JSON.stringify(execution.result),
        execution.error === null ? null : JSON.stringify(execution.error),
      ],
    );
  }

  async listByJob(jobId: string): Promise<readonly Execution[]> {
    const { rows } = await this.database.query<ExecutionRow>(
      `SELECT id, job_id, attempt, status, worker_id, started_at, finished_at, lease_id, lease_expires_at, fencing_token, result, error, created_at
      FROM ${EXECUTIONS_TABLE}
      WHERE job_id = $1
      ORDER BY attempt`,
      [jobId],
    );

    return rows.map(toExecution);
  }

  async findLatestByJobId(
    jobId: string,
    database: DatabaseSession = this.database,
    options?: Readonly<{ forUpdate?: boolean }>,
  ): Promise<Execution | undefined> {
    const { rows } = await database.query<ExecutionRow>(
      `SELECT id, job_id, attempt, status, worker_id, started_at, finished_at, lease_id, lease_expires_at, fencing_token, result, error, created_at
      FROM ${EXECUTIONS_TABLE}
      WHERE job_id = $1
      ORDER BY attempt DESC
      LIMIT 1
      ${options?.forUpdate ? "FOR NO KEY UPDATE" : ""}`,
      [jobId],
    );

    return rows[0] ? toExecution(rows[0]) : undefined;
  }

  async claimExpiredLease(now: string, database: DatabaseSession): Promise<Execution | undefined> {
    const { rows } = await database.query<ExecutionRow>(
      `SELECT id, job_id, attempt, status, worker_id, started_at, finished_at, lease_id, lease_expires_at, fencing_token, result, error, created_at
      FROM ${EXECUTIONS_TABLE}
      WHERE status = 'running' AND lease_expires_at <= $1
      ORDER BY lease_expires_at, id
      FOR NO KEY UPDATE SKIP LOCKED
      LIMIT 1`,
      [now],
    );

    return rows[0] ? toExecution(rows[0]) : undefined;
  }

  async claimStaleDispatch(
    staleBefore: string,
    now: string,
    database: DatabaseSession,
  ): Promise<Execution | undefined> {
    const { rows } = await database.query<ExecutionRow>(
      `UPDATE ${EXECUTIONS_TABLE}
      SET dispatch_requested_at = $2
      WHERE id = (
        SELECT id
        FROM ${EXECUTIONS_TABLE}
        WHERE status = 'dispatched' AND dispatch_requested_at <= $1
        ORDER BY dispatch_requested_at, id
        FOR NO KEY UPDATE SKIP LOCKED
        LIMIT 1
      )
      RETURNING id, job_id, attempt, status, worker_id, started_at, finished_at, lease_id, lease_expires_at, fencing_token, result, error, created_at`,
      [staleBefore, now],
    );

    return rows[0] ? toExecution(rows[0]) : undefined;
  }
}
