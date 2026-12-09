import type { Database, DatabaseSession } from "../../shared/database/types.js";
import type { Queue, QueueSettingsPatch } from "../domain/queue.js";
import type { CreateQueueRepositoryResult, QueueReadOptions, QueueRepository } from "../application/queue-repository.js";
import { QUEUES_PROJECT_NAME_UNIQUE_CONSTRAINT, QUEUES_TABLE } from "./queues-migration.js";
import { QueueStatus, type QueueStatus as QueueStatusValue } from "../domain/queue-status.js";

type QueueRow = Readonly<{
  id: string;
  project_id: string;
  name: string;
  concurrency: number;
  max_attempts: number;
  timeout_ms: number;
  retry_strategy: "fixed" | "exponential";
  retry_base_delay_ms: number;
  status: QueueStatusValue;
  enabled: boolean;
  created_at: Date;
}>;

const isDuplicateQueueNameError = (error: unknown): boolean =>
  typeof error === "object" &&
  error !== null &&
  "code" in error &&
  error.code === "23505" &&
  "constraint" in error &&
  error.constraint === QUEUES_PROJECT_NAME_UNIQUE_CONSTRAINT;

const toQueue = (row: QueueRow): Queue => ({
  id: row.id,
  projectId: row.project_id,
  name: row.name,
  concurrency: row.concurrency,
  maxAttempts: row.max_attempts,
  timeoutMs: row.timeout_ms,
  retryPolicy: { strategy: row.retry_strategy, baseDelayMs: row.retry_base_delay_ms },
  status: row.status,
  enabled: row.enabled,
  createdAt: row.created_at.toISOString(),
});

export class PostgresQueueRepository implements QueueRepository {
  constructor(private readonly database: Database) {}

  async create(queue: Queue): Promise<CreateQueueRepositoryResult> {
    try {
      await this.database.query(
        `INSERT INTO ${QUEUES_TABLE} (
          id, project_id, name, concurrency, max_attempts, timeout_ms, retry_strategy,
          retry_base_delay_ms, enabled, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
        [
          queue.id,
          queue.projectId,
          queue.name,
          queue.concurrency,
          queue.maxAttempts,
          queue.timeoutMs,
          queue.retryPolicy.strategy,
          queue.retryPolicy.baseDelayMs,
          queue.enabled,
          queue.createdAt,
        ],
      );
    } catch (error) {
      if (isDuplicateQueueNameError(error)) {
        return { ok: false, error: "QUEUE_NAME_ALREADY_EXISTS" };
      }

      throw error;
    }

    return { ok: true };
  }

  async findByIdAndProjectId(
    queueId: string,
    projectId: string,
    database: DatabaseSession = this.database,
    options?: QueueReadOptions,
  ): Promise<Queue | undefined> {
    const { rows } = await database.query<QueueRow>(
      `SELECT
        id, project_id, name, concurrency, max_attempts, timeout_ms, retry_strategy,
        retry_base_delay_ms, status, enabled, created_at
      FROM ${QUEUES_TABLE}
      WHERE id = $1 AND project_id = $2
      ${options?.forUpdate ? "FOR NO KEY UPDATE" : ""}`,
      [queueId, projectId],
    );

    return rows[0] ? toQueue(rows[0]) : undefined;
  }

  async findByNameAndProjectId(
    name: string,
    projectId: string,
    database: DatabaseSession = this.database,
    options?: QueueReadOptions,
  ): Promise<Queue | undefined> {
    const { rows } = await database.query<QueueRow>(
      `SELECT id, project_id, name, concurrency, max_attempts, timeout_ms, retry_strategy, retry_base_delay_ms, status, enabled, created_at
      FROM ${QUEUES_TABLE}
      WHERE project_id = $1 AND name = $2
      ${options?.forUpdate ? "FOR NO KEY UPDATE" : ""}`,
      [projectId, name],
    );

    return rows[0] ? toQueue(rows[0]) : undefined;
  }

  async listByProject(projectId: string): Promise<readonly Queue[]> {
    const { rows } = await this.database.query<QueueRow>(
      `SELECT id, project_id, name, concurrency, max_attempts, timeout_ms, retry_strategy, retry_base_delay_ms, status, enabled, created_at
      FROM ${QUEUES_TABLE}
      WHERE project_id = $1
      ORDER BY name`,
      [projectId],
    );

    return rows.map(toQueue);
  }

  async updateSettings(
    queueId: string,
    projectId: string,
    settings: QueueSettingsPatch,
  ): Promise<Queue | undefined> {
    const { rows } = await this.database.query<QueueRow>(
      `UPDATE ${QUEUES_TABLE}
      SET concurrency = COALESCE($3, concurrency),
        max_attempts = COALESCE($4, max_attempts),
        timeout_ms = COALESCE($5, timeout_ms),
        retry_strategy = COALESCE($6, retry_strategy),
        retry_base_delay_ms = COALESCE($7, retry_base_delay_ms)
      WHERE id = $1 AND project_id = $2
      RETURNING id, project_id, name, concurrency, max_attempts, timeout_ms, retry_strategy,
        retry_base_delay_ms, status, enabled, created_at`,
      [
        queueId,
        projectId,
        settings.concurrency ?? null,
        settings.maxAttempts ?? null,
        settings.timeoutMs ?? null,
        settings.retryPolicy?.strategy ?? null,
        settings.retryPolicy?.baseDelayMs ?? null,
      ],
    );

    return rows[0] ? toQueue(rows[0]) : undefined;
  }

  async setStatus(queueId: string, projectId: string, status: QueueStatusValue): Promise<Queue | undefined> {
    const { rows } = await this.database.query<QueueRow>(
      `UPDATE ${QUEUES_TABLE}
      SET enabled = $3
      WHERE id = $1 AND project_id = $2
      RETURNING id, project_id, name, concurrency, max_attempts, timeout_ms, retry_strategy,
        retry_base_delay_ms, status, enabled, created_at`,
      [queueId, projectId, status === QueueStatus.ACTIVE],
    );

    return rows[0] ? toQueue(rows[0]) : undefined;
  }
}
