import type { Database, DatabaseSession } from "../../shared/database/types.js";
import type { Worker } from "../domain/worker.js";
import type { WorkerListFilter, WorkerRepository } from "../application/worker-repository.js";
import { WORKERS_TABLE } from "./workers-migration.js";

type WorkerRow = Readonly<{
  id: string;
  project_id: string;
  name: string;
  queues: string[];
  capabilities: string[];
  runtime_version: string;
  protocol_revision: number | null;
  registered_at: Date;
  last_heartbeat: Date | null;
}>;

const toWorker = (row: WorkerRow): Worker => ({
  id: row.id,
  projectId: row.project_id,
  name: row.name,
  queues: row.queues,
  capabilities: row.capabilities,
  runtimeVersion: row.runtime_version,
  protocolRevision: row.protocol_revision,
  registeredAt: row.registered_at.toISOString(),
  lastHeartbeat: row.last_heartbeat?.toISOString() ?? null,
});

export class PostgresWorkerRepository implements WorkerRepository {
  constructor(private readonly database: Database) {}

  async create(worker: Worker, database: DatabaseSession = this.database): Promise<void> {
    await database.query(
      `INSERT INTO ${WORKERS_TABLE} (
        id, project_id, name, queues, capabilities, runtime_version, protocol_revision, registered_at, last_heartbeat
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
      ON CONFLICT (id) DO UPDATE
      SET runtime_version = EXCLUDED.runtime_version, protocol_revision = EXCLUDED.protocol_revision
      WHERE ${WORKERS_TABLE}.project_id = EXCLUDED.project_id`,
      [
        worker.id,
        worker.projectId,
        worker.name,
        worker.queues,
        worker.capabilities,
        worker.runtimeVersion,
        worker.protocolRevision,
        worker.registeredAt,
        worker.lastHeartbeat,
      ],
    );
  }

  async findById(
    projectId: string,
    workerId: string,
    database: DatabaseSession = this.database,
  ): Promise<Worker | undefined> {
    const { rows } = await database.query<WorkerRow>(
      `SELECT id, project_id, name, queues, capabilities, runtime_version, protocol_revision, registered_at, last_heartbeat
      FROM ${WORKERS_TABLE}
      WHERE project_id = $1 AND id = $2`,
      [projectId, workerId],
    );

    return rows[0] ? toWorker(rows[0]) : undefined;
  }

  async list({ projectId, heartbeatSince, heartbeatBefore, limit }: WorkerListFilter): Promise<readonly Worker[]> {
    const { rows } = await this.database.query<WorkerRow>(
      `SELECT id, project_id, name, queues, capabilities, runtime_version, protocol_revision, registered_at, last_heartbeat
      FROM ${WORKERS_TABLE}
      WHERE project_id = $1
        AND ($2::timestamptz IS NULL OR last_heartbeat > $2)
        AND ($3::timestamptz IS NULL OR last_heartbeat IS NULL OR last_heartbeat <= $3)
      ORDER BY COALESCE(last_heartbeat, registered_at) DESC, id
      LIMIT $4`,
      [projectId, heartbeatSince ?? null, heartbeatBefore ?? null, limit],
    );

    return rows.map(toWorker);
  }

  async saveLastHeartbeat(
    projectId: string,
    workerId: string,
    lastHeartbeat: string,
    database: DatabaseSession = this.database,
  ): Promise<void> {
    await database.query(
      `UPDATE ${WORKERS_TABLE}
      SET last_heartbeat = GREATEST(last_heartbeat, $3)
      WHERE project_id = $1 AND id = $2`,
      [projectId, workerId, lastHeartbeat],
    );
  }
}
