import type { JsonValue } from "@jobs-architecture/protocol";
import type { Database, DatabaseSession } from "../../shared/database/types.js";
import type { JobEventRepository } from "../application/job-event-repository.js";
import type { JobEvent, JobEventType } from "../domain/job-event.js";
import { JOB_EVENTS_TABLE } from "./job-events-migration.js";

type JobEventRow = Readonly<{
  id: string;
  project_id: string;
  job_id: string;
  execution_id: string | null;
  type: JobEventType;
  metadata: JsonValue;
  occurred_at: Date;
}>;

const toJobEvent = (row: JobEventRow): JobEvent => ({
  id: row.id,
  projectId: row.project_id,
  jobId: row.job_id,
  executionId: row.execution_id,
  type: row.type,
  metadata: row.metadata,
  occurredAt: row.occurred_at.toISOString(),
});

export class PostgresJobEventRepository implements JobEventRepository {
  constructor(private readonly database: Database) {}

  async create(event: JobEvent, database: DatabaseSession = this.database): Promise<void> {
    await database.query(
      `INSERT INTO ${JOB_EVENTS_TABLE} (id, project_id, job_id, execution_id, type, metadata, occurred_at)
      VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [
        event.id,
        event.projectId,
        event.jobId,
        event.executionId,
        event.type,
        JSON.stringify(event.metadata),
        event.occurredAt,
      ],
    );
  }

  async listByJob(
    projectId: string,
    jobId: string,
    database: DatabaseSession = this.database,
  ): Promise<readonly JobEvent[]> {
    const { rows } = await database.query<JobEventRow>(
      `SELECT id, project_id, job_id, execution_id, type, metadata, occurred_at
      FROM ${JOB_EVENTS_TABLE}
      WHERE project_id = $1 AND job_id = $2
      ORDER BY occurred_at, id`,
      [projectId, jobId],
    );

    return rows.map(toJobEvent);
  }
}
