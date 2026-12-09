import type { JobOptions, JsonValue } from "../../jobs/domain/job.js";
import type { Database } from "../../shared/database/types.js";
import type {
  CreateScheduleRecordResult,
  ScheduleAdvance,
  ScheduleRepository,
  UpdateScheduleRecordResult,
} from "../application/schedule-repository.js";
import { OVERLAP_POLICIES, OverlapPolicy, type Schedule } from "../domain/schedule.js";
import { SCHEDULES_PROJECT_ID_NAME_UNIQUE_CONSTRAINT, SCHEDULES_TABLE } from "./schedules-migration.js";

type ScheduleRow = Readonly<{
  id: string;
  project_id: string;
  queue_id: string;
  name: string;
  cron: string;
  time_zone: string;
  overlap_policy: string;
  job_type: string;
  payload: JsonValue;
  options: JobOptions;
  enabled: boolean;
  next_run_at: Date;
  last_run_at: Date | null;
  last_job_id: string | null;
  last_skipped_at: Date | null;
  created_at: Date;
}>;

const UNIQUE_VIOLATION = "23505";
const COLUMNS = `id, project_id, queue_id, name, cron, time_zone, overlap_policy, job_type, payload, options, enabled,
        next_run_at, last_run_at, last_job_id, last_skipped_at, created_at`;

const toOverlapPolicy = (value: string): OverlapPolicy =>
  OVERLAP_POLICIES.find((policy) => policy === value) ?? OverlapPolicy.ALLOW;

const toSchedule = (row: ScheduleRow): Schedule => ({
  id: row.id,
  projectId: row.project_id,
  queueId: row.queue_id,
  name: row.name,
  cron: row.cron,
  timeZone: row.time_zone,
  overlapPolicy: toOverlapPolicy(row.overlap_policy),
  jobType: row.job_type,
  payload: row.payload,
  options: row.options,
  enabled: row.enabled,
  nextRunAt: row.next_run_at.toISOString(),
  lastRunAt: row.last_run_at?.toISOString() ?? null,
  lastJobId: row.last_job_id,
  lastSkippedAt: row.last_skipped_at?.toISOString() ?? null,
  createdAt: row.created_at.toISOString(),
});

const isNameViolation = (error: unknown): boolean =>
  typeof error === "object" &&
  error !== null &&
  "code" in error &&
  error.code === UNIQUE_VIOLATION &&
  "constraint" in error &&
  error.constraint === SCHEDULES_PROJECT_ID_NAME_UNIQUE_CONSTRAINT;

export class PostgresScheduleRepository implements ScheduleRepository {
  constructor(private readonly database: Database) {}

  async create(schedule: Schedule): Promise<CreateScheduleRecordResult> {
    try {
      await this.database.query(
        `INSERT INTO ${SCHEDULES_TABLE} (${COLUMNS})
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
        [
          schedule.id,
          schedule.projectId,
          schedule.queueId,
          schedule.name,
          schedule.cron,
          schedule.timeZone,
          schedule.overlapPolicy,
          schedule.jobType,
          JSON.stringify(schedule.payload),
          JSON.stringify(schedule.options),
          schedule.enabled,
          schedule.nextRunAt,
          schedule.lastRunAt,
          schedule.lastJobId,
          schedule.lastSkippedAt,
          schedule.createdAt,
        ],
      );
    } catch (error) {
      if (isNameViolation(error)) {
        return { ok: false, error: "SCHEDULE_NAME_ALREADY_EXISTS" };
      }

      throw error;
    }

    return { ok: true };
  }

  async update(schedule: Schedule): Promise<UpdateScheduleRecordResult> {
    let rows: readonly ScheduleRow[];

    try {
      ({ rows } = await this.database.query<ScheduleRow>(
        `UPDATE ${SCHEDULES_TABLE}
        SET queue_id = $3, name = $4, cron = $5, time_zone = $6, overlap_policy = $7,
          job_type = $8, payload = $9, options = $10, next_run_at = $11
        WHERE project_id = $1 AND id = $2
        RETURNING ${COLUMNS}`,
        [
          schedule.projectId,
          schedule.id,
          schedule.queueId,
          schedule.name,
          schedule.cron,
          schedule.timeZone,
          schedule.overlapPolicy,
          schedule.jobType,
          JSON.stringify(schedule.payload),
          JSON.stringify(schedule.options),
          schedule.nextRunAt,
        ],
      ));
    } catch (error) {
      if (isNameViolation(error)) {
        return { ok: false, error: "SCHEDULE_NAME_ALREADY_EXISTS" };
      }

      throw error;
    }

    return rows[0] ? { ok: true, schedule: toSchedule(rows[0]) } : { ok: false, error: "SCHEDULE_NOT_FOUND" };
  }

  async findById(projectId: string, scheduleId: string): Promise<Schedule | undefined> {
    const { rows } = await this.database.query<ScheduleRow>(
      `SELECT ${COLUMNS} FROM ${SCHEDULES_TABLE} WHERE project_id = $1 AND id = $2`,
      [projectId, scheduleId],
    );

    return rows[0] ? toSchedule(rows[0]) : undefined;
  }

  async listByProject(projectId: string): Promise<readonly Schedule[]> {
    const { rows } = await this.database.query<ScheduleRow>(
      `SELECT ${COLUMNS} FROM ${SCHEDULES_TABLE} WHERE project_id = $1 ORDER BY name`,
      [projectId],
    );

    return rows.map(toSchedule);
  }

  async remove(projectId: string, scheduleId: string): Promise<boolean> {
    const { rowCount } = await this.database.query(
      `DELETE FROM ${SCHEDULES_TABLE} WHERE project_id = $1 AND id = $2`,
      [projectId, scheduleId],
    );

    return (rowCount ?? 0) > 0;
  }

  async setEnabled(
    projectId: string,
    scheduleId: string,
    enabled: boolean,
    nextRunAt: string,
  ): Promise<Schedule | undefined> {
    const { rows } = await this.database.query<ScheduleRow>(
      `UPDATE ${SCHEDULES_TABLE}
      SET enabled = $3, next_run_at = $4
      WHERE project_id = $1 AND id = $2
      RETURNING ${COLUMNS}`,
      [projectId, scheduleId, enabled, nextRunAt],
    );

    return rows[0] ? toSchedule(rows[0]) : undefined;
  }

  async findDue(now: string, limit: number): Promise<readonly Schedule[]> {
    const { rows } = await this.database.query<ScheduleRow>(
      `SELECT ${COLUMNS}
      FROM ${SCHEDULES_TABLE}
      WHERE enabled AND next_run_at <= $1
      ORDER BY next_run_at, id
      LIMIT $2`,
      [now, limit],
    );

    return rows.map(toSchedule);
  }

  async advance(advance: ScheduleAdvance): Promise<boolean> {
    const { rowCount } = advance.outcome === "fired"
      ? await this.database.query(
        `UPDATE ${SCHEDULES_TABLE}
        SET next_run_at = $3, last_run_at = $4, last_job_id = $5
        WHERE id = $1 AND next_run_at = $2`,
        [advance.scheduleId, advance.expectedNextRunAt, advance.nextRunAt, advance.lastRunAt, advance.lastJobId],
      )
      : await this.database.query(
        `UPDATE ${SCHEDULES_TABLE}
        SET next_run_at = $3, last_skipped_at = $4
        WHERE id = $1 AND next_run_at = $2`,
        [advance.scheduleId, advance.expectedNextRunAt, advance.nextRunAt, advance.skippedAt],
      );

    return (rowCount ?? 0) > 0;
  }
}
