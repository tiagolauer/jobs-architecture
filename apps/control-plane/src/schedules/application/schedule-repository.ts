import type { Schedule } from "../domain/schedule.js";

export type CreateScheduleRecordResult =
  | Readonly<{ ok: true }>
  | Readonly<{ ok: false; error: "SCHEDULE_NAME_ALREADY_EXISTS" }>;

export type UpdateScheduleRecordResult =
  | Readonly<{ ok: true; schedule: Schedule }>
  | Readonly<{ ok: false; error: "SCHEDULE_NAME_ALREADY_EXISTS" | "SCHEDULE_NOT_FOUND" }>;

export type ScheduleAdvance = Readonly<{
  scheduleId: string;
  expectedNextRunAt: string;
  nextRunAt: string;
}> & (
  | Readonly<{ outcome: "fired"; lastRunAt: string; lastJobId: string }>
  | Readonly<{ outcome: "skipped"; skippedAt: string }>
);

export interface ScheduleRepository {
  create(schedule: Schedule): Promise<CreateScheduleRecordResult>;
  update(schedule: Schedule): Promise<UpdateScheduleRecordResult>;
  findById(projectId: string, scheduleId: string): Promise<Schedule | undefined>;
  listByProject(projectId: string): Promise<readonly Schedule[]>;
  remove(projectId: string, scheduleId: string): Promise<boolean>;
  setEnabled(projectId: string, scheduleId: string, enabled: boolean, nextRunAt: string): Promise<Schedule | undefined>;
  findDue(now: string, limit: number): Promise<readonly Schedule[]>;
  advance(advance: ScheduleAdvance): Promise<boolean>;
}
