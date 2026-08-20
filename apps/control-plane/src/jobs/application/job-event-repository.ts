import type { DatabaseSession } from "../../shared/database/types.js";
import type { JobEvent } from "../domain/job-event.js";

export interface JobEventRepository {
  create(event: JobEvent, database?: DatabaseSession): Promise<void>;
  listByJob(projectId: string, jobId: string, database?: DatabaseSession): Promise<readonly JobEvent[]>;
}
