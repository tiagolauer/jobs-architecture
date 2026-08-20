import type { Execution } from "../domain/execution.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export interface ExecutionRepository {
  create(execution: Execution, database?: DatabaseSession): Promise<void>;
  findById(
    executionId: string,
    database?: DatabaseSession,
    options?: Readonly<{ forUpdate?: boolean }>,
  ): Promise<Execution | undefined>;
  save(execution: Execution, database?: DatabaseSession): Promise<void>;
  listByJob(jobId: string): Promise<readonly Execution[]>;
  findLatestByJobId(
    jobId: string,
    database?: DatabaseSession,
    options?: Readonly<{ forUpdate?: boolean }>,
  ): Promise<Execution | undefined>;
  claimExpiredLease(now: string, database: DatabaseSession): Promise<Execution | undefined>;
}
