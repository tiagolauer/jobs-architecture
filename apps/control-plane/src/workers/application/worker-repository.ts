import type { Worker } from "../domain/worker.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export type WorkerListFilter = Readonly<{
  projectId: string;
  heartbeatSince?: string;
  heartbeatBefore?: string;
  limit: number;
}>;

export interface WorkerRepository {
  create(worker: Worker, database?: DatabaseSession): Promise<void>;
  findById(projectId: string, workerId: string, database?: DatabaseSession): Promise<Worker | undefined>;
  list(filter: WorkerListFilter): Promise<readonly Worker[]>;
  saveLastHeartbeat(
    projectId: string,
    workerId: string,
    lastHeartbeat: string,
    database?: DatabaseSession,
  ): Promise<void>;
}
