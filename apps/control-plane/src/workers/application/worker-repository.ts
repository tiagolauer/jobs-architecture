import type { Worker } from "../domain/worker.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export interface WorkerRepository {
  create(worker: Worker, database?: DatabaseSession): Promise<void>;
  findById(projectId: string, workerId: string, database?: DatabaseSession): Promise<Worker | undefined>;
  saveLastHeartbeat(
    projectId: string,
    workerId: string,
    lastHeartbeat: string,
    database?: DatabaseSession,
  ): Promise<void>;
}
