import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { DEFAULT_WORKER_TIMEOUT_MS, WorkerStatus, type Worker } from "../domain/worker.js";
import type { WorkerRepository } from "./worker-repository.js";

export type ListWorkersResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" }>
  | Readonly<{ ok: true; workers: readonly Worker[] }>;

export type ListWorkersInput = Readonly<{
  projectLookup: ProjectLookup;
  workerRepository: Pick<WorkerRepository, "list">;
  projectId: string;
  status?: WorkerStatus;
  limit: number;
  now?: Date;
}>;

export const listWorkers = async ({
  projectLookup,
  workerRepository,
  projectId,
  status,
  limit,
  now = new Date(),
}: ListWorkersInput): Promise<ListWorkersResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const heartbeatCutoff = new Date(now.getTime() - DEFAULT_WORKER_TIMEOUT_MS).toISOString();
  const workers = await workerRepository.list({
    projectId,
    heartbeatSince: status === WorkerStatus.ONLINE ? heartbeatCutoff : undefined,
    heartbeatBefore: status === WorkerStatus.OFFLINE ? heartbeatCutoff : undefined,
    limit,
  });

  return { ok: true, workers };
};
