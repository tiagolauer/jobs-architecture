import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Worker } from "../domain/worker.js";
import type { WorkerRepository } from "./worker-repository.js";

export type GetWorkerResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "WORKER_NOT_FOUND" }>
  | Readonly<{ ok: true; worker: Worker }>;

export type GetWorkerInput = Readonly<{
  projectLookup: ProjectLookup;
  workerRepository: Pick<WorkerRepository, "findById">;
  projectId: string;
  workerId: string;
}>;

export const getWorker = async ({
  projectLookup,
  workerRepository,
  projectId,
  workerId,
}: GetWorkerInput): Promise<GetWorkerResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const worker = await workerRepository.findById(projectId, workerId);

  return worker ? { ok: true, worker } : { ok: false, error: "WORKER_NOT_FOUND" };
};
