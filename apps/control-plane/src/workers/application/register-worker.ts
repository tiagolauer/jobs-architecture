import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { createWorker } from "../domain/worker.js";
import type { CreateWorkerInput, InvalidWorkerRegistrationError, Worker } from "../domain/worker.js";
import type { WorkerRepository } from "./worker-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";

type ProjectNotFoundError = Readonly<{
  ok: false;
  error: "PROJECT_NOT_FOUND";
}>;

export type RegisterWorkerResult =
  | InvalidWorkerRegistrationError
  | ProjectNotFoundError
  | Readonly<{ ok: true; worker: Worker }>;

export type RegisterWorkerInput = Readonly<{
  projectLookup: ProjectLookup;
  workerRepository: WorkerRepository;
  worker: CreateWorkerInput;
  database?: DatabaseSession;
}>;

export const registerWorker = async ({
  projectLookup,
  workerRepository,
  worker: workerInput,
  database,
}: RegisterWorkerInput): Promise<RegisterWorkerResult> => {
  const created = createWorker(workerInput);

  if (!created.ok) {
    return created;
  }

  const project = await projectLookup.getById(created.worker.projectId, database);

  if (!project) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  await workerRepository.create(created.worker, database);

  return created;
};
