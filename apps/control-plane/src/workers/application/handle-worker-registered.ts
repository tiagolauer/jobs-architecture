import type { WorkerRegistered } from "@jobs-architecture/protocol";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { registerWorker } from "./register-worker.js";
import type { WorkerRepository } from "./worker-repository.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export type HandleWorkerRegisteredInput = Readonly<{
  projectLookup: ProjectLookup;
  workerRepository: WorkerRepository;
  message: WorkerRegistered;
  database?: DatabaseSession;
}>;

export const handleWorkerRegistered = async ({
  projectLookup,
  workerRepository,
  message,
  database,
}: HandleWorkerRegisteredInput): Promise<void> => {
  const result = await registerWorker({
    projectLookup,
    workerRepository,
    worker: {
      workerId: message.payload.workerId,
      projectId: message.correlationId,
      name: message.payload.name,
      queues: message.payload.queues,
      capabilities: message.payload.capabilities,
      runtimeVersion: message.payload.runtimeVersion,
      protocolRevision: message.payload.protocolRevision,
    },
    database,
  });

  if (!result.ok) {
    throw new Error(`Worker registration rejected: ${result.error}`);
  }
};
