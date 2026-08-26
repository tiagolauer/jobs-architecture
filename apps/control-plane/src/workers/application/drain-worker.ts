import { randomUUID } from "node:crypto";
import type { MessageBus, MessageEnvelope } from "@jobs-architecture/protocol";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { WorkerRepository } from "./worker-repository.js";

type WorkerDrainRequestedPayload = Readonly<{
  workerId: string;
  reason: "operator_requested";
}>;

export type DrainWorkerResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "WORKER_NOT_FOUND" }>
  | Readonly<{ ok: true; workerId: string }>;

export const drainWorker = async ({
  projectLookup,
  workerRepository,
  messageBus,
  projectId,
  workerId,
}: Readonly<{
  projectLookup: ProjectLookup;
  workerRepository: WorkerRepository;
  messageBus: MessageBus;
  projectId: string;
  workerId: string;
}>): Promise<DrainWorkerResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  if (!await workerRepository.findById(projectId, workerId)) {
    return { ok: false, error: "WORKER_NOT_FOUND" };
  }

  const occurredAt = new Date().toISOString();
  const message: MessageEnvelope<WorkerDrainRequestedPayload, "worker.drain.requested"> = {
    messageId: randomUUID(),
    messageType: "worker.drain.requested",
    version: 1,
    occurredAt,
    correlationId: workerId,
    payload: { workerId, reason: "operator_requested" },
  };
  await messageBus.publish(`project.${projectId}.worker.${workerId}.drain`, message);

  return { ok: true, workerId };
};
