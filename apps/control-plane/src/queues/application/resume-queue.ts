import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Queue } from "../domain/queue.js";
import { QueueStatus } from "../domain/queue-status.js";
import type { QueueRepository } from "./queue-repository.js";

export type ResumeQueueResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "QUEUE_NOT_FOUND" }>
  | Readonly<{ ok: true; queue: Queue }>;

export const resumeQueue = async ({
  projectLookup,
  queueRepository,
  projectId,
  queueId,
}: Readonly<{
  projectLookup: ProjectLookup;
  queueRepository: QueueRepository;
  projectId: string;
  queueId: string;
}>): Promise<ResumeQueueResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const queue = await queueRepository.setStatus(queueId, projectId, QueueStatus.ACTIVE);

  return queue ? { ok: true, queue } : { ok: false, error: "QUEUE_NOT_FOUND" };
};
