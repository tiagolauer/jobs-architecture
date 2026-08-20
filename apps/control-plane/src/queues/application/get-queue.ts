import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Queue } from "../domain/queue.js";
import type { QueueRepository } from "./queue-repository.js";

type ProjectNotFoundError = Readonly<{
  ok: false;
  error: "PROJECT_NOT_FOUND";
}>;

type QueueNotFoundError = Readonly<{
  ok: false;
  error: "QUEUE_NOT_FOUND";
}>;

export type GetQueueResult = ProjectNotFoundError | QueueNotFoundError | Readonly<{ ok: true; queue: Queue }>;

export type GetQueueInput = Readonly<{
  projectLookup: ProjectLookup;
  queueRepository: QueueRepository;
  projectId: string;
  queueId: string;
}>;

export const getQueue = async ({
  projectLookup,
  queueRepository,
  projectId,
  queueId,
}: GetQueueInput): Promise<GetQueueResult> => {
  const project = await projectLookup.getById(projectId);

  if (!project) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const queue = await queueRepository.findByIdAndProjectId(queueId, projectId);

  if (!queue) {
    return { ok: false, error: "QUEUE_NOT_FOUND" };
  }

  return { ok: true, queue };
};
