import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { Queue } from "../domain/queue.js";
import type { QueueRepository } from "./queue-repository.js";

export type ListQueuesResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" }>
  | Readonly<{ ok: true; queues: readonly Queue[] }>;

export type ListQueuesInput = Readonly<{
  projectLookup: ProjectLookup;
  queueRepository: Pick<QueueRepository, "listByProject">;
  projectId: string;
}>;

export const listQueues = async ({
  projectLookup,
  queueRepository,
  projectId,
}: ListQueuesInput): Promise<ListQueuesResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  return { ok: true, queues: await queueRepository.listByProject(projectId) };
};
