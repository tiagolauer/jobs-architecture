import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { createQueue as createQueueEntity } from "../domain/queue.js";
import type { CreateQueueInput, Queue } from "../domain/queue.js";
import type { QueueNameAlreadyExistsError, QueueRepository } from "./queue-repository.js";

type ProjectNotFoundError = Readonly<{
  ok: false;
  error: "PROJECT_NOT_FOUND";
}>;

export type CreateQueueResult =
  | ProjectNotFoundError
  | QueueNameAlreadyExistsError
  | Readonly<{ ok: true; queue: Queue }>;

export type CreateQueueServiceInput = Readonly<{
  projectLookup: ProjectLookup;
  queueRepository: QueueRepository;
  queue: CreateQueueInput;
}>;

export const createQueue = async ({
  projectLookup,
  queueRepository,
  queue: queueInput,
}: CreateQueueServiceInput): Promise<CreateQueueResult> => {
  const project = await projectLookup.getById(queueInput.projectId);

  if (!project) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const queue = createQueueEntity(queueInput);
  const result = await queueRepository.create(queue);

  if (!result.ok) {
    return result;
  }

  return { ok: true, queue };
};
