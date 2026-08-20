import type { Queue } from "../domain/queue.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export type QueueNameAlreadyExistsError = Readonly<{
  ok: false;
  error: "QUEUE_NAME_ALREADY_EXISTS";
}>;

export type CreateQueueRepositoryResult = Readonly<{ ok: true }> | QueueNameAlreadyExistsError;

export interface QueueRepository {
  create(queue: Queue): Promise<CreateQueueRepositoryResult>;
  findByIdAndProjectId(
    queueId: string,
    projectId: string,
    database?: DatabaseSession,
  ): Promise<Queue | undefined>;
  findByNameAndProjectId(
    name: string,
    projectId: string,
    database?: DatabaseSession,
  ): Promise<Queue | undefined>;
}
