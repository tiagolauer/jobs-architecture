import type { Queue } from "../domain/queue.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { QueueRepository } from "./queue-repository.js";

export interface QueueLookup {
  getById(projectId: string, queueId: string, database?: DatabaseSession): Promise<Queue | undefined>;
  getByName(projectId: string, name: string, database?: DatabaseSession): Promise<Queue | undefined>;
}

export const createQueueLookup = (queueRepository: QueueRepository): QueueLookup => ({
  getById: (projectId, queueId, database) => queueRepository.findByIdAndProjectId(queueId, projectId, database),
  getByName: (projectId, name, database) => queueRepository.findByNameAndProjectId(name, projectId, database),
});
