import type { Queue } from "../domain/queue.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { QueueReadOptions, QueueRepository } from "./queue-repository.js";

export interface QueueLookup {
  getById(projectId: string, queueId: string, database?: DatabaseSession, options?: QueueReadOptions): Promise<Queue | undefined>;
  getByName(projectId: string, name: string, database?: DatabaseSession, options?: QueueReadOptions): Promise<Queue | undefined>;
}

export const createQueueLookup = (queueRepository: QueueRepository): QueueLookup => ({
  getById: (projectId, queueId, database, options) =>
    queueRepository.findByIdAndProjectId(queueId, projectId, database, options),
  getByName: (projectId, name, database, options) =>
    queueRepository.findByNameAndProjectId(name, projectId, database, options),
});
