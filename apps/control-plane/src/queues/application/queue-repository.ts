import type { Queue, QueueSettingsPatch } from "../domain/queue.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { QueueStatus } from "../domain/queue-status.js";

export type QueueReadOptions = Readonly<{ forUpdate?: boolean }>;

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
    options?: QueueReadOptions,
  ): Promise<Queue | undefined>;
  findByNameAndProjectId(
    name: string,
    projectId: string,
    database?: DatabaseSession,
    options?: QueueReadOptions,
  ): Promise<Queue | undefined>;
  setStatus(queueId: string, projectId: string, status: QueueStatus): Promise<Queue | undefined>;
  updateSettings(queueId: string, projectId: string, settings: QueueSettingsPatch): Promise<Queue | undefined>;
  listByProject(projectId: string): Promise<readonly Queue[]>;
}
