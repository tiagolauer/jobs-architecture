import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { assertExecutionTimeoutMs } from "../../shared/execution-timeout.js";
import type { Queue, QueueSettingsPatch } from "../domain/queue.js";
import type { QueueRepository } from "./queue-repository.js";

export type UpdateQueueResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "QUEUE_NOT_FOUND" }>
  | Readonly<{ ok: true; queue: Queue }>;

export type UpdateQueueInput = Readonly<{
  projectLookup: ProjectLookup;
  queueRepository: Pick<QueueRepository, "updateSettings">;
  projectId: string;
  queueId: string;
  settings: QueueSettingsPatch;
}>;

export const updateQueue = async ({
  projectLookup,
  queueRepository,
  projectId,
  queueId,
  settings,
}: UpdateQueueInput): Promise<UpdateQueueResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  if (settings.timeoutMs !== undefined) {
    assertExecutionTimeoutMs(settings.timeoutMs);
  }

  const queue = await queueRepository.updateSettings(queueId, projectId, settings);

  return queue ? { ok: true, queue } : { ok: false, error: "QUEUE_NOT_FOUND" };
};
