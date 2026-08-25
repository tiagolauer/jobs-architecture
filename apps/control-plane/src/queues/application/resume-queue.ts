import { prepareExecutionDispatch } from "../../executions/application/dispatch-job.js";
import type { ExecutionRepository } from "../../executions/application/execution-repository.js";
import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import type { OutboxRepository } from "../../shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../shared/outbox/application/outbox-service.js";
import type { Queue } from "../domain/queue.js";
import { QueueStatus } from "../domain/queue-status.js";
import type { QueueRepository } from "./queue-repository.js";

export type ResumeQueueDependencies = Readonly<{
  projectLookup: ProjectLookup;
  queueRepository: QueueRepository;
  jobRepository: JobRepository;
  executionRepository: ExecutionRepository;
  jobEventRepository: JobEventRepository;
  outboxRepository: OutboxRepository;
  outboxService: OutboxService;
}>;

export type ResumeQueueResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "QUEUE_NOT_FOUND" }>
  | Readonly<{ ok: true; queue: Queue; dispatched: number }>;

export const resumeQueue = async ({
  projectLookup,
  queueRepository,
  jobRepository,
  executionRepository,
  jobEventRepository,
  outboxRepository,
  outboxService,
  projectId,
  queueId,
}: ResumeQueueDependencies & Readonly<{ projectId: string; queueId: string }>): Promise<ResumeQueueResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  return outboxService.transaction(async (database) => {
    const queue = await queueRepository.findByIdAndProjectId(queueId, projectId, database, { forUpdate: true });

    if (!queue) {
      return { ok: false, error: "QUEUE_NOT_FOUND" };
    }

    const activeQueue = await queueRepository.setStatus(queueId, projectId, QueueStatus.ACTIVE, database);

    if (!activeQueue) {
      throw new Error(`Queue not found after lock: ${queueId}`);
    }

    let dispatched = 0;

    while (true) {
      const job = await jobRepository.claimPendingByQueue(queueId, database);

      if (!job) {
        return { ok: true, queue: activeQueue, dispatched };
      }

      const dispatch = prepareExecutionDispatch({
        job,
        queueName: activeQueue.name,
        timeoutMs: activeQueue.timeoutMs,
      });
      const queuedJob = await jobRepository.transitionStatus(
        job.projectId,
        job.id,
        [job.status],
        dispatch.queuedJob.status,
        database,
      );

      if (!queuedJob) {
        throw new Error(`Claimed pending job could not be queued: ${job.id}`);
      }

      await executionRepository.create(dispatch.dispatchedExecution, database);
      await jobEventRepository.create(dispatch.jobEvent, database);
      await outboxRepository.create(dispatch.event, database);
      dispatched += 1;
    }
  });
};
