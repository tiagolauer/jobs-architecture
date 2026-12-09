import { randomUUID } from "node:crypto";
import {
  executionStartDecisionRoutingKey,
  type ExecutionStartDecidedMessage,
  type ExecutionStartDecision,
  type ExecutionStarted,
  type MessageBus,
} from "@jobs-architecture/protocol";
import type { JobRepository } from "../../jobs/application/job-repository.js";
import { decideExecutionStart } from "../domain/execution-start-decision.js";
import type { ExecutionRepository } from "./execution-repository.js";
import type { WorkerCompatibilityCheck } from "./handle-execution-started.js";

export type PublishExecutionStartDecisionInput = Readonly<{
  executionRepository: Pick<ExecutionRepository, "findById">;
  jobRepository: Pick<JobRepository, "findByJobId">;
  messageBus: Pick<MessageBus, "publish">;
  message: ExecutionStarted;
  now?: () => Date;
  isWorkerCompatible?: WorkerCompatibilityCheck;
}>;

export const publishExecutionStartDecision = async ({
  executionRepository,
  jobRepository,
  messageBus,
  message,
  now = () => new Date(),
  isWorkerCompatible = async () => true,
}: PublishExecutionStartDecisionInput): Promise<ExecutionStartDecision> => {
  const { executionId, jobId, projectId, workerId } = message.payload;
  const execution = await executionRepository.findById(executionId);
  const job = execution ? await jobRepository.findByJobId(execution.jobId) : undefined;
  const workerSpeaksCurrentProtocol = await isWorkerCompatible(projectId, workerId);
  const decided: ExecutionStartDecidedMessage = {
    messageId: randomUUID(),
    messageType: "execution.start.decided",
    version: 1,
    occurredAt: now().toISOString(),
    correlationId: jobId,
    payload: {
      executionId,
      jobId,
      workerId,
      decision: decideExecutionStart({
        execution,
        jobProjectId: job?.projectId,
        claim: message.payload,
        workerSpeaksCurrentProtocol,
      }),
    },
  };

  await messageBus.publish(executionStartDecisionRoutingKey(projectId, workerId), decided);

  return decided.payload.decision;
};
