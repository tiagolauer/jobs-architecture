import { ExecutionStartDecision } from "@jobs-architecture/protocol";
import type { Execution } from "./execution.js";
import { ExecutionStatus } from "./execution-status.js";

export type ExecutionStartClaim = Readonly<{
  jobId: string;
  projectId: string;
  workerId: string;
}>;

export type DecideExecutionStartInput = Readonly<{
  execution: Execution | undefined;
  jobProjectId: string | undefined;
  claim: ExecutionStartClaim;
  workerSpeaksCurrentProtocol?: boolean;
}>;

export const decideExecutionStart = ({
  execution,
  jobProjectId,
  claim,
  workerSpeaksCurrentProtocol = true,
}: DecideExecutionStartInput): ExecutionStartDecision => {
  if (!execution || execution.jobId !== claim.jobId || jobProjectId !== claim.projectId) {
    return ExecutionStartDecision.REJECTED;
  }

  if (execution.status === ExecutionStatus.DISPATCHED) {
    return workerSpeaksCurrentProtocol ? ExecutionStartDecision.ACCEPTED : ExecutionStartDecision.REJECTED;
  }

  return execution.status === ExecutionStatus.RUNNING && execution.workerId === claim.workerId
    ? ExecutionStartDecision.ACCEPTED
    : ExecutionStartDecision.REJECTED;
};
