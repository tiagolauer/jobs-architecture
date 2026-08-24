import type { ExecutionStatus } from "./execution-status.js";

export const INVALID_EXECUTION_STATE_TRANSITION = "INVALID_EXECUTION_STATE_TRANSITION" as const;

export class InvalidExecutionStateTransitionError extends Error {
  readonly code = INVALID_EXECUTION_STATE_TRANSITION;
  readonly from: ExecutionStatus;
  readonly to: ExecutionStatus;

  constructor(from: ExecutionStatus, to: ExecutionStatus) {
    super(`${INVALID_EXECUTION_STATE_TRANSITION}: ${from} -> ${to}`);
    this.name = "InvalidExecutionStateTransitionError";
    this.from = from;
    this.to = to;
  }
}
