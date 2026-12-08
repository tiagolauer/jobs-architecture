import { InvalidExecutionStateTransitionError } from "./errors.js";
import { ExecutionStatus, type ExecutionStatus as ExecutionStatusValue } from "./execution-status.js";

export const EXECUTION_STATE_TRANSITIONS: Readonly<Record<ExecutionStatusValue, readonly ExecutionStatusValue[]>> = {
  [ExecutionStatus.CREATED]: [ExecutionStatus.DISPATCHED],
  [ExecutionStatus.DISPATCHED]: [ExecutionStatus.RUNNING, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED],
  [ExecutionStatus.RUNNING]: [
    ExecutionStatus.SUCCEEDED,
    ExecutionStatus.FAILED,
    ExecutionStatus.TIMED_OUT,
    ExecutionStatus.ABANDONED,
    ExecutionStatus.CANCELLED,
  ],
  [ExecutionStatus.SUCCEEDED]: [],
  [ExecutionStatus.FAILED]: [],
  [ExecutionStatus.TIMED_OUT]: [],
  [ExecutionStatus.ABANDONED]: [],
  [ExecutionStatus.CANCELLED]: [],
};

export const canTransitionExecution = (from: ExecutionStatusValue, to: ExecutionStatusValue): boolean =>
  EXECUTION_STATE_TRANSITIONS[from].includes(to);

export const transitionExecution = (
  from: ExecutionStatusValue,
  to: ExecutionStatusValue,
): ExecutionStatusValue => {
  if (!canTransitionExecution(from, to)) {
    throw new InvalidExecutionStateTransitionError(from, to);
  }

  return to;
};
