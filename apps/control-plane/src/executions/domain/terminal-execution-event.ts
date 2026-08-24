import { isDeepStrictEqual } from "node:util";
import type { Execution } from "./execution.js";
import { ExecutionAlreadyTerminalError } from "./errors.js";
import { ExecutionStatus, type ExecutionStatus as ExecutionStatusValue } from "./execution-status.js";

const TERMINAL_EXECUTION_STATUSES = new Set<ExecutionStatusValue>([
  ExecutionStatus.SUCCEEDED,
  ExecutionStatus.FAILED,
  ExecutionStatus.ABANDONED,
  ExecutionStatus.CANCELLED,
]);

type TerminalExecutionEventInput = Readonly<{
  execution: Execution;
  requestedStatus: ExecutionStatusValue;
  currentPayload: unknown;
  incomingPayload: unknown;
}>;

export const isDuplicateTerminalExecutionEvent = ({
  execution,
  requestedStatus,
  currentPayload,
  incomingPayload,
}: TerminalExecutionEventInput): boolean => {
  if (!TERMINAL_EXECUTION_STATUSES.has(execution.status)) {
    return false;
  }

  if (execution.status === requestedStatus && isDeepStrictEqual(currentPayload, incomingPayload)) {
    return true;
  }

  throw new ExecutionAlreadyTerminalError(execution.status, requestedStatus);
};
