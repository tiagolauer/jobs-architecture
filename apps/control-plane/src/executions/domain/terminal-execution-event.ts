import { isDeepStrictEqual } from "node:util";
import type { Execution } from "./execution.js";
import { ExecutionStatus, type ExecutionStatus as ExecutionStatusValue } from "./execution-status.js";

const TERMINAL_EXECUTION_STATUSES = new Set<ExecutionStatusValue>([
  ExecutionStatus.SUCCEEDED,
  ExecutionStatus.FAILED,
  ExecutionStatus.TIMED_OUT,
  ExecutionStatus.ABANDONED,
  ExecutionStatus.CANCELLED,
]);

type TerminalExecutionEventInput = Readonly<{
  execution: Execution;
  requestedStatus: ExecutionStatusValue;
  currentPayload: unknown;
  incomingPayload: unknown;
}>;

type TerminalExecutionEventDisposition = "apply" | "duplicate" | "conflict";

export const classifyTerminalExecutionEvent = ({
  execution,
  requestedStatus,
  currentPayload,
  incomingPayload,
}: TerminalExecutionEventInput): TerminalExecutionEventDisposition => {
  if (!TERMINAL_EXECUTION_STATUSES.has(execution.status)) {
    return "apply";
  }

  if (execution.status === requestedStatus && isDeepStrictEqual(currentPayload, incomingPayload)) {
    return "duplicate";
  }

  return "conflict";
};
