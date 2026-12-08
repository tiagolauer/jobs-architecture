import type { Execution } from "./execution.js";
import type { ExecutionStatus } from "./execution-status.js";

export type ExecutionOutcome = Readonly<{
  status: ExecutionStatus;
  startDelaySeconds: number | undefined;
  durationSeconds: number | undefined;
}>;

const MILLISECONDS_PER_SECOND = 1_000;

const secondsBetween = (from: string | null, to: string | null): number | undefined => {
  if (from === null || to === null) {
    return undefined;
  }

  const elapsed = (Date.parse(to) - Date.parse(from)) / MILLISECONDS_PER_SECOND;

  return Number.isFinite(elapsed) && elapsed >= 0 ? elapsed : undefined;
};

export const describeExecutionOutcome = (
  execution: Pick<Execution, "createdAt" | "startedAt">,
  status: ExecutionStatus,
  finishedAt: string,
): ExecutionOutcome => ({
  status,
  startDelaySeconds: secondsBetween(execution.createdAt, execution.startedAt),
  durationSeconds: secondsBetween(execution.startedAt, finishedAt),
});
