import type { Execution } from "./execution.js";
import type { ExecutionStatus } from "./execution-status.js";

export const ExecutionFinishSource = {
  WORKER_REPORT: "worker_report",
  LEASE_EXPIRED: "lease_expired",
  UNDELIVERABLE: "undeliverable",
} as const;

export type ExecutionFinishSource = (typeof ExecutionFinishSource)[keyof typeof ExecutionFinishSource];

export type ExecutionOwner = Readonly<{
  projectId: string;
  queueId: string;
}>;

export type ExecutionOutcome = ExecutionOwner & Readonly<{
  status: ExecutionStatus;
  source: ExecutionFinishSource;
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
  { projectId, queueId }: ExecutionOwner,
  status: ExecutionStatus,
  finishedAt: string,
  source: ExecutionFinishSource = ExecutionFinishSource.WORKER_REPORT,
): ExecutionOutcome => ({
  projectId,
  queueId,
  status,
  source,
  startDelaySeconds: secondsBetween(execution.createdAt, execution.startedAt),
  durationSeconds: secondsBetween(execution.startedAt, finishedAt),
});
