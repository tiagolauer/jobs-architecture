export const ExecutionStatus = {
  CREATED: "created",
  DISPATCHED: "dispatched",
  RUNNING: "running",
  SUCCEEDED: "succeeded",
  FAILED: "failed",
  ABANDONED: "abandoned",
  CANCELLED: "cancelled",
} as const;

export type ExecutionStatus = (typeof ExecutionStatus)[keyof typeof ExecutionStatus];

export const EXECUTION_STATUSES = Object.values(ExecutionStatus) as readonly ExecutionStatus[];
