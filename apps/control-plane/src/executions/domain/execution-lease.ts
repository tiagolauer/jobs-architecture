import type { Execution } from "./execution.js";
import { ExecutionStatus } from "./execution-status.js";

export const DEFAULT_LEASE_DURATION_MS = 30_000;

export const calculateLeaseExpiration = (
  now: Date,
  leaseDurationMs = DEFAULT_LEASE_DURATION_MS,
): string => new Date(now.getTime() + leaseDurationMs).toISOString();

export const canRenewExecutionLease = (
  execution: Execution,
  workerId: string,
  leaseId: string,
  fencingToken: number,
): boolean =>
  execution.status === ExecutionStatus.RUNNING &&
  execution.workerId === workerId &&
  execution.leaseId === leaseId &&
  execution.fencingToken === fencingToken;
