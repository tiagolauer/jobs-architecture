import { createId } from "../../shared/ids/id.js";
import type { JsonValue } from "@jobs-architecture/protocol";
import { ExecutionStatus, type ExecutionStatus as ExecutionStatusValue } from "./execution-status.js";

export type ExecutionError = Readonly<{
  type: string;
  message: string;
  retryable: boolean;
}>;

export type Execution = Readonly<{
  id: string;
  jobId: string;
  attempt: number;
  status: ExecutionStatusValue;
  workerId: string | null;
  startedAt: string | null;
  finishedAt: string | null;
  leaseId: string;
  leaseExpiresAt: string | null;
  fencingToken: number;
  result: JsonValue | null;
  error: ExecutionError | null;
  createdAt: string;
}>;

export type CreateExecutionInput = Readonly<{
  jobId: string;
  attempt?: number;
}>;

export const createExecution = ({ jobId, attempt = 1 }: CreateExecutionInput): Execution => ({
  id: createId("exe"),
  jobId,
  attempt,
  status: ExecutionStatus.CREATED,
  workerId: null,
  startedAt: null,
  finishedAt: null,
  leaseId: createId("lease"),
  leaseExpiresAt: null,
  fencingToken: attempt,
  result: null,
  error: null,
  createdAt: new Date().toISOString(),
});
