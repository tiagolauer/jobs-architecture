import type { Job } from "../domain/job.js";
import type { JobStatus } from "../domain/job-status.js";
import type { DatabaseSession } from "../../shared/database/types.js";

export type IdempotencyRecord = Readonly<{
  projectId: string;
  key: string;
  requestHash: string;
  createdAt: string;
}>;

export type CreateIdempotentlyResult =
  | Readonly<{ ok: true; job: Job; created: boolean }>
  | Readonly<{ ok: false; error: "IDEMPOTENCY_KEY_CONFLICT" }>;

export type PendingQueueCandidate = Readonly<{
  projectId: string;
  queueId: string;
}>;

export type JobListCursor = Readonly<{
  createdAt: string;
  id: string;
}>;

export type JobListFilter = Readonly<{
  projectId: string;
  status?: JobStatus;
  queueId?: string;
  after?: JobListCursor;
  limit: number;
}>;

export interface JobRepository {
  create(job: Job): Promise<void>;
  save(job: Job, database?: DatabaseSession): Promise<void>;
  transitionStatus(
    projectId: string,
    jobId: string,
    expectedStatuses: readonly JobStatus[],
    status: JobStatus,
    database?: DatabaseSession,
  ): Promise<Job | undefined>;
  createIdempotently(job: Job, idempotency: IdempotencyRecord): Promise<CreateIdempotentlyResult>;
  findById(projectId: string, jobId: string): Promise<Job | undefined>;
  findByJobId(jobId: string, database?: DatabaseSession): Promise<Job | undefined>;
  list(filter: JobListFilter): Promise<readonly Job[]>;
  countSlotHoldingByQueue(queueId: string, database: DatabaseSession): Promise<number>;
  hasPendingAhead(job: Pick<Job, "id" | "queueId" | "createdAt" | "options">, database: DatabaseSession): Promise<boolean>;
  findPendingQueueCandidate(database: DatabaseSession): Promise<PendingQueueCandidate | undefined>;
  claimPendingForActiveQueue(queueId: string, database: DatabaseSession): Promise<Job | undefined>;
  claimDueRetry(now: string, database: DatabaseSession): Promise<Job | undefined>;
}
