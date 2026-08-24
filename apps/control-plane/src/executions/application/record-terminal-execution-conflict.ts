import type { JobEventRepository } from "../../jobs/application/job-event-repository.js";
import { createJobEvent, JobEventType } from "../../jobs/domain/job-event.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { ExecutionStatus } from "../domain/execution-status.js";

type RecordTerminalExecutionConflictInput = Readonly<{
  jobEventRepository: JobEventRepository;
  projectId: string;
  jobId: string;
  executionId: string;
  currentStatus: ExecutionStatus;
  requestedStatus: ExecutionStatus;
  messageId: string;
  originalOccurredAt: string;
  processedAt: Date;
  database?: DatabaseSession;
}>;

export const recordTerminalExecutionConflict = async ({
  jobEventRepository,
  projectId,
  jobId,
  executionId,
  currentStatus,
  requestedStatus,
  messageId,
  originalOccurredAt,
  processedAt,
  database,
}: RecordTerminalExecutionConflictInput): Promise<void> => jobEventRepository.create(createJobEvent({
  projectId,
  jobId,
  executionId,
  type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
  metadata: { currentStatus, requestedStatus, messageId, originalOccurredAt },
  occurredAt: processedAt.toISOString(),
}), database);
