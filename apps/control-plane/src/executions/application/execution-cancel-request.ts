import { createOutboxEvent, type OutboxEvent } from "../../shared/outbox/domain/outbox-event.js";

export type ExecutionCancelRequestInput = Readonly<{
  projectId: string;
  jobId: string;
  executionId: string;
  workerId: string;
  occurredAt: Date;
}>;

export const createExecutionCancelRequestEvent = ({
  projectId,
  jobId,
  executionId,
  workerId,
  occurredAt,
}: ExecutionCancelRequestInput): OutboxEvent => createOutboxEvent({
  eventType: "execution.cancel.requested",
  aggregateType: "execution",
  aggregateId: executionId,
  projectId,
  payload: {
    messageId: `cancel:${executionId}`,
    messageType: "execution.cancel.requested",
    version: 1,
    occurredAt: occurredAt.toISOString(),
    correlationId: jobId,
    payload: {
      executionId,
      jobId,
      workerId,
      reason: "user_requested",
    },
  },
});
