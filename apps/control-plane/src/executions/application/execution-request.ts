import type { Job } from "../../jobs/domain/job.js";
import { assertExecutionTimeoutMs } from "../../shared/execution-timeout.js";
import { createOutboxEvent, type OutboxEvent } from "../../shared/outbox/domain/outbox-event.js";
import type { Execution } from "../domain/execution.js";

export type ExecutionRequestInput = Readonly<{
  job: Job;
  execution: Execution;
  queueName: string;
  timeoutMs: number;
  messageId?: string;
  occurredAt?: Date;
}>;

export const createExecutionRequestedEvent = ({
  job,
  execution,
  queueName,
  timeoutMs,
  messageId = execution.id,
  occurredAt = new Date(),
}: ExecutionRequestInput): OutboxEvent => {
  const executionTimeoutMs = job.options.timeoutMs ?? timeoutMs;
  assertExecutionTimeoutMs(executionTimeoutMs);

  return createOutboxEvent({
    eventType: "execution.requested",
    aggregateType: "execution",
    aggregateId: execution.id,
    projectId: job.projectId,
    payload: {
      messageId,
      messageType: "execution.requested",
      version: 1,
      occurredAt: occurredAt.toISOString(),
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        jobId: job.id,
        jobType: job.type,
        queue: queueName,
        attempt: execution.attempt,
        timeoutMs: executionTimeoutMs,
        leaseId: execution.leaseId,
        fencingToken: execution.fencingToken,
        payload: job.payload,
        ...(job.options.traceparent === undefined ? {} : { traceparent: job.options.traceparent }),
      },
    },
  });
};
