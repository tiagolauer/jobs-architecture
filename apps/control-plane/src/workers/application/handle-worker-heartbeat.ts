import type { WorkerHeartbeat } from "@jobs-architecture/protocol";
import type { ExecutionRepository } from "../../executions/application/execution-repository.js";
import {
  calculateLeaseExpiration,
  canRenewExecutionLease,
  DEFAULT_LEASE_DURATION_MS,
} from "../../executions/domain/execution-lease.js";
import type { DatabaseSession } from "../../shared/database/types.js";
import type { WorkerRepository } from "./worker-repository.js";

export type HandleWorkerHeartbeatInput = Readonly<{
  workerRepository: WorkerRepository;
  executionRepository: ExecutionRepository;
  message: WorkerHeartbeat;
  database?: DatabaseSession;
  now?: () => Date;
  leaseDurationMs?: number;
}>;

export const handleWorkerHeartbeat = async ({
  workerRepository,
  executionRepository,
  message,
  database,
  now = () => new Date(),
  leaseDurationMs = DEFAULT_LEASE_DURATION_MS,
}: HandleWorkerHeartbeatInput): Promise<void> => {
  const worker = await workerRepository.findById(
    message.correlationId,
    message.payload.workerId,
    database,
  );

  if (!worker) {
    throw new Error(`Worker not found: ${message.payload.workerId}`);
  }

  const receivedAt = now();
  await workerRepository.saveLastHeartbeat(
    worker.projectId,
    worker.id,
    message.payload.timestamp,
    database,
  );

  for (const activeExecution of message.payload.activeExecutions) {
    const execution = await executionRepository.findById(
      activeExecution.executionId,
      database,
      { forUpdate: true },
    );

    if (!execution || !canRenewExecutionLease(
      execution,
      worker.id,
      activeExecution.leaseId,
      activeExecution.fencingToken,
    )) {
      continue;
    }

    await executionRepository.save({
      ...execution,
      leaseExpiresAt: calculateLeaseExpiration(receivedAt, leaseDurationMs),
    }, database);
  }
};
