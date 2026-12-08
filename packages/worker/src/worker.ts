import { randomUUID } from "node:crypto";
import { HandlerRegistry, type JobHandler } from "./handler-registry.js";
import { WorkerRuntime, type WorkerState } from "./runtime.js";
import { RabbitMqWorkerTransport, type WorkerTransport } from "./transport.js";

export type CreateWorkerInput = Readonly<{
  projectId: string;
  name: string;
  queues: readonly string[];
  transport?: WorkerTransport;
  workerKey?: string;
  concurrency?: number;
  heartbeatIntervalMs?: number;
  gracePeriodMs?: number;
  reportRetryDelaysMs?: readonly number[];
  startDecisionTimeoutMs?: number;
  sleep?: (delayMs: number) => Promise<void>;
}>;

export type Worker = Readonly<{
  handle(jobType: string, handler: JobHandler): Worker;
  start(): Promise<void>;
  shutdown(): Promise<void>;
  state(): WorkerState;
  capabilities(): readonly string[];
}>;

export const createWorker = ({
  projectId,
  name,
  queues,
  transport,
  workerKey = process.env.RUNNER_WORKER_KEY,
  concurrency,
  heartbeatIntervalMs,
  gracePeriodMs,
  reportRetryDelaysMs,
  startDecisionTimeoutMs,
  sleep,
}: CreateWorkerInput): Worker => {
  const registry = new HandlerRegistry();
  const runtime = new WorkerRuntime({
    workerId: `wrk_${randomUUID()}`,
    projectId,
    name,
    queues,
    registry,
    transport: transport ?? new RabbitMqWorkerTransport({
      url: process.env.RABBITMQ_URL ?? "",
      ...(workerKey ? { workerKey } : {}),
    }),
    concurrency,
    heartbeatIntervalMs,
    gracePeriodMs,
    reportRetryDelaysMs,
    startDecisionTimeoutMs,
    sleep,
  });
  const worker: Worker = {
    handle: (jobType, handler) => {
      registry.register(jobType, handler);
      return worker;
    },
    start: async () => runtime.start(),
    shutdown: async () => runtime.shutdown(),
    state: () => runtime.state,
    capabilities: () => registry.capabilities,
  };

  return worker;
};
