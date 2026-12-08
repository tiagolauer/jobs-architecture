import { PROTOCOL_REVISION } from "@jobs-architecture/protocol";
import { createId, isResourceId } from "../../shared/ids/id.js";

export type Worker = Readonly<{
  id: string;
  projectId: string;
  name: string;
  queues: readonly string[];
  capabilities: readonly string[];
  runtimeVersion: string;
  protocolRevision: number | null;
  registeredAt: string;
  lastHeartbeat: string | null;
}>;

export type CreateWorkerInput = Readonly<{
  workerId?: string;
  projectId: string;
  name: string;
  queues: readonly string[];
  capabilities: readonly string[];
  runtimeVersion: string;
  protocolRevision?: number;
}>;

export type InvalidWorkerRegistrationError = Readonly<{
  ok: false;
  error: "INVALID_WORKER_REGISTRATION";
}>;

export type CreateWorkerResult = InvalidWorkerRegistrationError | Readonly<{ ok: true; worker: Worker }>;

const isNonEmptyString = (value: string): boolean => value.trim().length > 0;

const containsOnlyNonEmptyStrings = (values: readonly string[]): boolean => values.every(isNonEmptyString);

const isValidWorkerInput = ({ workerId, projectId, name, queues, capabilities, runtimeVersion }: CreateWorkerInput): boolean =>
  (workerId === undefined || isResourceId(workerId, "wrk")) &&
  isResourceId(projectId, "prj") &&
  isNonEmptyString(name) &&
  queues.length > 0 &&
  containsOnlyNonEmptyStrings(queues) &&
  containsOnlyNonEmptyStrings(capabilities) &&
  isNonEmptyString(runtimeVersion);

export const createWorker = (input: CreateWorkerInput): CreateWorkerResult => {
  if (!isValidWorkerInput(input)) {
    return { ok: false, error: "INVALID_WORKER_REGISTRATION" };
  }

  return {
    ok: true,
    worker: {
      id: input.workerId ?? createId("wrk"),
      projectId: input.projectId,
      name: input.name,
      queues: input.queues,
      capabilities: input.capabilities,
      runtimeVersion: input.runtimeVersion,
      protocolRevision: input.protocolRevision ?? null,
      registeredAt: new Date().toISOString(),
      lastHeartbeat: null,
    },
  };
};

export const WorkerStatus = {
  ONLINE: "online",
  OFFLINE: "offline",
} as const;

export type WorkerStatus = (typeof WorkerStatus)[keyof typeof WorkerStatus];

export const DEFAULT_WORKER_TIMEOUT_MS = 30_000;

export const speaksCurrentProtocol = (worker: Worker): boolean => worker.protocolRevision === PROTOCOL_REVISION;

export const getWorkerStatus = (
  worker: Worker,
  now = new Date(),
  timeoutMs = DEFAULT_WORKER_TIMEOUT_MS,
): WorkerStatus =>
  worker.lastHeartbeat !== null && now.getTime() - Date.parse(worker.lastHeartbeat) < timeoutMs
    ? WorkerStatus.ONLINE
    : WorkerStatus.OFFLINE;
