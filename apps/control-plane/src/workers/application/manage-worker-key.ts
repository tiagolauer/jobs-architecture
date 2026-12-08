import type { ProjectLookup } from "../../projects/application/project-lookup.js";
import { deriveWorkerKey, NO_WORKER_KEY_VERSION } from "../domain/worker-key.js";
import type { WorkerKeyRepository } from "./worker-key-repository.js";

type WorkerKeyDependencies = Readonly<{
  projectLookup: ProjectLookup;
  workerKeyRepository: WorkerKeyRepository;
  signingSecret: string | undefined;
  projectId: string;
}>;

export type IssueWorkerKeyResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "WORKER_SIGNING_NOT_CONFIGURED" }>
  | Readonly<{ ok: true; workerKey: string; version: number; rotatedAt: string }>;

export type WorkerKeyStatusResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" }>
  | Readonly<{ ok: true; configured: boolean; required: boolean; version: number }>;

export const issueWorkerKey = async ({
  projectLookup,
  workerKeyRepository,
  signingSecret,
  projectId,
  now = () => new Date(),
}: WorkerKeyDependencies & Readonly<{ now?: () => Date }>): Promise<IssueWorkerKeyResult> => {
  if (signingSecret === undefined) {
    return { ok: false, error: "WORKER_SIGNING_NOT_CONFIGURED" };
  }

  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const { version, rotatedAt } = await workerKeyRepository.rotate(projectId, now());

  return { ok: true, workerKey: deriveWorkerKey(signingSecret, projectId, version), version, rotatedAt };
};

export const getWorkerKeyStatus = async ({
  projectLookup,
  workerKeyRepository,
  signingSecret,
  projectId,
}: WorkerKeyDependencies): Promise<WorkerKeyStatusResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const configured = signingSecret !== undefined;
  const version = await workerKeyRepository.getVersion(projectId);

  return { ok: true, configured, required: configured && version > NO_WORKER_KEY_VERSION, version };
};
