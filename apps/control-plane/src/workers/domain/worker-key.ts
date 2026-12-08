import { createHmac } from "node:crypto";

const WORKER_KEY_PREFIX = "wk_";
const DERIVATION_ALGORITHM = "sha256";
const KEY_ENCODING = "base64url";
const FIRST_WORKER_KEY_VERSION = 1;

export const NO_WORKER_KEY_VERSION = 0;

export const deriveWorkerKey = (signingSecret: string, projectId: string, version: number): string =>
  `${WORKER_KEY_PREFIX}${createHmac(DERIVATION_ALGORITHM, signingSecret).update(`${projectId}:${version}`).digest(KEY_ENCODING)}`;

export const acceptedWorkerKeyVersions = (currentVersion: number): readonly number[] => {
  if (currentVersion < FIRST_WORKER_KEY_VERSION) {
    return [];
  }

  return currentVersion === FIRST_WORKER_KEY_VERSION ? [currentVersion] : [currentVersion, currentVersion - 1];
};
