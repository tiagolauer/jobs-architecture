import type { ProjectApiKey } from "../domain/api-key.js";
import type { ProjectApiKeyRepository } from "./project-api-key-repository.js";
import type { ProjectLookup } from "./project-lookup.js";

export type ProjectApiKeySummary = Pick<ProjectApiKey, "id" | "name" | "createdAt">;

export type ListProjectApiKeysResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" }>
  | Readonly<{ ok: true; keys: readonly ProjectApiKeySummary[] }>;

export type RevokeProjectApiKeyResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" | "API_KEY_NOT_FOUND" }>
  | Readonly<{ ok: true }>;

type ApiKeyQueryInput = Readonly<{
  projectLookup: ProjectLookup;
  projectApiKeyRepository: ProjectApiKeyRepository;
  projectId: string;
}>;

export const listProjectApiKeys = async ({
  projectLookup,
  projectApiKeyRepository,
  projectId,
}: ApiKeyQueryInput): Promise<ListProjectApiKeysResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const keys = await projectApiKeyRepository.listByProject(projectId);

  return { ok: true, keys: keys.map(({ id, name, createdAt }) => ({ id, name, createdAt })) };
};

export const revokeProjectApiKey = async ({
  projectLookup,
  projectApiKeyRepository,
  projectId,
  keyId,
}: ApiKeyQueryInput & Readonly<{ keyId: string }>): Promise<RevokeProjectApiKeyResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  return await projectApiKeyRepository.remove(projectId, keyId)
    ? { ok: true }
    : { ok: false, error: "API_KEY_NOT_FOUND" };
};
