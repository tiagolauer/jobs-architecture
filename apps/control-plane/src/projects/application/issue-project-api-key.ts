import { createProjectApiKey, DEFAULT_API_KEY_NAME, generateApiKey } from "../domain/api-key.js";
import type { ProjectApiKeyRepository } from "./project-api-key-repository.js";
import type { ProjectLookup } from "./project-lookup.js";

export const ApiKeyIssueMode = {
  ADD: "add",
  REPLACE_ALL: "replace_all",
} as const;

export type ApiKeyIssueMode = (typeof ApiKeyIssueMode)[keyof typeof ApiKeyIssueMode];

export type IssueProjectApiKeyResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" }>
  | Readonly<{ ok: true; apiKey: string; id: string; name: string; createdAt: string }>;

export type IssueProjectApiKeyInput = Readonly<{
  projectLookup: ProjectLookup;
  projectApiKeyRepository: Pick<ProjectApiKeyRepository, "add" | "replaceAll">;
  projectId: string;
  name?: string;
  mode?: ApiKeyIssueMode;
  now?: Date;
}>;

export const issueProjectApiKey = async ({
  projectLookup,
  projectApiKeyRepository,
  projectId,
  name = DEFAULT_API_KEY_NAME,
  mode = ApiKeyIssueMode.REPLACE_ALL,
  now = new Date(),
}: IssueProjectApiKeyInput): Promise<IssueProjectApiKeyResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const generated = generateApiKey();
  const key = createProjectApiKey(projectId, name, generated.hash, now);

  if (mode === ApiKeyIssueMode.ADD) {
    await projectApiKeyRepository.add(key);
  } else {
    await projectApiKeyRepository.replaceAll(key);
  }

  return { ok: true, apiKey: generated.plaintext, id: key.id, name: key.name, createdAt: key.createdAt };
};
