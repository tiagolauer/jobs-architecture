import { generateApiKey } from "../domain/api-key.js";
import type { ProjectApiKeyRepository } from "./project-api-key-repository.js";
import type { ProjectLookup } from "./project-lookup.js";

export type IssueProjectApiKeyResult =
  | Readonly<{ ok: false; error: "PROJECT_NOT_FOUND" }>
  | Readonly<{ ok: true; apiKey: string }>;

export type IssueProjectApiKeyInput = Readonly<{
  projectLookup: ProjectLookup;
  projectApiKeyRepository: Pick<ProjectApiKeyRepository, "save">;
  projectId: string;
  now?: Date;
}>;

export const issueProjectApiKey = async ({
  projectLookup,
  projectApiKeyRepository,
  projectId,
  now = new Date(),
}: IssueProjectApiKeyInput): Promise<IssueProjectApiKeyResult> => {
  if (!await projectLookup.getById(projectId)) {
    return { ok: false, error: "PROJECT_NOT_FOUND" };
  }

  const apiKey = generateApiKey();
  await projectApiKeyRepository.save(projectId, apiKey.hash, now.toISOString());

  return { ok: true, apiKey: apiKey.plaintext };
};
