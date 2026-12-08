import { hashApiKey } from "../domain/api-key.js";
import type { ProjectApiKeyRepository } from "./project-api-key-repository.js";

export const createProjectApiKeyLookup = (
  projectApiKeyRepository: Pick<ProjectApiKeyRepository, "findProjectIdByHash">,
) => (apiKey: string): Promise<string | undefined> => projectApiKeyRepository.findProjectIdByHash(hashApiKey(apiKey));
