import type { ProjectApiKey } from "../domain/api-key.js";

export interface ProjectApiKeyRepository {
  add(key: ProjectApiKey): Promise<void>;
  replaceAll(key: ProjectApiKey): Promise<void>;
  listByProject(projectId: string): Promise<readonly ProjectApiKey[]>;
  remove(projectId: string, keyId: string): Promise<boolean>;
  findProjectIdByHash(keyHash: string): Promise<string | undefined>;
}
