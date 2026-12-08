export interface ProjectApiKeyRepository {
  save(projectId: string, keyHash: string, createdAt: string): Promise<void>;
  findProjectIdByHash(keyHash: string): Promise<string | undefined>;
}
