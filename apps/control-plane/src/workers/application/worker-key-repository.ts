export type WorkerKeyRotation = Readonly<{
  version: number;
  rotatedAt: string;
}>;

export interface WorkerKeyRepository {
  getVersion(projectId: string): Promise<number>;
  rotate(projectId: string, rotatedAt: Date): Promise<WorkerKeyRotation>;
}
