export type JobBacklogEntry = Readonly<{
  projectId: string;
  queueName: string;
  status: string;
  count: number;
}>;

export type DeadLetterCount = Readonly<{
  reason: string;
  count: number;
}>;

export type PlatformState = Readonly<{
  jobBacklog: readonly JobBacklogEntry[];
  deadLetters: readonly DeadLetterCount[];
  outboxPendingEvents: number;
  outboxOldestPendingAgeSeconds: number;
  workersOnline: number;
}>;

export interface PlatformStateReader {
  read(now: Date): Promise<PlatformState>;
}

export type ReadinessCheck = Readonly<{
  name: string;
  check: () => Promise<void>;
}>;

export type ReadinessReport = Readonly<{
  ready: boolean;
  checks: Readonly<Record<string, "ok" | "failed">>;
}>;

export const runReadinessChecks = async (checks: readonly ReadinessCheck[]): Promise<ReadinessReport> => {
  const outcomes = await Promise.allSettled(checks.map(({ check }) => check()));
  const report: Record<string, "ok" | "failed"> = {};

  checks.forEach(({ name }, index) => {
    report[name] = outcomes[index]?.status === "fulfilled" ? "ok" : "failed";
  });

  return { ready: outcomes.every(({ status }) => status === "fulfilled"), checks: report };
};
