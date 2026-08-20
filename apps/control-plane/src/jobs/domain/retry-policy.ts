export type RetryPolicy = Readonly<{
  maxAttempts: number;
  strategy: "fixed" | "exponential";
  baseDelayMs: number;
  maxDelayMs: number;
}>;

export const MAX_RETRY_DELAY_MS = 300_000;

export const calculateRetryDelay = (policy: RetryPolicy, failedAttempt: number): number => {
  const delay =
    policy.strategy === "fixed" ? policy.baseDelayMs : policy.baseDelayMs * 2 ** (failedAttempt - 1);

  return Math.min(delay, policy.maxDelayMs);
};

export const shouldRetry = (policy: RetryPolicy, failedAttempt: number): boolean =>
  failedAttempt < policy.maxAttempts;
