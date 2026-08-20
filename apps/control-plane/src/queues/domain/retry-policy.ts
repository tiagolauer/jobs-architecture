export type RetryStrategy = "fixed" | "exponential";

export type RetryPolicy = Readonly<{
  strategy: RetryStrategy;
  baseDelayMs: number;
}>;
