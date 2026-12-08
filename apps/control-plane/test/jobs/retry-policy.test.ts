import { describe, expect, it } from "vitest";
import {
  applyRetryJitter,
  calculateRetryDelay,
  RETRY_JITTER_RATIO,
  shouldRetry,
  type RetryPolicy,
} from "../../src/jobs/domain/retry-policy.js";

const policy = (overrides: Partial<RetryPolicy> = {}): RetryPolicy => ({
  maxAttempts: 3,
  strategy: "fixed",
  baseDelayMs: 5_000,
  maxDelayMs: 60_000,
  ...overrides,
});

describe("retry policy", () => {
  it("uses the base delay for fixed retries", () => {
    expect(calculateRetryDelay(policy(), 2)).toBe(5_000);
  });

  it("doubles the exponential delay after each failed attempt", () => {
    const exponential = policy({ strategy: "exponential" });

    expect([1, 2, 3].map((attempt) => calculateRetryDelay(exponential, attempt))).toEqual([
      5_000,
      10_000,
      20_000,
    ]);
  });

  it("caps the retry delay", () => {
    expect(
      calculateRetryDelay(policy({ strategy: "exponential", maxDelayMs: 12_000 }), 3),
    ).toBe(12_000);
  });

  it("keeps the full delay when the random source returns zero", () => {
    expect(applyRetryJitter(10_000, () => 0)).toBe(10_000);
  });

  it("shortens the delay by at most the jitter ratio and never exceeds it", () => {
    expect(applyRetryJitter(10_000, () => 1)).toBe(10_000 * (1 - RETRY_JITTER_RATIO));
    expect(applyRetryJitter(10_000, () => 0.5)).toBe(9_000);
    expect(applyRetryJitter(0, () => 0.7)).toBe(0);
  });

  it("stops retrying when the maximum attempt count is reached", () => {
    const retryPolicy = policy();

    expect(shouldRetry(retryPolicy, 2)).toBe(true);
    expect(shouldRetry(retryPolicy, 3)).toBe(false);
    expect(shouldRetry(retryPolicy, 4)).toBe(false);
  });
});
