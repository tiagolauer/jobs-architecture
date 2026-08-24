export const MAX_EXECUTION_TIMEOUT_MS = 2_147_483_647;

export const assertExecutionTimeoutMs = (timeoutMs: number): void => {
  if (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > MAX_EXECUTION_TIMEOUT_MS) {
    throw new RangeError(`timeoutMs must be an integer between 1 and ${MAX_EXECUTION_TIMEOUT_MS}`);
  }
};
