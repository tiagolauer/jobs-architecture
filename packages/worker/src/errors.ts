export class NonRetryableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "NonRetryableError";
  }
}

export class ExecutionTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Execution exceeded timeout of ${timeoutMs}ms`);
    this.name = "ExecutionTimeoutError";
  }
}
