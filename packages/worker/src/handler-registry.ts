import type { JsonValue } from "@jobs-architecture/protocol";

export const UNSUPPORTED_JOB_TYPE = "UNSUPPORTED_JOB_TYPE" as const;

export type JobHandlerContext = Readonly<{
  executionId: string;
  jobId: string;
  attempt: number;
  fencingToken: number;
  traceparent?: string;
  signal: AbortSignal;
  throwIfCancelled(): void;
}>;

export type ExecutionContext = JobHandlerContext;

export type JobHandler = (payload: JsonValue, context: JobHandlerContext) => JsonValue | Promise<JsonValue>;

export class UnsupportedJobTypeError extends Error {
  readonly code = UNSUPPORTED_JOB_TYPE;

  constructor(jobType: string) {
    super(`${UNSUPPORTED_JOB_TYPE}: ${jobType}`);
    this.name = "UnsupportedJobTypeError";
  }
}

export class HandlerRegistry {
  private readonly handlers = new Map<string, JobHandler>();

  get capabilities(): readonly string[] {
    return [...this.handlers.keys()];
  }

  register(jobType: string, handler: JobHandler): void {
    this.handlers.set(jobType, handler);
  }

  get(jobType: string): JobHandler {
    const handler = this.handlers.get(jobType);

    if (!handler) {
      throw new UnsupportedJobTypeError(jobType);
    }

    return handler;
  }
}
