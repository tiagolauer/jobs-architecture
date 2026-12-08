import {
  ExecutionNotFoundError,
  InvalidExecutionStateTransitionError,
} from "./executions/domain/errors.js";
import { InvalidJobStateTransitionError } from "./jobs/domain/errors.js";

const PERMANENT_CONSUMER_ERRORS = [
  ExecutionNotFoundError,
  InvalidExecutionStateTransitionError,
  InvalidJobStateTransitionError,
] as const;

export const classifyConsumerError = (error: unknown): "discard" | "requeue" =>
  PERMANENT_CONSUMER_ERRORS.some((permanentError) => error instanceof permanentError) ? "discard" : "requeue";
