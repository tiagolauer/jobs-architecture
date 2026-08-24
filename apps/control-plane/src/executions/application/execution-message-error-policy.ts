import { ExecutionAlreadyTerminalError } from "../domain/errors.js";

export const classifyExecutionMessageError = (error: unknown): "discard" | "requeue" =>
  error instanceof ExecutionAlreadyTerminalError ? "discard" : "requeue";
