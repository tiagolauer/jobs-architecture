import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";

export type PublicErrorCode =
  | "PROJECT_NOT_FOUND"
  | "QUEUE_NOT_FOUND"
  | "JOB_NOT_FOUND"
  | "JOB_NOT_CANCELLABLE"
  | "JOB_NOT_DISPATCHABLE"
  | "EXECUTION_NOT_FOUND"
  | "WORKER_NOT_FOUND"
  | "API_KEY_NOT_FOUND"
  | "SCHEDULE_NOT_FOUND"
  | "SCHEDULE_NAME_ALREADY_EXISTS"
  | "INVALID_CRON_EXPRESSION"
  | "INVALID_TIME_ZONE"
  | "DEAD_LETTER_NOT_FOUND"
  | "DEAD_LETTER_NOT_REPLAYABLE"
  | "WORKER_SIGNING_NOT_CONFIGURED"
  | "PROJECT_SLUG_ALREADY_EXISTS"
  | "QUEUE_NAME_ALREADY_EXISTS"
  | "IDEMPOTENCY_KEY_CONFLICT"
  | "VALIDATION_ERROR"
  | "UNAUTHORIZED"
  | "FORBIDDEN"
  | "NOT_READY"
  | "NOT_FOUND"
  | "INTERNAL_SERVER_ERROR";

const messages: Readonly<Record<PublicErrorCode, string>> = {
  PROJECT_NOT_FOUND: "Project not found",
  QUEUE_NOT_FOUND: "Queue not found",
  JOB_NOT_FOUND: "Job not found",
  JOB_NOT_CANCELLABLE: "Job cannot be cancelled",
  JOB_NOT_DISPATCHABLE: "Job cannot be dispatched",
  EXECUTION_NOT_FOUND: "Execution not found",
  WORKER_NOT_FOUND: "Worker not found",
  API_KEY_NOT_FOUND: "API key not found",
  SCHEDULE_NOT_FOUND: "Schedule not found",
  SCHEDULE_NAME_ALREADY_EXISTS: "Schedule name already exists",
  INVALID_CRON_EXPRESSION: "Cron expression is not valid",
  INVALID_TIME_ZONE: "Time zone is not a valid IANA time zone",
  DEAD_LETTER_NOT_FOUND: "Dead letter not found",
  DEAD_LETTER_NOT_REPLAYABLE: "Dead letter body was truncated and cannot be replayed",
  WORKER_SIGNING_NOT_CONFIGURED: "Worker signing is not configured on this control plane",
  PROJECT_SLUG_ALREADY_EXISTS: "Project slug already exists",
  QUEUE_NAME_ALREADY_EXISTS: "Queue name already exists",
  IDEMPOTENCY_KEY_CONFLICT: "Idempotency key conflicts with a different request",
  VALIDATION_ERROR: "Request validation failed",
  UNAUTHORIZED: "Missing or invalid credentials",
  FORBIDDEN: "Credentials do not grant access to this resource",
  NOT_READY: "Service dependencies are not ready",
  NOT_FOUND: "Route not found",
  INTERNAL_SERVER_ERROR: "Internal server error",
};

export const sendError = (
  request: FastifyRequest,
  reply: FastifyReply,
  statusCode: number,
  code: PublicErrorCode,
) => reply.code(statusCode).send({ error: { code, message: messages[code], requestId: request.id } });

const CLIENT_ERROR_MINIMUM = 400;
const SERVER_ERROR_MINIMUM = 500;

const clientErrorStatusCode = (error: unknown): number | undefined => {
  if (typeof error !== "object" || error === null) {
    return undefined;
  }

  if ("validation" in error) {
    return CLIENT_ERROR_MINIMUM;
  }

  if (!("statusCode" in error) || typeof error.statusCode !== "number") {
    return undefined;
  }

  return error.statusCode >= CLIENT_ERROR_MINIMUM && error.statusCode < SERVER_ERROR_MINIMUM
    ? error.statusCode
    : undefined;
};

export const registerErrorHandler = (app: FastifyInstance): void => {
  app.setErrorHandler((error, request, reply) => {
    const statusCode = clientErrorStatusCode(error);

    if (statusCode !== undefined) {
      return sendError(request, reply, statusCode, "VALIDATION_ERROR");
    }

    request.log.error(error);

    return sendError(request, reply, 500, "INTERNAL_SERVER_ERROR");
  });

  app.setNotFoundHandler((request, reply) => sendError(request, reply, 404, "NOT_FOUND"));
};
