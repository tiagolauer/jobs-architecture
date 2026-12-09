import type { FastifyInstance } from "fastify";
import { sendError } from "../../shared/http/error-handler.js";
import { pageSizeQuerySchema, parsePageSize } from "../../shared/http/pagination.js";
import { isResourceId } from "../../shared/ids/id.js";
import type { DeadLetterRepository } from "../application/dead-letter-repository.js";
import { replayDeadLetter, type DeadLetterRepublication } from "../application/replay-dead-letter.js";
import type { DeadLetter } from "../domain/dead-letter.js";

type ListDeadLettersQuery = Readonly<{
  limit?: string;
  reason?: string;
  messageType?: string;
  projectId?: string;
  since?: string;
}>;

type DeadLetterParams = Readonly<{ deadLetterId: string }>;

export type DeadLetterRoutesDependencies = Readonly<{
  deadLetterRepository: DeadLetterRepository;
  republishDeadLetter?: (publication: DeadLetterRepublication) => Promise<void>;
}>;

const MAX_FILTER_LENGTH = 200;

const listDeadLettersQuerySchema = {
  type: "object",
  additionalProperties: false,
  properties: {
    limit: pageSizeQuerySchema,
    reason: { type: "string", minLength: 1, maxLength: MAX_FILTER_LENGTH },
    messageType: { type: "string", minLength: 1, maxLength: MAX_FILTER_LENGTH },
    projectId: { type: "string", minLength: 1, maxLength: MAX_FILTER_LENGTH },
    since: { type: "string", format: "date-time" },
  },
};

const REPLAY_ERROR_STATUS = {
  DEAD_LETTER_NOT_FOUND: 404,
  DEAD_LETTER_NOT_REPLAYABLE: 409,
} as const;

const toResponse = ({ signature, ...deadLetter }: DeadLetter) => ({ ...deadLetter, signed: signature !== null });

export const registerDeadLetterRoutes = (
  app: FastifyInstance,
  { deadLetterRepository, republishDeadLetter }: DeadLetterRoutesDependencies,
): void => {
  app.get<{ Querystring: ListDeadLettersQuery }>(
    "/api/v1/dead-letters",
    { schema: { querystring: listDeadLettersQuerySchema } },
    async (request, reply) => {
      const pageSize = parsePageSize(request.query.limit);

      if (!pageSize.ok) {
        return sendError(request, reply, 400, "VALIDATION_ERROR");
      }

      const { reason, messageType, projectId, since } = request.query;
      const deadLetters = await deadLetterRepository.list({
        reason,
        messageType,
        projectId,
        receivedSince: since === undefined ? undefined : new Date(since).toISOString(),
        limit: pageSize.limit,
      });

      return { deadLetters: deadLetters.map(toResponse) };
    },
  );

  if (!republishDeadLetter) {
    return;
  }

  app.post<{ Params: DeadLetterParams }>("/api/v1/dead-letters/:deadLetterId/replay", async (request, reply) => {
    if (!isResourceId(request.params.deadLetterId, "dlq")) {
      return sendError(request, reply, 404, "DEAD_LETTER_NOT_FOUND");
    }

    const result = await replayDeadLetter({
      deadLetterRepository,
      republish: republishDeadLetter,
      id: request.params.deadLetterId,
    });

    return result.ok
      ? toResponse(result.deadLetter)
      : sendError(request, reply, REPLAY_ERROR_STATUS[result.error], result.error);
  });
};
