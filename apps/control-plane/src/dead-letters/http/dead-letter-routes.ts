import type { FastifyInstance } from "fastify";
import { sendError } from "../../shared/http/error-handler.js";
import { pageSizeQuerySchema, parsePageSize } from "../../shared/http/pagination.js";
import type { DeadLetterRepository } from "../application/dead-letter-repository.js";

type ListDeadLettersQuery = Readonly<{
  limit?: string;
}>;

const listDeadLettersQuerySchema = {
  type: "object",
  additionalProperties: false,
  properties: {
    limit: pageSizeQuerySchema,
  },
};

export const registerDeadLetterRoutes = (
  app: FastifyInstance,
  { deadLetterRepository }: Readonly<{ deadLetterRepository: DeadLetterRepository }>,
): void => {
  app.get<{ Querystring: ListDeadLettersQuery }>(
    "/api/v1/dead-letters",
    { schema: { querystring: listDeadLettersQuerySchema } },
    async (request, reply) => {
      const pageSize = parsePageSize(request.query.limit);

      if (!pageSize.ok) {
        return sendError(request, reply, 400, "VALIDATION_ERROR");
      }

      return { deadLetters: await deadLetterRepository.listRecent(pageSize.limit) };
    },
  );
};
