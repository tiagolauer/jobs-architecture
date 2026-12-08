import type { FastifyInstance } from "fastify";
import { BEARER_CHALLENGE } from "../../shared/http/bearer-token.js";
import { sendError } from "../../shared/http/error-handler.js";
import { authenticate, canAccess } from "../application/authenticate.js";

export type AuthConfig = Readonly<{
  adminToken: string;
  findProjectIdByApiKey: (apiKey: string) => Promise<string | undefined>;
}>;

const PROTECTED_PATH_PREFIX = "/api/";

type RouteParams = Readonly<{ projectId?: string }>;

export const registerAuthHook = (app: FastifyInstance, { adminToken, findProjectIdByApiKey }: AuthConfig): void => {
  app.addHook("onRequest", async (request, reply) => {
    if (!request.url.startsWith(PROTECTED_PATH_PREFIX)) {
      return;
    }

    const authentication = await authenticate({
      authorizationHeader: request.headers.authorization,
      adminToken,
      findProjectIdByApiKey,
    });

    if (!authentication.ok) {
      reply.header("www-authenticate", BEARER_CHALLENGE);

      return sendError(request, reply, 401, "UNAUTHORIZED");
    }

    const { projectId } = request.params as RouteParams;

    if (!canAccess(authentication.principal, projectId)) {
      return sendError(request, reply, 403, "FORBIDDEN");
    }
  });
};
