import { isSameSecret, readBearerToken } from "../../shared/http/bearer-token.js";

export type Principal =
  | Readonly<{ kind: "admin" }>
  | Readonly<{ kind: "project"; projectId: string }>;

export type AuthenticationFailure = "MISSING_CREDENTIALS" | "INVALID_CREDENTIALS";

export type AuthenticateResult =
  | Readonly<{ ok: true; principal: Principal }>
  | Readonly<{ ok: false; error: AuthenticationFailure }>;

export type AuthenticateInput = Readonly<{
  authorizationHeader: string | undefined;
  adminToken: string;
  findProjectIdByApiKey: (apiKey: string) => Promise<string | undefined>;
}>;

export const authenticate = async ({
  authorizationHeader,
  adminToken,
  findProjectIdByApiKey,
}: AuthenticateInput): Promise<AuthenticateResult> => {
  if (authorizationHeader === undefined) {
    return { ok: false, error: "MISSING_CREDENTIALS" };
  }

  const token = readBearerToken(authorizationHeader);

  if (!token) {
    return { ok: false, error: "INVALID_CREDENTIALS" };
  }

  if (isSameSecret(token, adminToken)) {
    return { ok: true, principal: { kind: "admin" } };
  }

  const projectId = await findProjectIdByApiKey(token);

  return projectId
    ? { ok: true, principal: { kind: "project", projectId } }
    : { ok: false, error: "INVALID_CREDENTIALS" };
};

export const canAccess = (principal: Principal, requestedProjectId: string | undefined): boolean =>
  principal.kind === "admin" || (requestedProjectId !== undefined && principal.projectId === requestedProjectId);
