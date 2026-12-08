import { createHash, timingSafeEqual } from "node:crypto";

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

const BEARER_PATTERN = /^Bearer ([^\s]+)$/i;
const HASH_ALGORITHM = "sha256";

const digest = (value: string): Buffer => createHash(HASH_ALGORITHM).update(value).digest();

const isSameSecret = (left: string, right: string): boolean => timingSafeEqual(digest(left), digest(right));

export const authenticate = async ({
  authorizationHeader,
  adminToken,
  findProjectIdByApiKey,
}: AuthenticateInput): Promise<AuthenticateResult> => {
  if (authorizationHeader === undefined) {
    return { ok: false, error: "MISSING_CREDENTIALS" };
  }

  const token = BEARER_PATTERN.exec(authorizationHeader)?.[1];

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
