import { describe, expect, it } from "vitest";
import { authenticate, canAccess } from "../../src/auth/application/authenticate.js";

const ADMIN_TOKEN = "admin-token-0123456789abcdef01234567";
const PROJECT_KEY = "rk_project-key";
const PROJECT_ID = "prj_550e8400-e29b-41d4-a716-446655440000";

const findProjectIdByApiKey = async (apiKey: string): Promise<string | undefined> =>
  apiKey === PROJECT_KEY ? PROJECT_ID : undefined;

const authenticateHeader = (authorizationHeader: string | undefined) =>
  authenticate({ authorizationHeader, adminToken: ADMIN_TOKEN, findProjectIdByApiKey });

describe("authenticate", () => {
  it("reports missing credentials when there is no authorization header", async () => {
    await expect(authenticateHeader(undefined)).resolves.toEqual({ ok: false, error: "MISSING_CREDENTIALS" });
  });

  it.each(["Basic abc", "Bearer", "Bearer two tokens", `${ADMIN_TOKEN}`])(
    "rejects the malformed header %j",
    async (header) => {
      await expect(authenticateHeader(header)).resolves.toEqual({ ok: false, error: "INVALID_CREDENTIALS" });
    },
  );

  it("recognizes the admin token regardless of scheme casing", async () => {
    await expect(authenticateHeader(`bearer ${ADMIN_TOKEN}`)).resolves.toEqual({
      ok: true,
      principal: { kind: "admin" },
    });
  });

  it("resolves a project key to its project", async () => {
    await expect(authenticateHeader(`Bearer ${PROJECT_KEY}`)).resolves.toEqual({
      ok: true,
      principal: { kind: "project", projectId: PROJECT_ID },
    });
  });

  it("rejects an unknown token", async () => {
    await expect(authenticateHeader("Bearer rk_unknown")).resolves.toEqual({
      ok: false,
      error: "INVALID_CREDENTIALS",
    });
  });
});

describe("canAccess", () => {
  it("lets the admin reach any route", () => {
    expect(canAccess({ kind: "admin" }, undefined)).toBe(true);
    expect(canAccess({ kind: "admin" }, PROJECT_ID)).toBe(true);
  });

  it("confines a project key to routes of its own project", () => {
    const principal = { kind: "project", projectId: PROJECT_ID } as const;

    expect(canAccess(principal, PROJECT_ID)).toBe(true);
    expect(canAccess(principal, "prj_550e8400-e29b-41d4-a716-446655440001")).toBe(false);
    expect(canAccess(principal, undefined)).toBe(false);
  });
});
