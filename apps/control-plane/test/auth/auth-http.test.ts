import { afterEach, describe, expect, it } from "vitest";
import { buildApp } from "../../src/app.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { createProjectApiKeyLookup } from "../../src/projects/application/find-project-by-api-key.js";
import { API_KEY_PREFIX, hashApiKey } from "../../src/projects/domain/api-key.js";
import {
  InMemoryJobRepository,
  InMemoryProjectApiKeyRepository,
  InMemoryProjectRepository,
  InMemoryQueueRepository,
} from "../support/in-memory-repositories.js";

const ADMIN_TOKEN = "admin-token-0123456789abcdef01234567";

type CreatedProject = Readonly<{ id: string; slug: string; apiKey: string }>;

describe("API authentication", () => {
  const apps: Array<ReturnType<typeof buildApp>> = [];

  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });

  const createApp = () => {
    const projectApiKeyRepository = new InMemoryProjectApiKeyRepository();
    const app = buildApp({
      projectRepository: new InMemoryProjectRepository(),
      queueRepository: new InMemoryQueueRepository(),
      jobRepository: new InMemoryJobRepository() as unknown as JobRepository,
      projectApiKeyRepository,
      auth: {
        adminToken: ADMIN_TOKEN,
        findProjectIdByApiKey: createProjectApiKeyLookup(projectApiKeyRepository),
      },
    });
    apps.push(app);

    return { app, projectApiKeyRepository };
  };

  const bearer = (token: string) => ({ authorization: `Bearer ${token}` });

  const createProject = async (app: ReturnType<typeof buildApp>, slug: string): Promise<CreatedProject> => {
    const response = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      headers: bearer(ADMIN_TOKEN),
      payload: { slug },
    });

    expect(response.statusCode).toBe(201);

    return response.json<CreatedProject>();
  };

  it("rejects API requests without credentials and advertises the scheme", async () => {
    const { app } = createApp();

    const response = await app.inject({ method: "GET", url: "/api/v1/projects" });

    expect(response.statusCode).toBe(401);
    expect(response.headers["www-authenticate"]).toBe("Bearer");
    expect(response.json()).toEqual({
      error: { code: "UNAUTHORIZED", message: "Missing or invalid credentials", requestId: expect.any(String) },
    });
  });

  it("rejects an unknown token before validating the request body", async () => {
    const { app } = createApp();

    const response = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      headers: bearer("rk_unknown"),
      payload: { unexpected: true },
    });

    expect(response.statusCode).toBe(401);
  });

  it("keeps liveness and readiness probes open", async () => {
    const { app } = createApp();

    await expect(app.inject({ method: "GET", url: "/health/live" })).resolves.toMatchObject({ statusCode: 200 });
    await expect(app.inject({ method: "GET", url: "/health/ready" })).resolves.toMatchObject({ statusCode: 200 });
  });

  it("manages several keys per project without ever listing a secret", async () => {
    const { app } = createApp();
    const project = await createProject(app, "several-keys");
    const other = await createProject(app, "several-keys-other");
    const keysUrl = `/api/v1/projects/${project.id}/api-keys`;

    const created = await app.inject({
      method: "POST",
      url: keysUrl,
      headers: bearer(project.apiKey),
      payload: { name: "ci" },
    });
    const ci = created.json<{ id: string; name: string; apiKey: string; createdAt: string }>();
    const listed = await app.inject({ method: "GET", url: keysUrl, headers: bearer(ci.apiKey) });
    const foreign = await app.inject({ method: "GET", url: keysUrl, headers: bearer(other.apiKey) });
    const unnamed = await app.inject({ method: "POST", url: keysUrl, headers: bearer(ci.apiKey), payload: {} });

    expect(created.statusCode).toBe(201);
    expect(ci).toMatchObject({ name: "ci", apiKey: expect.stringMatching(/^rk_/) });
    expect(listed.json<{ items: unknown[] }>().items).toEqual([
      { id: expect.stringMatching(/^key_/), name: "default", createdAt: expect.any(String) },
      { id: ci.id, name: "ci", createdAt: ci.createdAt },
    ]);
    expect(listed.body).not.toContain("rk_");
    expect(foreign.statusCode).toBe(403);
    expect(unnamed.statusCode).toBe(400);

    const revoked = await app.inject({ method: "DELETE", url: `${keysUrl}/${ci.id}`, headers: bearer(ADMIN_TOKEN) });
    const revokedAgain = await app.inject({ method: "DELETE", url: `${keysUrl}/${ci.id}`, headers: bearer(ADMIN_TOKEN) });
    const withRevoked = await app.inject({ method: "GET", url: keysUrl, headers: bearer(ci.apiKey) });
    const withDefault = await app.inject({ method: "GET", url: keysUrl, headers: bearer(project.apiKey) });

    expect(revoked.statusCode).toBe(204);
    expect(revokedAgain.statusCode).toBe(404);
    expect(revokedAgain.json()).toMatchObject({ error: { code: "API_KEY_NOT_FOUND" } });
    expect(withRevoked.statusCode).toBe(401);
    expect(withDefault.json<{ items: unknown[] }>().items).toHaveLength(1);
  });

  it("replaces every key of the project when the single-key rotation endpoint is used", async () => {
    const { app } = createApp();
    const project = await createProject(app, "rotate-all");
    const keysUrl = `/api/v1/projects/${project.id}/api-keys`;
    const extra = (await app.inject({
      method: "POST",
      url: keysUrl,
      headers: bearer(ADMIN_TOKEN),
      payload: { name: "extra" },
    })).json<{ apiKey: string }>();

    const rotated = (await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/api-key`,
      headers: bearer(ADMIN_TOKEN),
    })).json<{ apiKey: string }>();

    const statuses = await Promise.all([project.apiKey, extra.apiKey, rotated.apiKey].map(async (key) =>
      (await app.inject({ method: "GET", url: keysUrl, headers: bearer(key) })).statusCode));
    expect(statuses).toEqual([401, 401, 200]);
  });

  it("returns the project key once and stores only its hash", async () => {
    const { app, projectApiKeyRepository } = createApp();

    const project = await createProject(app, "billing");

    expect(project.apiKey.startsWith(API_KEY_PREFIX)).toBe(true);
    expect(projectApiKeyRepository.keys).toEqual([
      expect.objectContaining({ projectId: project.id, name: "default", keyHash: hashApiKey(project.apiKey) }),
    ]);
    expect(JSON.stringify(projectApiKeyRepository.keys)).not.toContain(project.apiKey);

    const found = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}`,
      headers: bearer(project.apiKey),
    });
    expect(found.statusCode).toBe(200);
    expect(found.json()).toEqual({ id: project.id, slug: "billing" });
  });

  it("confines a project key to its own project and away from admin routes", async () => {
    const { app } = createApp();
    const billing = await createProject(app, "billing");
    const shipping = await createProject(app, "shipping");

    const otherProject = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${shipping.id}/queues`,
      headers: bearer(billing.apiKey),
    });
    const listProjects = await app.inject({ method: "GET", url: "/api/v1/projects", headers: bearer(billing.apiKey) });
    const createAnother = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      headers: bearer(billing.apiKey),
      payload: { slug: "payments" },
    });

    expect(otherProject.statusCode).toBe(403);
    expect(otherProject.json()).toMatchObject({ error: { code: "FORBIDDEN" } });
    expect(listProjects.statusCode).toBe(403);
    expect(createAnother.statusCode).toBe(403);
  });

  it("lets the admin operate inside any project", async () => {
    const { app } = createApp();
    const project = await createProject(app, "billing");

    const queues = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}/queues`,
      headers: bearer(ADMIN_TOKEN),
    });

    expect(queues.statusCode).toBe(200);
    expect(queues.json()).toEqual({ items: [] });
  });

  it("invalidates the previous key when a project rotates it", async () => {
    const { app } = createApp();
    const project = await createProject(app, "billing");

    const rotated = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/api-key`,
      headers: bearer(project.apiKey),
    });
    const newKey = rotated.json<{ apiKey: string }>().apiKey;
    const withOldKey = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}`,
      headers: bearer(project.apiKey),
    });
    const withNewKey = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}`,
      headers: bearer(newKey),
    });

    expect(rotated.statusCode).toBe(201);
    expect(newKey).not.toBe(project.apiKey);
    expect(withOldKey.statusCode).toBe(401);
    expect(withNewKey.statusCode).toBe(200);
  });

  it("requires credentials even for routes that do not exist", async () => {
    const { app } = createApp();

    const anonymous = await app.inject({ method: "GET", url: "/api/v1/unknown" });
    const admin = await app.inject({ method: "GET", url: "/api/v1/unknown", headers: bearer(ADMIN_TOKEN) });

    expect(anonymous.statusCode).toBe(401);
    expect(admin.statusCode).toBe(404);
  });
});
