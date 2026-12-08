import { afterEach, describe, expect, it } from "vitest";
import { buildApp } from "../src/app.js";
import type { JobRepository } from "../src/jobs/application/job-repository.js";
import {
  InMemoryJobRepository,
  InMemoryProjectRepository,
  InMemoryQueueRepository,
} from "./support/in-memory-repositories.js";

describe("HTTP error contract", () => {
  const apps: Array<ReturnType<typeof buildApp>> = [];

  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });

  const createApp = (projectRepository = new InMemoryProjectRepository()) => {
    const app = buildApp({
      projectRepository,
      queueRepository: new InMemoryQueueRepository(),
      jobRepository: new InMemoryJobRepository() as unknown as JobRepository,
    });
    apps.push(app);

    return app;
  };

  it("answers 400 for a body that is not valid JSON", async () => {
    const response = await createApp().inject({
      method: "POST",
      url: "/api/v1/projects",
      headers: { "content-type": "application/json" },
      payload: "{slug:smoke}",
    });

    expect(response.statusCode).toBe(400);
    expect(response.json()).toEqual({
      error: { code: "VALIDATION_ERROR", message: "Request validation failed", requestId: expect.any(String) },
    });
  });

  it("keeps the client status for an unsupported media type", async () => {
    const response = await createApp().inject({
      method: "POST",
      url: "/api/v1/projects",
      headers: { "content-type": "application/xml" },
      payload: "<slug>smoke</slug>",
    });

    expect(response.statusCode).toBe(415);
    expect(response.json()).toMatchObject({ error: { code: "VALIDATION_ERROR" } });
  });

  it("hides unexpected failures behind a 500", async () => {
    const projectRepository = new InMemoryProjectRepository();
    projectRepository.create = async () => Promise.reject(new Error("connection refused: secret-host"));

    const response = await createApp(projectRepository).inject({
      method: "POST",
      url: "/api/v1/projects",
      payload: { slug: "smoke" },
    });

    expect(response.statusCode).toBe(500);
    expect(response.json()).toEqual({
      error: { code: "INTERNAL_SERVER_ERROR", message: "Internal server error", requestId: expect.any(String) },
    });
  });
});
