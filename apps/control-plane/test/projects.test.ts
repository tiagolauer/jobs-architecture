import { afterEach, describe, expect, it } from "vitest";
import { buildApp } from "../src/app.js";
import type { JobRepository } from "../src/jobs/application/job-repository.js";
import type { Job } from "../src/jobs/domain/job.js";
import { createProject as createProjectService } from "../src/projects/application/create-project.js";
import { getProject } from "../src/projects/application/get-project.js";
import type {
  CreateProjectRepositoryResult,
  ProjectRepository,
} from "../src/projects/application/project-repository.js";
import { createProject, type Project } from "../src/projects/domain/project.js";
import type { CreateQueueRepositoryResult, QueueRepository } from "../src/queues/application/queue-repository.js";
import type { Queue } from "../src/queues/domain/queue.js";
import { isResourceId } from "../src/shared/ids/id.js";

class InMemoryProjectRepository implements ProjectRepository {
  private readonly projects = new Map<string, Project>();

  async create(project: Project): Promise<CreateProjectRepositoryResult> {
    const hasSlug = [...this.projects.values()].some((storedProject) => storedProject.slug === project.slug);

    if (hasSlug) {
      return { ok: false, error: "PROJECT_SLUG_ALREADY_EXISTS" };
    }

    this.projects.set(project.id, project);

    return { ok: true };
  }

  async findById(id: string): Promise<Project | undefined> {
    return this.projects.get(id);
  }
}

const queueRepository: QueueRepository = {
  create: async (): Promise<CreateQueueRepositoryResult> => ({ ok: true }),
  findByIdAndProjectId: async (): Promise<Queue | undefined> => undefined,
  findByNameAndProjectId: async (): Promise<Queue | undefined> => undefined,
};

const jobRepository: JobRepository = {
  create: async (): Promise<void> => undefined,
  save: async (): Promise<void> => undefined,
  transitionStatus: async (): Promise<Job | undefined> => undefined,
  createIdempotently: async (job) => ({ ok: true, job, created: true }),
  findById: async (): Promise<Job | undefined> => undefined,
  findByJobId: async (): Promise<Job | undefined> => undefined,
  findPendingCandidateForActiveQueue: async (): Promise<Job | undefined> => undefined,
  claimPendingForActiveQueue: async (): Promise<Job | undefined> => undefined,
};

describe("projects", () => {
  it("creates a project without a database dependency", () => {
    const project = createProject({ slug: "control-plane" });

    expect(project).toMatchObject({ slug: "control-plane" });
    expect(isResourceId(project.id, "prj")).toBe(true);
  });

  it("creates and gets a project through application services", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const created = await createProjectService({ projectRepository, slug: "control-plane" });

    expect(created.ok).toBe(true);

    if (!created.ok) {
      throw new Error("Project creation should succeed");
    }

    await expect(getProject({ projectRepository, projectId: created.project.id })).resolves.toEqual(created.project);
  });

  it("reports duplicate project slugs through the application service", async () => {
    const projectRepository = new InMemoryProjectRepository();

    await createProjectService({ projectRepository, slug: "control-plane" });

    await expect(createProjectService({ projectRepository, slug: "control-plane" })).resolves.toEqual({
      ok: false,
      error: "PROJECT_SLUG_ALREADY_EXISTS",
    });
  });
});

describe("project HTTP routes", () => {
  const apps: Array<ReturnType<typeof buildApp>> = [];

  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });

  it("creates and retrieves a project", async () => {
    const app = buildApp({ projectRepository: new InMemoryProjectRepository(), queueRepository, jobRepository });
    apps.push(app);

    const created = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      payload: { slug: "control-plane" },
    });

    expect(created.statusCode).toBe(201);

    const project = created.json<Project>();
    const found = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}` });

    expect(found.statusCode).toBe(200);
    expect(found.json()).toEqual(project);
  });

  it("returns the duplicate slug error", async () => {
    const app = buildApp({ projectRepository: new InMemoryProjectRepository(), queueRepository, jobRepository });
    apps.push(app);

    await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      payload: { slug: "control-plane" },
    });
    const response = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      payload: { slug: "control-plane" },
    });

    expect(response.statusCode).toBe(409);
    expect(response.json()).toEqual({
      error: { code: "PROJECT_SLUG_ALREADY_EXISTS", message: "Project slug already exists", requestId: expect.any(String) },
    });
  });

  it("rejects a non-string project slug", async () => {
    const app = buildApp({ projectRepository: new InMemoryProjectRepository(), queueRepository, jobRepository });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      payload: { slug: 1 },
    });

    expect(response.statusCode).toBe(400);
  });

  it("rejects extra project fields", async () => {
    const app = buildApp({ projectRepository: new InMemoryProjectRepository(), queueRepository, jobRepository });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: "/api/v1/projects",
      payload: { slug: "control-plane", owner: "platform" },
    });

    expect(response.statusCode).toBe(400);
  });

  it("returns not found for an invalid project lookup", async () => {
    const app = buildApp({ projectRepository: new InMemoryProjectRepository(), queueRepository, jobRepository });
    apps.push(app);

    const response = await app.inject({ method: "GET", url: "/api/v1/projects/prj_not-an-identifier" });

    expect(response.statusCode).toBe(404);
    expect(response.json()).toEqual({
      error: { code: "PROJECT_NOT_FOUND", message: "Project not found", requestId: expect.any(String) },
    });
  });
});
