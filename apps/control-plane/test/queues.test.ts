import { afterEach, describe, expect, it } from "vitest";
import { MAX_EXECUTION_TIMEOUT_MS } from "../src/shared/execution-timeout.js";
import { buildApp } from "../src/app.js";
import type { JobRepository } from "../src/jobs/application/job-repository.js";
import type { Job } from "../src/jobs/domain/job.js";
import type {
  CreateProjectRepositoryResult,
  ProjectRepository,
} from "../src/projects/application/project-repository.js";
import { createProject, type Project } from "../src/projects/domain/project.js";
import type { CreateQueueRepositoryResult, QueueRepository } from "../src/queues/application/queue-repository.js";
import { createQueue, type Queue, type QueueSettingsPatch } from "../src/queues/domain/queue.js";
import { QueueStatus, type QueueStatus as QueueStatusValue } from "../src/queues/domain/queue-status.js";
import { isResourceId } from "../src/shared/ids/id.js";

class InMemoryProjectRepository implements ProjectRepository {
  private readonly projects = new Map<string, Project>();

  async create(project: Project): Promise<CreateProjectRepositoryResult> {
    this.projects.set(project.id, project);

    return { ok: true };
  }

  async findById(id: string): Promise<Project | undefined> {
    return this.projects.get(id);
  }
}

class InMemoryQueueRepository implements QueueRepository {
  private readonly queues = new Map<string, Queue>();

  async create(queue: Queue): Promise<CreateQueueRepositoryResult> {
    const hasQueueName = [...this.queues.values()].some(
      (storedQueue) => storedQueue.projectId === queue.projectId && storedQueue.name === queue.name,
    );

    if (hasQueueName) {
      return { ok: false, error: "QUEUE_NAME_ALREADY_EXISTS" };
    }

    this.queues.set(queue.id, queue);

    return { ok: true };
  }

  async findByIdAndProjectId(queueId: string, projectId: string): Promise<Queue | undefined> {
    const queue = this.queues.get(queueId);

    return queue?.projectId === projectId ? queue : undefined;
  }

  async findByNameAndProjectId(name: string, projectId: string): Promise<Queue | undefined> {
    return [...this.queues.values()].find((queue) => queue.projectId === projectId && queue.name === name);
  }

  async updateSettings(queueId: string, projectId: string, settings: QueueSettingsPatch): Promise<Queue | undefined> {
    const queue = await this.findByIdAndProjectId(queueId, projectId);

    if (!queue) {
      return undefined;
    }

    const updated = { ...queue, ...settings };
    this.queues.set(queue.id, updated);

    return updated;
  }

  async setStatus(queueId: string, projectId: string, status: QueueStatusValue): Promise<Queue | undefined> {
    const queue = await this.findByIdAndProjectId(queueId, projectId);

    if (!queue) {
      return undefined;
    }

    const updated = { ...queue, status, enabled: status === QueueStatus.ACTIVE };
    this.queues.set(queue.id, updated);

    return updated;
  }
}

const jobRepository: JobRepository = {
  create: async (): Promise<void> => undefined,
  save: async (): Promise<void> => undefined,
  transitionStatus: async (): Promise<Job | undefined> => undefined,
  createIdempotently: async (job) => ({ ok: true, job, created: true }),
  findById: async (): Promise<Job | undefined> => undefined,
  findByJobId: async (): Promise<Job | undefined> => undefined,
  findPendingQueueCandidate: async (): Promise<Job | undefined> => undefined,
  claimPendingForActiveQueue: async (): Promise<Job | undefined> => undefined,
};

describe("queue HTTP routes", () => {
  const apps: Array<ReturnType<typeof buildApp>> = [];

  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });

  it("creates a queue in an existing project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const project = createProject({ slug: "control-plane" });
    await projectRepository.create(project);
    const app = buildApp({ projectRepository, queueRepository: new InMemoryQueueRepository(), jobRepository });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/queues`,
      payload: {
        name: "emails",
        concurrency: 4,
        maxAttempts: 3,
        timeoutMs: MAX_EXECUTION_TIMEOUT_MS,
        retryPolicy: { strategy: "exponential", baseDelayMs: 1_000 },
        enabled: true,
      },
    });

    expect(response.statusCode).toBe(201);
    const queue = response.json<Queue>();
    expect(queue).toMatchObject({
      projectId: project.id,
      name: "emails",
      concurrency: 4,
      maxAttempts: 3,
      timeoutMs: MAX_EXECUTION_TIMEOUT_MS,
      retryPolicy: { strategy: "exponential", baseDelayMs: 1_000 },
      enabled: true,
      status: QueueStatus.ACTIVE,
    });
    expect(isResourceId(queue.id, "que")).toBe(true);
    expect(Number.isNaN(Date.parse(queue.createdAt))).toBe(false);
  });

  it("keeps the legacy enabled input while exposing paused status", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const project = createProject({ slug: "legacy-disabled-queue" });
    await projectRepository.create(project);
    const app = buildApp({ projectRepository, queueRepository: new InMemoryQueueRepository(), jobRepository });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/queues`,
      payload: {
        name: "paused",
        concurrency: 1,
        maxAttempts: 1,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: false,
      },
    });

    expect(response.statusCode).toBe(201);
    expect(response.json()).toMatchObject({ status: QueueStatus.PAUSED, enabled: false });
  });

  it("updates only the queue settings that are sent and validates the rest", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const owner = createProject({ slug: "update-owner" });
    const other = createProject({ slug: "update-other" });
    await projectRepository.create(owner);
    await projectRepository.create(other);
    const queue = createQueue({
      projectId: owner.id,
      name: "default",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 1_000 },
      enabled: true,
    });
    await queueRepository.create(queue);
    const app = buildApp({ projectRepository, queueRepository, jobRepository });
    apps.push(app);
    const url = `/api/v1/projects/${owner.id}/queues/${queue.id}`;

    const updated = await app.inject({
      method: "PATCH",
      url,
      payload: { concurrency: 8, retryPolicy: { strategy: "exponential", baseDelayMs: 500 } },
    });
    const empty = await app.inject({ method: "PATCH", url, payload: {} });
    const renamed = await app.inject({ method: "PATCH", url, payload: { name: "other" } });
    const invalid = await app.inject({ method: "PATCH", url, payload: { concurrency: 0 } });
    const foreign = await app.inject({
      method: "PATCH",
      url: `/api/v1/projects/${other.id}/queues/${queue.id}`,
      payload: { concurrency: 2 },
    });

    expect(updated.statusCode).toBe(200);
    expect(updated.json()).toEqual({
      ...queue,
      concurrency: 8,
      retryPolicy: { strategy: "exponential", baseDelayMs: 500 },
    });
    expect([empty.statusCode, renamed.statusCode, invalid.statusCode]).toEqual([400, 400, 400]);
    expect(foreign.statusCode).toBe(404);
    expect(foreign.json()).toMatchObject({ error: { code: "QUEUE_NOT_FOUND" } });
  });

  it("pauses a queue idempotently without exposing it through another project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const owner = createProject({ slug: "pause-owner" });
    const other = createProject({ slug: "pause-other" });
    await projectRepository.create(owner);
    await projectRepository.create(other);
    const queue = createQueue({
      projectId: owner.id,
      name: "default",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 1_000 },
      enabled: true,
    });
    await queueRepository.create(queue);
    const app = buildApp({ projectRepository, queueRepository, jobRepository });
    apps.push(app);

    for (const projectId of [owner.id, owner.id]) {
      const response = await app.inject({
        method: "POST",
        url: `/api/v1/projects/${projectId}/queues/${queue.id}/pause`,
      });

      expect(response.statusCode).toBe(200);
      expect(response.json()).toMatchObject({ id: queue.id, status: QueueStatus.PAUSED, enabled: false });
    }

    const isolated = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${other.id}/queues/${queue.id}/pause`,
    });
    expect(isolated.statusCode).toBe(404);
    expect(isolated.json()).toEqual({
      error: { code: "QUEUE_NOT_FOUND", message: "Queue not found", requestId: expect.any(String) },
    });
  });

  it("uses existing not-found conventions for malformed pause identifiers", async () => {
    const app = buildApp({
      projectRepository: new InMemoryProjectRepository(),
      queueRepository: new InMemoryQueueRepository(),
      jobRepository,
    });
    apps.push(app);

    const malformedProject = await app.inject({ method: "POST", url: "/api/v1/projects/nope/queues/nope/pause" });
    expect(malformedProject.statusCode).toBe(404);
    expect(malformedProject.json().error.code).toBe("PROJECT_NOT_FOUND");

    const malformedQueue = await app.inject({
      method: "POST",
      url: "/api/v1/projects/prj_550e8400-e29b-41d4-a716-446655440000/queues/nope/pause",
    });
    expect(malformedQueue.statusCode).toBe(404);
    expect(malformedQueue.json().error.code).toBe("QUEUE_NOT_FOUND");
  });

  it("retrieves a queue only through its project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const project = createProject({ slug: "control-plane" });
    await projectRepository.create(project);
    const app = buildApp({ projectRepository, queueRepository, jobRepository });
    apps.push(app);

    const created = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/queues`,
      payload: {
        name: "emails",
        concurrency: 4,
        maxAttempts: 3,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 1_000 },
        enabled: true,
      },
    });
    const queue = created.json<Queue>();

    const response = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}/queues/${queue.id}`,
    });

    expect(response.statusCode).toBe(200);
    expect(response.json()).toEqual(queue);
  });

  it("does not expose a queue through another project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const owner = createProject({ slug: "owner" });
    const otherProject = createProject({ slug: "other" });
    await projectRepository.create(owner);
    await projectRepository.create(otherProject);
    const app = buildApp({ projectRepository, queueRepository, jobRepository });
    apps.push(app);

    const created = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${owner.id}/queues`,
      payload: {
        name: "emails",
        concurrency: 4,
        maxAttempts: 3,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 1_000 },
        enabled: true,
      },
    });
    const queue = created.json<Queue>();

    const response = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${otherProject.id}/queues/${queue.id}`,
    });

    expect(response.statusCode).toBe(404);
    expect(response.json()).toEqual({
      error: { code: "QUEUE_NOT_FOUND", message: "Queue not found", requestId: expect.any(String) },
    });
  });

  it("returns a conflict for duplicate queue names in one project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const project = createProject({ slug: "control-plane" });
    await projectRepository.create(project);
    const app = buildApp({ projectRepository, queueRepository: new InMemoryQueueRepository(), jobRepository });
    apps.push(app);
    const request = {
      method: "POST" as const,
      url: `/api/v1/projects/${project.id}/queues`,
      payload: {
        name: "emails",
        concurrency: 4,
        maxAttempts: 3,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 1_000 },
        enabled: true,
      },
    };

    await app.inject(request);
    const response = await app.inject(request);

    expect(response.statusCode).toBe(409);
    expect(response.json()).toEqual({
      error: { code: "QUEUE_NAME_ALREADY_EXISTS", message: "Queue name already exists", requestId: expect.any(String) },
    });
  });

  it("rejects invalid queue bodies", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const project = createProject({ slug: "control-plane" });
    await projectRepository.create(project);
    const app = buildApp({ projectRepository, queueRepository: new InMemoryQueueRepository(), jobRepository });
    apps.push(app);
    const queue = {
      name: "emails",
      concurrency: 4,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 1_000 },
      enabled: true,
    };

    for (const payload of [
      { ...queue, name: "" },
      { ...queue, concurrency: 0 },
      { ...queue, maxAttempts: 0 },
      { ...queue, timeoutMs: 0 },
      { ...queue, timeoutMs: MAX_EXECUTION_TIMEOUT_MS + 1 },
      { ...queue, retryPolicy: { strategy: "fixed", baseDelayMs: -1 } },
      { ...queue, retryPolicy: { strategy: "linear", baseDelayMs: 1_000 } },
      { ...queue, enabled: "true" },
      { ...queue, priority: 10 },
    ]) {
      const response = await app.inject({
        method: "POST",
        url: `/api/v1/projects/${project.id}/queues`,
        payload,
      });

      expect(response.statusCode).toBe(400);
    }
  });

  it("does not create a queue in a missing project", async () => {
    const app = buildApp({
      projectRepository: new InMemoryProjectRepository(),
      queueRepository: new InMemoryQueueRepository(),
      jobRepository,
    });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: "/api/v1/projects/prj_550e8400-e29b-41d4-a716-446655440000/queues",
      payload: {
        name: "emails",
        concurrency: 4,
        maxAttempts: 3,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 1_000 },
        enabled: true,
      },
    });

    expect(response.statusCode).toBe(404);
    expect(response.json()).toEqual({
      error: { code: "PROJECT_NOT_FOUND", message: "Project not found", requestId: expect.any(String) },
    });
  });
});
