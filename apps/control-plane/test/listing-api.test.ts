import { afterEach, describe, expect, it } from "vitest";
import { buildApp } from "../src/app.js";
import type { JobRepository } from "../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../src/jobs/domain/job.js";
import { JobStatus } from "../src/jobs/domain/job-status.js";
import { encodeJobCursor } from "../src/jobs/http/job-cursor.js";
import { createProject } from "../src/projects/domain/project.js";
import { createQueue, type Queue } from "../src/queues/domain/queue.js";
import { createWorker, type Worker } from "../src/workers/domain/worker.js";
import {
  InMemoryJobRepository,
  InMemoryProjectRepository,
  InMemoryQueueRepository,
  InMemoryWorkerRepository,
} from "./support/in-memory-repositories.js";

type JobItem = Readonly<{ id: string; queue: string; status: string }>;
type JobPage = Readonly<{ items: readonly JobItem[]; nextCursor: string | null }>;

const messageBus = {
  publish: async () => undefined,
  subscribe: async () => async () => undefined,
  close: async () => undefined,
};

describe("listing HTTP routes", () => {
  const apps: Array<ReturnType<typeof buildApp>> = [];

  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });

  const createScenario = async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const jobRepository = new InMemoryJobRepository();
    const workerRepository = new InMemoryWorkerRepository();
    const project = createProject({ slug: "listing" });
    const otherProject = createProject({ slug: "another" });
    const createProjectQueue = (name: string, projectId = project.id): Queue => createQueue({
      projectId,
      name,
      concurrency: 2,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const emails = createProjectQueue("emails");
    const reports = createProjectQueue("reports");
    const foreign = createProjectQueue("emails", otherProject.id);
    await projectRepository.create(project);
    await projectRepository.create(otherProject);
    await Promise.all([emails, reports, foreign].map((queue) => queueRepository.create(queue)));
    const addJob = (queue: Queue, minute: number, status: Job["status"] = JobStatus.PENDING): Job => {
      const job: Job = {
        ...createJob({ projectId: queue.projectId, queueId: queue.id, type: "demo.echo", payload: {} }),
        status,
        createdAt: `2026-12-08T12:${String(minute).padStart(2, "0")}:00.000Z`,
      };
      jobRepository.jobs.set(job.id, job);

      return job;
    };
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository: jobRepository as unknown as JobRepository,
      workerRepository,
      messageBus,
    });
    apps.push(app);

    return { app, project, otherProject, emails, reports, foreign, addJob, workerRepository };
  };

  it("lists projects in slug order", async () => {
    const { app, project, otherProject } = await createScenario();

    const response = await app.inject({ method: "GET", url: "/api/v1/projects?limit=1" });
    const all = await app.inject({ method: "GET", url: "/api/v1/projects" });

    expect(response.json()).toEqual({ items: [otherProject] });
    expect(all.json()).toEqual({ items: [otherProject, project] });
  });

  it("lists only the queues of the requested project", async () => {
    const { app, project, emails, reports } = await createScenario();

    const response = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/queues` });

    expect(response.statusCode).toBe(200);
    expect(response.json()).toEqual({ items: [emails, reports] });
  });

  it("pages through jobs from newest to oldest without repeating or skipping", async () => {
    const { app, project, emails, reports, foreign, addJob } = await createScenario();
    const oldest = addJob(emails, 1);
    const middle = addJob(reports, 2);
    const newest = addJob(emails, 3);
    addJob(foreign, 4);

    const firstPage = (await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}/jobs?limit=2`,
    })).json<JobPage>();
    const secondPage = (await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}/jobs?limit=2&cursor=${firstPage.nextCursor}`,
    })).json<JobPage>();

    expect(firstPage.items.map(({ id }) => id)).toEqual([newest.id, middle.id]);
    expect(firstPage.items.map(({ queue }) => queue)).toEqual(["emails", "reports"]);
    expect(firstPage.nextCursor).toBe(encodeJobCursor({ createdAt: middle.createdAt, id: middle.id }));
    expect(secondPage).toMatchObject({ items: [{ id: oldest.id }], nextCursor: null });
  });

  it("filters jobs by status and queue name", async () => {
    const { app, project, emails, reports, addJob } = await createScenario();
    const deadEmail = addJob(emails, 1, JobStatus.DEAD);
    addJob(emails, 2, JobStatus.SUCCEEDED);
    addJob(reports, 3, JobStatus.DEAD);

    const response = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}/jobs?status=dead&queue=emails`,
    });

    expect(response.json<JobPage>().items).toEqual([expect.objectContaining({ id: deadEmail.id, status: "dead" })]);
  });

  it.each([
    "limit=0",
    "limit=201",
    "limit=ten",
    "status=unknown",
    "cursor=not-a-cursor",
    "unexpected=1",
  ])("rejects the invalid job listing query %s", async (query) => {
    const { app, project } = await createScenario();

    const response = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/jobs?${query}` });

    expect(response.statusCode).toBe(400);
    expect(response.json()).toMatchObject({ error: { code: "VALIDATION_ERROR" } });
  });

  it("reports an unknown queue filter and an unknown project", async () => {
    const { app, project } = await createScenario();

    const unknownQueue = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/jobs?queue=missing` });
    const unknownProject = await app.inject({
      method: "GET",
      url: "/api/v1/projects/prj_550e8400-e29b-41d4-a716-446655440999/jobs",
    });

    expect(unknownQueue.statusCode).toBe(404);
    expect(unknownQueue.json()).toMatchObject({ error: { code: "QUEUE_NOT_FOUND" } });
    expect(unknownProject.statusCode).toBe(404);
    expect(unknownProject.json()).toMatchObject({ error: { code: "PROJECT_NOT_FOUND" } });
  });

  it("lists and retrieves workers with a status derived from their last heartbeat", async () => {
    const { app, project, otherProject, workerRepository } = await createScenario();
    const register = async (projectId: string, name: string, lastHeartbeat: string | null): Promise<Worker> => {
      const created = createWorker({
        projectId,
        name,
        queues: ["emails"],
        capabilities: ["demo.echo"],
        runtimeVersion: "v24.0.0",
      });

      if (!created.ok) {
        throw new Error(created.error);
      }

      const worker = { ...created.worker, lastHeartbeat };
      await workerRepository.create(worker);

      return worker;
    };
    const online = await register(project.id, "online", new Date().toISOString());
    const stale = await register(project.id, "stale", "2026-01-01T00:00:00.000Z");
    const silent = await register(project.id, "silent", null);
    const foreign = await register(otherProject.id, "foreign", new Date().toISOString());

    const all = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/workers` });
    const onlineOnly = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/workers?status=online` });
    const offlineOnly = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/workers?status=offline` });
    const found = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/workers/${stale.id}` });
    const crossProject = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/workers/${foreign.id}` });

    expect(all.json<{ items: readonly { id: string }[] }>().items.map(({ id }) => id).sort())
      .toEqual([online.id, stale.id, silent.id].sort());
    expect(onlineOnly.json()).toEqual({
      items: [expect.objectContaining({ id: online.id, name: "online", status: "online" })],
    });
    expect(offlineOnly.json<{ items: readonly { id: string }[] }>().items.map(({ id }) => id).sort())
      .toEqual([stale.id, silent.id].sort());
    expect(found.json()).toEqual({
      id: stale.id,
      name: "stale",
      queues: ["emails"],
      capabilities: ["demo.echo"],
      runtimeVersion: "v24.0.0",
      protocolRevision: null,
      protocolCompatible: false,
      registeredAt: stale.registeredAt,
      lastHeartbeat: "2026-01-01T00:00:00.000Z",
      status: "offline",
    });
    expect(crossProject.statusCode).toBe(404);
    expect(crossProject.json()).toMatchObject({ error: { code: "WORKER_NOT_FOUND" } });
  });
});
