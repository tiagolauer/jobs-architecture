import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestPostgres, isDockerAvailable } from "@jobs-architecture/testing";
import { buildApp } from "../src/app.js";
import { createJob, type Job } from "../src/jobs/domain/job.js";
import { JobStatus } from "../src/jobs/domain/job-status.js";
import { PostgresJobRepository } from "../src/jobs/infrastructure/postgres-job-repository.js";
import { controlPlaneMigrations } from "../src/migrations.js";
import { PostgresPlatformStateReader } from "../src/observability/infrastructure/postgres-platform-state-reader.js";
import { createProjectApiKeyLookup } from "../src/projects/application/find-project-by-api-key.js";
import { createProjectApiKey, generateApiKey } from "../src/projects/domain/api-key.js";
import { createProject, type Project } from "../src/projects/domain/project.js";
import { PostgresProjectApiKeyRepository } from "../src/projects/infrastructure/postgres-project-api-key-repository.js";
import { PostgresProjectRepository } from "../src/projects/infrastructure/postgres-project-repository.js";
import { createQueue, type Queue } from "../src/queues/domain/queue.js";
import { PostgresQueueRepository } from "../src/queues/infrastructure/postgres-queue-repository.js";
import { createDatabase } from "../src/shared/database/factory.js";
import { migrate } from "../src/shared/database/migrate.js";
import type { Database } from "../src/shared/database/types.js";
import { createOutboxEvent } from "../src/shared/outbox/domain/outbox-event.js";
import { PostgresOutboxRepository } from "../src/shared/outbox/infrastructure/postgres-outbox-repository.js";
import { createWorker } from "../src/workers/domain/worker.js";
import { PostgresWorkerRepository } from "../src/workers/infrastructure/postgres-worker-repository.js";

const TEST_TIMEOUT = 120_000;
const NOW = new Date("2026-12-08T12:00:00.000Z");
const ADMIN_TOKEN = "admin-token-0123456789abcdef01234567";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("operations against PostgreSQL", () => {
  let database: Database | undefined;
  let postgres: Awaited<ReturnType<typeof createTestPostgres>> | undefined;
  let projectRepository: PostgresProjectRepository;
  let projectApiKeyRepository: PostgresProjectApiKeyRepository;
  let queueRepository: PostgresQueueRepository;
  let jobRepository: PostgresJobRepository;
  let workerRepository: PostgresWorkerRepository;
  let sequence = 0;

  beforeAll(async () => {
    postgres = await createTestPostgres();
    database = createDatabase({ connectionString: postgres.connectionString });
    await migrate(database, controlPlaneMigrations);
    projectRepository = new PostgresProjectRepository(database);
    projectApiKeyRepository = new PostgresProjectApiKeyRepository(database);
    queueRepository = new PostgresQueueRepository(database);
    jobRepository = new PostgresJobRepository(database);
    workerRepository = new PostgresWorkerRepository(database);
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await database?.end();
    await postgres?.stop();
  }, TEST_TIMEOUT);

  const createStoredProject = async (slug: string): Promise<Project> => {
    const project = createProject({ slug });
    await projectRepository.create(project);

    return project;
  };

  const createStoredQueue = async (project: Project, name: string): Promise<Queue> => {
    const queue = createQueue({
      projectId: project.id,
      name,
      concurrency: 5,
      maxAttempts: 3,
      timeoutMs: 1_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await queueRepository.create(queue);

    return queue;
  };

  const createStoredJob = async (queue: Queue, status: Job["status"] = JobStatus.PENDING): Promise<Job> => {
    sequence += 1;
    const job: Job = {
      ...createJob({ projectId: queue.projectId, queueId: queue.id, type: "demo.echo", payload: { sequence } }),
      status,
      createdAt: new Date(NOW.getTime() + sequence * 1_000).toISOString(),
    };
    await jobRepository.create(job);

    return job;
  };

  it("applies migrations idempotently on an existing database", async () => {
    await expect(migrate(database!, controlPlaneMigrations)).resolves.toBeUndefined();
  }, TEST_TIMEOUT);

  it("lists jobs with keyset pagination and filters scoped to the project", async () => {
    const project = await createStoredProject("listing-jobs");
    const other = await createStoredProject("listing-jobs-other");
    const emails = await createStoredQueue(project, "emails");
    const reports = await createStoredQueue(project, "reports");
    const first = await createStoredJob(emails);
    const second = await createStoredJob(reports, JobStatus.DEAD);
    const third = await createStoredJob(emails, JobStatus.DEAD);
    await createStoredJob(await createStoredQueue(other, "emails"));

    const firstPage = await jobRepository.list({ projectId: project.id, limit: 2 });
    const lastOfFirstPage = firstPage.at(-1)!;
    const secondPage = await jobRepository.list({
      projectId: project.id,
      limit: 2,
      after: { createdAt: lastOfFirstPage.createdAt, id: lastOfFirstPage.id },
    });
    const deadInEmails = await jobRepository.list({
      projectId: project.id,
      status: JobStatus.DEAD,
      queueId: emails.id,
      limit: 10,
    });

    expect(firstPage.map(({ id }) => id)).toEqual([third.id, second.id]);
    expect(secondPage.map(({ id }) => id)).toEqual([first.id]);
    expect(deadInEmails.map(({ id }) => id)).toEqual([third.id]);
  }, TEST_TIMEOUT);

  it("lists projects, queues and workers filtered by heartbeat", async () => {
    const project = await createStoredProject("listing-resources");
    const reports = await createStoredQueue(project, "reports");
    const emails = await createStoredQueue(project, "emails");
    const register = async (name: string, lastHeartbeat: string | null): Promise<string> => {
      const created = createWorker({
        projectId: project.id,
        name,
        queues: ["emails"],
        capabilities: ["demo.echo"],
        runtimeVersion: "v24.0.0",
      });

      if (!created.ok) {
        throw new Error(created.error);
      }

      await workerRepository.create({
        ...created.worker,
        registeredAt: new Date(NOW.getTime() - 3_600_000).toISOString(),
        lastHeartbeat,
      });

      return created.worker.id;
    };
    const cutoff = new Date(NOW.getTime() - 30_000).toISOString();
    const online = await register("online", new Date(NOW.getTime() - 5_000).toISOString());
    const stale = await register("stale", new Date(NOW.getTime() - 60_000).toISOString());
    const silent = await register("silent", null);

    const projects = await projectRepository.list(200);
    const queues = await queueRepository.listByProject(project.id);
    const onlineWorkers = await workerRepository.list({ projectId: project.id, heartbeatSince: cutoff, limit: 10 });
    const offlineWorkers = await workerRepository.list({ projectId: project.id, heartbeatBefore: cutoff, limit: 10 });
    const limited = await workerRepository.list({ projectId: project.id, limit: 1 });

    expect(projects.map(({ slug }) => slug)).toEqual([...projects.map(({ slug }) => slug)].sort());
    expect(projects).toContainEqual(project);
    expect(queues.map(({ id }) => id)).toEqual([emails.id, reports.id]);
    expect(onlineWorkers.map(({ id }) => id)).toEqual([online]);
    expect(offlineWorkers.map(({ id }) => id).sort()).toEqual([stale, silent].sort());
    expect(limited.map(({ id }) => id)).toEqual([online]);
  }, TEST_TIMEOUT);

  it("stores several hashed keys per project, revokes one and replaces all on rotation", async () => {
    const project = await createStoredProject("api-keys");
    const [first, second, third] = [generateApiKey(), generateApiKey(), generateApiKey()];
    const firstKey = createProjectApiKey(project.id, "default", first.hash, NOW);
    const secondKey = createProjectApiKey(project.id, "ci", second.hash, new Date(NOW.getTime() + 1_000));

    await projectApiKeyRepository.add(firstKey);
    await projectApiKeyRepository.add(secondKey);
    await expect(projectApiKeyRepository.findProjectIdByHash(first.hash)).resolves.toBe(project.id);
    await expect(projectApiKeyRepository.findProjectIdByHash(second.hash)).resolves.toBe(project.id);
    await expect(projectApiKeyRepository.listByProject(project.id)).resolves.toEqual([firstKey, secondKey]);

    await expect(projectApiKeyRepository.remove(project.id, firstKey.id)).resolves.toBe(true);
    await expect(projectApiKeyRepository.remove(project.id, firstKey.id)).resolves.toBe(false);
    await expect(projectApiKeyRepository.findProjectIdByHash(first.hash)).resolves.toBeUndefined();

    await projectApiKeyRepository.replaceAll(createProjectApiKey(project.id, "default", third.hash, NOW));
    await expect(projectApiKeyRepository.findProjectIdByHash(second.hash)).resolves.toBeUndefined();
    await expect(projectApiKeyRepository.findProjectIdByHash(third.hash)).resolves.toBe(project.id);

    const { rows } = await database!.query<{ key_hash: string }>(
      "SELECT key_hash FROM projects_api_keys WHERE project_id = $1",
      [project.id],
    );
    expect(rows).toEqual([{ key_hash: third.hash }]);
  }, TEST_TIMEOUT);

  it("authenticates project keys end to end and isolates projects", async () => {
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      projectApiKeyRepository,
      auth: {
        adminToken: ADMIN_TOKEN,
        findProjectIdByApiKey: createProjectApiKeyLookup(projectApiKeyRepository),
      },
    });

    try {
      const createProjectThroughApi = async (slug: string) => (await app.inject({
        method: "POST",
        url: "/api/v1/projects",
        headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
        payload: { slug },
      })).json<{ id: string; apiKey: string }>();
      const billing = await createProjectThroughApi("auth-billing");
      const shipping = await createProjectThroughApi("auth-shipping");
      const queuePayload = {
        name: "default",
        concurrency: 1,
        maxAttempts: 3,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      };

      const ownQueue = await app.inject({
        method: "POST",
        url: `/api/v1/projects/${billing.id}/queues`,
        headers: { authorization: `Bearer ${billing.apiKey}` },
        payload: queuePayload,
      });
      const foreignQueue = await app.inject({
        method: "POST",
        url: `/api/v1/projects/${shipping.id}/queues`,
        headers: { authorization: `Bearer ${billing.apiKey}` },
        payload: queuePayload,
      });
      const anonymous = await app.inject({ method: "GET", url: `/api/v1/projects/${billing.id}/queues` });

      expect(ownQueue.statusCode).toBe(201);
      expect(foreignQueue.statusCode).toBe(403);
      expect(anonymous.statusCode).toBe(401);
      await expect(queueRepository.listByProject(shipping.id)).resolves.toEqual([]);
    } finally {
      await app.close();
    }
  }, TEST_TIMEOUT);

  it("reads the unfinished backlog, pending outbox age and online workers", async () => {
    const project = await createStoredProject("platform-state");
    const queue = await createStoredQueue(project, "state");
    await createStoredJob(queue, JobStatus.PENDING);
    await createStoredJob(queue, JobStatus.PENDING);
    await createStoredJob(queue, JobStatus.RUNNING);
    await createStoredJob(queue, JobStatus.SUCCEEDED);
    const outboxRepository = new PostgresOutboxRepository(database!);
    await outboxRepository.create({
      ...createOutboxEvent({
        eventType: "execution.requested",
        aggregateType: "execution",
        aggregateId: "exe_state_pending",
        projectId: project.id,
        payload: {},
      }),
      createdAt: new Date(NOW.getTime() - 90_000).toISOString(),
    });
    const created = createWorker({
      projectId: project.id,
      name: "state-worker",
      queues: ["state"],
      capabilities: [],
      runtimeVersion: "v24.0.0",
    });

    if (!created.ok) {
      throw new Error(created.error);
    }

    await workerRepository.create({ ...created.worker, lastHeartbeat: new Date(NOW.getTime() - 1_000).toISOString() });

    const state = await new PostgresPlatformStateReader(database!).read(NOW);

    expect(state.jobBacklog.filter(({ projectId }) => projectId === project.id).sort((a, b) => a.status.localeCompare(b.status)))
      .toEqual([
        { projectId: project.id, queueName: "state", status: "pending", count: 2 },
        { projectId: project.id, queueName: "state", status: "running", count: 1 },
      ]);
    expect(state.outboxPendingEvents).toBe(1);
    expect(state.outboxOldestPendingAgeSeconds).toBe(90);
    expect(state.workersOnline).toBeGreaterThanOrEqual(1);
  }, TEST_TIMEOUT);
});
