import { afterEach, describe, expect, it } from "vitest";
import { MAX_EXECUTION_TIMEOUT_MS } from "../src/shared/execution-timeout.js";
import { buildApp } from "../src/app.js";
import type { ExecutionCoordinator } from "../src/executions/application/execution-coordinator.js";
import type { ExecutionRepository } from "../src/executions/application/execution-repository.js";
import { createExecution, type Execution } from "../src/executions/domain/execution.js";
import { ExecutionStatus } from "../src/executions/domain/execution-status.js";
import type { JobRepository } from "../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../src/jobs/domain/job.js";
import { JobStatus, type JobStatus as JobStatusValue } from "../src/jobs/domain/job-status.js";
import type {
  CreateProjectRepositoryResult,
  ProjectRepository,
} from "../src/projects/application/project-repository.js";
import { createProject, type Project } from "../src/projects/domain/project.js";
import type { CreateQueueRepositoryResult, QueueRepository } from "../src/queues/application/queue-repository.js";
import { createQueue, type Queue } from "../src/queues/domain/queue.js";
import type { DatabaseSession } from "../src/shared/database/types.js";
import type { OutboxRepository } from "../src/shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../src/shared/outbox/application/outbox-service.js";
import type { OutboxEvent } from "../src/shared/outbox/domain/outbox-event.js";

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
}

class InMemoryJobRepository implements JobRepository {
  private readonly jobs = new Map<string, Job>();
  private readonly idempotencyKeys = new Map<string, Readonly<{ requestHash: string; job: Job }>>();

  async create(job: Job): Promise<void> {
    this.jobs.set(job.id, job);
  }

  async save(job: Job): Promise<void> {
    this.jobs.set(job.id, job);
  }

  async transitionStatus(
    projectId: string,
    jobId: string,
    expectedStatuses: readonly JobStatusValue[],
    status: JobStatusValue,
  ): Promise<Job | undefined> {
    const job = await this.findById(projectId, jobId);

    if (!job || !expectedStatuses.includes(job.status)) {
      return undefined;
    }

    const transitionedJob = { ...job, status };
    this.jobs.set(job.id, transitionedJob);

    return transitionedJob;
  }

  async findById(projectId: string, jobId: string): Promise<Job | undefined> {
    const job = this.jobs.get(jobId);

    return job?.projectId === projectId ? job : undefined;
  }

  async findByJobId(jobId: string): Promise<Job | undefined> {
    return this.jobs.get(jobId);
  }

  async createIdempotently(
    job: Job,
    idempotency: Readonly<{ projectId: string; key: string; requestHash: string }>,
  ): Promise<
    | Readonly<{ ok: true; job: Job; created: boolean }>
    | Readonly<{ ok: false; error: "IDEMPOTENCY_KEY_CONFLICT" }>
  > {
    const idempotencyKey = `${idempotency.projectId}:${idempotency.key}`;
    const existing = this.idempotencyKeys.get(idempotencyKey);

    if (existing) {
      return existing.requestHash === idempotency.requestHash
        ? { ok: true, job: existing.job, created: false }
        : { ok: false, error: "IDEMPOTENCY_KEY_CONFLICT" };
    }

    this.jobs.set(job.id, job);
    this.idempotencyKeys.set(idempotencyKey, { requestHash: idempotency.requestHash, job });

    return { ok: true, job, created: true };
  }
}

class InMemoryExecutionRepository implements ExecutionRepository {
  private readonly executions = new Map<string, Execution>();

  async create(execution: Execution): Promise<void> {
    this.executions.set(execution.id, execution);
  }

  async findById(executionId: string): Promise<Execution | undefined> {
    return this.executions.get(executionId);
  }

  async save(execution: Execution): Promise<void> {
    this.executions.set(execution.id, execution);
  }

  async listByJob(jobId: string): Promise<readonly Execution[]> {
    return [...this.executions.values()].filter((execution) => execution.jobId === jobId);
  }

  async findLatestByJobId(jobId: string): Promise<Execution | undefined> {
    return [...this.executions.values()]
      .filter((execution) => execution.jobId === jobId)
      .sort((left, right) => right.attempt - left.attempt)[0];
  }
}

class InMemoryOutboxRepository implements OutboxRepository {
  readonly events: OutboxEvent[] = [];

  async create(event: OutboxEvent): Promise<void> {
    this.events.push(event);
  }
}

class InMemoryOutboxService implements OutboxService {
  async transaction<T>(operation: (database: DatabaseSession) => Promise<T>): Promise<T> {
    return operation({} as DatabaseSession);
  }
}

const executionCoordinator: ExecutionCoordinator = {
  dispatchJob: async (job) => ({
    ok: true,
    executionId: "exe_550e8400-e29b-41d4-a716-446655440000",
    job,
  }),
};

describe("job HTTP routes", () => {
  const apps: Array<ReturnType<typeof buildApp>> = [];

  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });

  it("submits and retrieves a job by project and queue name", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const jobRepository = new InMemoryJobRepository();
    const project = createProject({ slug: "control-plane" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await projectRepository.create(project);
    await queueRepository.create(queue);
    const app = buildApp({ projectRepository, queueRepository, jobRepository, executionCoordinator });
    apps.push(app);

    const created = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/jobs`,
      payload: {
        type: "email.send",
        queue: "emails",
        payload: { recipient: "ada@example.com" },
        options: { maxAttempts: 2, timeoutMs: MAX_EXECUTION_TIMEOUT_MS },
      },
    });

    expect(created.statusCode).toBe(201);
    expect(created.json()).toMatchObject({
      id: expect.stringMatching(/^job_/),
      type: "email.send",
      status: "pending",
      queue: "emails",
    });
    expect(Number.isNaN(Date.parse(created.json<{ createdAt: string }>().createdAt))).toBe(false);

    const job = created.json<{ id: string }>();
    const persistedJob = await jobRepository.findById(project.id, job.id);
    await jobRepository.save({ ...persistedJob!, nextAttemptAt: "2026-08-15T12:00:40.000Z" });
    const found = await app.inject({ method: "GET", url: `/api/v1/projects/${project.id}/jobs/${job.id}` });

    expect(found.statusCode).toBe(200);
    expect(found.json()).toEqual({
      ...created.json(),
      nextAttemptAt: "2026-08-15T12:00:40.000Z",
      maxAttempts: 2,
    });

    const queueDefaultJob = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/jobs`,
      payload: { type: "email.send", queue: "emails", payload: {} },
    });
    const queueDefaultJobId = queueDefaultJob.json<{ id: string }>().id;
    const queueDefaultFound = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}/jobs/${queueDefaultJobId}`,
    });

    expect(queueDefaultFound.json()).toMatchObject({ nextAttemptAt: null, maxAttempts: 3 });
  });

  it("keeps future jobs scheduled without dispatching them", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const jobRepository = new InMemoryJobRepository();
    const project = createProject({ slug: "scheduled-jobs" });
    const queue = createQueue({
      projectId: project.id,
      name: "scheduled",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    const dispatchedJobIds: string[] = [];
    const scheduledAt = new Date(Date.now() + 60_000).toISOString();
    await projectRepository.create(project);
    await queueRepository.create(queue);
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      executionCoordinator: {
        dispatchJob: async (job) => {
          dispatchedJobIds.push(job.id);

          return {
            ok: true,
            executionId: "exe_550e8400-e29b-41d4-a716-446655440000",
            job: { ...job, status: JobStatus.QUEUED },
          };
        },
      },
    });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/jobs`,
      payload: { type: "email.send", queue: queue.name, payload: {}, scheduledAt },
    });

    expect(response.statusCode).toBe(201);
    expect(response.json()).toMatchObject({ status: "scheduled", scheduledAt });
    const job = response.json<{ id: string }>();
    await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({
      scheduledAt: new Date(scheduledAt),
    });
    expect(dispatchedJobIds).toEqual([]);
  });

  it.each([JobStatus.PENDING, JobStatus.SCHEDULED] as const)("cancels %s jobs idempotently", async (status) => {
    const projectRepository = new InMemoryProjectRepository();
    const jobRepository = new InMemoryJobRepository();
    const project = createProject({ slug: `cancel-${status}` });
    const job: Job = {
      ...createJob({ projectId: project.id, queueId: "que_550e8400-e29b-41d4-a716-446655440000", payload: {} }),
      status,
    };
    await projectRepository.create(project);
    await jobRepository.create(job);
    const app = buildApp({
      projectRepository,
      queueRepository: new InMemoryQueueRepository(),
      jobRepository,
      executionCoordinator,
    });
    apps.push(app);

    const request = { method: "POST" as const, url: `/api/v1/projects/${project.id}/jobs/${job.id}/cancel` };
    const first = await app.inject(request);
    const second = await app.inject(request);

    expect(first.statusCode).toBe(200);
    expect(first.json()).toEqual({ id: job.id, status: "cancelled" });
    expect(second.statusCode).toBe(200);
    expect(second.json()).toEqual(first.json());
    await expect(jobRepository.findById(project.id, job.id)).resolves.toMatchObject({ status: JobStatus.CANCELLED });
  });

  it("returns cancelling for a running job without duplicating its request", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    const outboxRepository = new InMemoryOutboxRepository();
    const project = createProject({ slug: "cancel-running" });
    const job: Job = {
      ...createJob({ projectId: project.id, queueId: "que_550e8400-e29b-41d4-a716-446655440000", payload: {} }),
      status: JobStatus.RUNNING,
    };
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
      workerId: "wrk_550e8400-e29b-41d4-a716-446655440000",
    } as const;
    await projectRepository.create(project);
    await jobRepository.create(job);
    await executionRepository.create(execution);
    const app = buildApp({
      projectRepository,
      queueRepository: new InMemoryQueueRepository(),
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService: new InMemoryOutboxService(),
      executionCoordinator,
    });
    apps.push(app);

    const request = { method: "POST" as const, url: `/api/v1/projects/${project.id}/jobs/${job.id}/cancel` };
    const first = await app.inject(request);
    const second = await app.inject(request);

    expect(first.statusCode).toBe(200);
    expect(first.json()).toEqual({ id: job.id, status: "cancelling" });
    expect(second.json()).toEqual(first.json());
    expect(outboxRepository.events).toHaveLength(1);
  });

  it("cancels a queued job together with its dispatched execution", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    const outboxRepository = new InMemoryOutboxRepository();
    const project = createProject({ slug: "cancel-queued" });
    const job: Job = {
      ...createJob({ projectId: project.id, queueId: "que_550e8400-e29b-41d4-a716-446655440000", payload: {} }),
      status: JobStatus.QUEUED,
    };
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.DISPATCHED } as const;
    await projectRepository.create(project);
    await jobRepository.create(job);
    await executionRepository.create(execution);
    const app = buildApp({
      projectRepository,
      queueRepository: new InMemoryQueueRepository(),
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService: new InMemoryOutboxService(),
      executionCoordinator,
    });
    apps.push(app);

    const request = { method: "POST" as const, url: `/api/v1/projects/${project.id}/jobs/${job.id}/cancel` };
    const first = await app.inject(request);
    const second = await app.inject(request);
    const executions = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${project.id}/jobs/${job.id}/executions`,
    });

    expect(first.statusCode).toBe(200);
    expect(first.json()).toEqual({ id: job.id, status: "cancelled" });
    expect(second.json()).toEqual(first.json());
    expect(executions.json()).toEqual([
      expect.objectContaining({ id: execution.id, status: "cancelled", finishedAt: expect.any(String) }),
    ]);
    expect(outboxRepository.events).toEqual([]);
  });

  it("isolates cancellation by project and rejects jobs that already finished", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const jobRepository = new InMemoryJobRepository();
    const owner = createProject({ slug: "cancel-owner" });
    const otherProject = createProject({ slug: "cancel-other" });
    const job: Job = {
      ...createJob({ projectId: owner.id, queueId: "que_550e8400-e29b-41d4-a716-446655440000", payload: {} }),
      status: JobStatus.SUCCEEDED,
    };
    await projectRepository.create(owner);
    await projectRepository.create(otherProject);
    await jobRepository.create(job);
    const app = buildApp({
      projectRepository,
      queueRepository: new InMemoryQueueRepository(),
      jobRepository,
      executionRepository: new InMemoryExecutionRepository(),
      outboxRepository: new InMemoryOutboxRepository(),
      outboxService: new InMemoryOutboxService(),
      executionCoordinator,
    });
    apps.push(app);

    const isolated = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${otherProject.id}/jobs/${job.id}/cancel`,
    });
    const conflict = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${owner.id}/jobs/${job.id}/cancel`,
    });

    expect(isolated.statusCode).toBe(404);
    expect(isolated.json()).toEqual({
      error: { code: "JOB_NOT_FOUND", message: "Job not found", requestId: expect.any(String) },
    });
    expect(conflict.statusCode).toBe(409);
    expect(conflict.json()).toEqual({
      error: { code: "JOB_NOT_CANCELLABLE", message: "Job cannot be cancelled", requestId: expect.any(String) },
    });
  });

  it("returns the original job for repeated submissions with the same idempotency key", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const project = createProject({ slug: "control-plane" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await projectRepository.create(project);
    await queueRepository.create(queue);
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository: new InMemoryJobRepository(),
      executionCoordinator,
    });
    apps.push(app);

    const request = {
      method: "POST" as const,
      url: `/api/v1/projects/${project.id}/jobs`,
      headers: { "idempotency-key": "email-ada-1" },
      payload: {
        type: "email.send",
        queue: "emails",
        payload: { recipient: "ada@example.com", metadata: { campaign: "welcome", locale: "pt-BR" } },
        options: { maxAttempts: 2, timeoutMs: 10_000 },
      },
    };
    const first = await app.inject(request);
    const second = await app.inject({
      ...request,
      payload: {
        ...request.payload,
        payload: { metadata: { locale: "pt-BR", campaign: "welcome" }, recipient: "ada@example.com" },
      },
    });

    expect(first.statusCode).toBe(201);
    expect(second.statusCode).toBe(201);
    expect(second.json()).toEqual(first.json());
  });

  it("rejects a reused idempotency key with a different request", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const project = createProject({ slug: "control-plane" });
    const queue = createQueue({
      projectId: project.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await projectRepository.create(project);
    await queueRepository.create(queue);
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository: new InMemoryJobRepository(),
      executionCoordinator,
    });
    apps.push(app);

    const request = {
      method: "POST" as const,
      url: `/api/v1/projects/${project.id}/jobs`,
      headers: { "idempotency-key": "email-ada-1" },
      payload: { type: "email.send", queue: "emails", payload: { recipient: "ada@example.com" } },
    };
    await app.inject(request);
    const response = await app.inject({
      ...request,
      payload: { ...request.payload, payload: { recipient: "grace@example.com" } },
    });

    expect(response.statusCode).toBe(409);
    expect(response.json()).toEqual({
      error: {
        code: "IDEMPOTENCY_KEY_CONFLICT",
        message: "Idempotency key conflicts with a different request",
        requestId: expect.any(String),
      },
    });
  });

  it("rejects an empty idempotency key through the shared error contract", async () => {
    const project = createProject({ slug: "control-plane" });
    const app = buildApp({
      projectRepository: new InMemoryProjectRepository(),
      queueRepository: new InMemoryQueueRepository(),
      jobRepository: new InMemoryJobRepository(),
    });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/jobs`,
      headers: { "idempotency-key": " " },
      payload: { type: "email.send", queue: "emails", payload: {} },
    });

    expect(response.statusCode).toBe(400);
    expect(response.json()).toEqual({
      error: { code: "VALIDATION_ERROR", message: "Request validation failed", requestId: expect.any(String) },
    });
  });

  it("returns the shared error contract when the queue is missing", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const project = createProject({ slug: "control-plane" });
    await projectRepository.create(project);
    const app = buildApp({
      projectRepository,
      queueRepository: new InMemoryQueueRepository(),
      jobRepository: new InMemoryJobRepository(),
      executionCoordinator,
    });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/jobs`,
      payload: { type: "email.send", queue: "missing", payload: {}, options: {} },
    });

    expect(response.statusCode).toBe(404);
    expect(response.json()).toEqual({
      error: { code: "QUEUE_NOT_FOUND", message: "Queue not found", requestId: expect.any(String) },
    });
  });

  it("does not expose a job through another project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const queueRepository = new InMemoryQueueRepository();
    const jobRepository = new InMemoryJobRepository();
    const owner = createProject({ slug: "owner" });
    const otherProject = createProject({ slug: "other" });
    const queue = createQueue({
      projectId: owner.id,
      name: "emails",
      concurrency: 1,
      maxAttempts: 3,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    });
    await projectRepository.create(owner);
    await projectRepository.create(otherProject);
    await queueRepository.create(queue);
    const app = buildApp({ projectRepository, queueRepository, jobRepository, executionCoordinator });
    apps.push(app);

    const created = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${owner.id}/jobs`,
      payload: { type: "email.send", queue: "emails", payload: {}, options: {} },
    });
    const job = created.json<{ id: string }>();
    const response = await app.inject({ method: "GET", url: `/api/v1/projects/${otherProject.id}/jobs/${job.id}` });

    expect(response.statusCode).toBe(404);
    expect(response.json()).toEqual({
      error: { code: "JOB_NOT_FOUND", message: "Job not found", requestId: expect.any(String) },
    });
  });

  it("lists and retrieves executions only through their job project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    const owner = createProject({ slug: "owner" });
    const otherProject = createProject({ slug: "other" });
    const job = createJob({ projectId: owner.id, queueId: "que_550e8400-e29b-41d4-a716-446655440000", payload: {} });
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.ABANDONED,
      workerId: "wrk_550e8400-e29b-41d4-a716-446655440000",
      startedAt: "2026-08-15T12:00:00.000Z",
      leaseExpiresAt: "2026-08-15T12:00:30.000Z",
    } as const;
    await projectRepository.create(owner);
    await projectRepository.create(otherProject);
    await jobRepository.create(job);
    await executionRepository.create(execution);
    const app = buildApp({
      projectRepository,
      queueRepository: new InMemoryQueueRepository(),
      jobRepository,
      executionRepository,
      executionCoordinator,
    });
    apps.push(app);

    const expected = {
      id: execution.id,
      jobId: job.id,
      workerId: execution.workerId,
      attempt: execution.attempt,
      status: execution.status,
      startedAt: execution.startedAt,
      finishedAt: execution.finishedAt,
      leaseExpiresAt: execution.leaseExpiresAt,
      result: execution.result,
    };
    const listed = await app.inject({ method: "GET", url: `/api/v1/projects/${owner.id}/jobs/${job.id}/executions` });
    const found = await app.inject({ method: "GET", url: `/api/v1/projects/${owner.id}/executions/${execution.id}` });
    const crossProjectList = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${otherProject.id}/jobs/${job.id}/executions`,
    });
    const crossProjectExecution = await app.inject({
      method: "GET",
      url: `/api/v1/projects/${otherProject.id}/executions/${execution.id}`,
    });

    expect(listed.statusCode).toBe(200);
    expect(listed.json()).toEqual([expected]);
    expect(found.statusCode).toBe(200);
    expect(found.json()).toEqual(expected);
    expect(crossProjectList.statusCode).toBe(404);
    expect(crossProjectList.json()).toEqual({
      error: { code: "JOB_NOT_FOUND", message: "Job not found", requestId: expect.any(String) },
    });
    expect(crossProjectExecution.statusCode).toBe(404);
    expect(crossProjectExecution.json()).toEqual({
      error: { code: "EXECUTION_NOT_FOUND", message: "Execution not found", requestId: expect.any(String) },
    });
  });

  it("rejects invalid job payloads through the shared error contract", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const project = createProject({ slug: "control-plane" });
    await projectRepository.create(project);
    const app = buildApp({
      projectRepository,
      queueRepository: new InMemoryQueueRepository(),
      jobRepository: new InMemoryJobRepository(),
      executionCoordinator,
    });
    apps.push(app);

    for (const options of [
      { maxAttempts: 0 },
      { timeoutMs: MAX_EXECUTION_TIMEOUT_MS + 1 },
    ]) {
      const response = await app.inject({
        method: "POST",
        url: `/api/v1/projects/${project.id}/jobs`,
        payload: { type: "email.send", queue: "emails", payload: {}, options },
      });

      expect(response.statusCode).toBe(400);
      expect(response.json()).toEqual({
        error: { code: "VALIDATION_ERROR", message: "Request validation failed", requestId: expect.any(String) },
      });
    }
  });
});
