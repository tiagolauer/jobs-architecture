import { describe, expect, it } from "vitest";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { submitJob } from "../../src/jobs/application/submit-job.js";
import type { Job } from "../../src/jobs/domain/job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import type { ExecutionCoordinator } from "../../src/executions/application/execution-coordinator.js";
import type { ProjectLookup } from "../../src/projects/application/project-lookup.js";
import type { QueueLookup } from "../../src/queues/application/queue-lookup.js";
import type { Queue } from "../../src/queues/domain/queue.js";
import { QueueStatus } from "../../src/queues/domain/queue-status.js";

class InMemoryJobRepository implements JobRepository {
  readonly jobs = new Map<string, Job>();
  private readonly idempotencyKeys = new Map<string, Readonly<{ requestHash: string; job: Job }>>();

  async create(job: Job): Promise<void> {
    this.jobs.set(job.id, job);
  }

  async save(job: Job): Promise<void> {
    this.jobs.set(job.id, job);
  }

  async transitionStatus(): Promise<Job | undefined> {
    return undefined;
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
      const storedJob = this.jobs.get(existing.job.id) ?? existing.job;

      return existing.requestHash === idempotency.requestHash
        ? { ok: true, job: storedJob, created: false }
        : { ok: false, error: "IDEMPOTENCY_KEY_CONFLICT" };
    }

    this.jobs.set(job.id, job);
    this.idempotencyKeys.set(idempotencyKey, { requestHash: idempotency.requestHash, job });

    return { ok: true, job, created: true };
  }
}

class InMemoryExecutionCoordinator implements ExecutionCoordinator {
  readonly dispatchedJobIds: string[] = [];

  constructor(private readonly jobRepository: InMemoryJobRepository) {}

  async dispatchJob(job: Job): Promise<Readonly<{ ok: true; executionId: string }>> {
    this.dispatchedJobIds.push(job.id);
    await this.jobRepository.save({ ...job, status: JobStatus.QUEUED });

    return { ok: true, executionId: "exe_550e8400-e29b-41d4-a716-446655440000" };
  }
}

const project = { id: "prj_550e8400-e29b-41d4-a716-446655440000", slug: "control-plane" };
const otherProject = { id: "prj_660e8400-e29b-41d4-a716-446655440000", slug: "scheduler" };
const queue: Queue = {
  id: "que_550e8400-e29b-41d4-a716-446655440000",
  projectId: project.id,
  name: "emails",
  concurrency: 1,
  maxAttempts: 1,
  timeoutMs: 1,
  retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
  status: QueueStatus.ACTIVE,
  enabled: true,
  createdAt: "2026-08-15T00:00:00.000Z",
};

const projectLookup: ProjectLookup = {
  getById: async (projectId) => {
    if (projectId === project.id) {
      return project;
    }

    return projectId === otherProject.id ? otherProject : undefined;
  },
};

const queueLookup: QueueLookup = {
  getById: async (projectId, queueId) => (projectId === queue.projectId && queueId === queue.id ? queue : undefined),
  getByName: async (projectId, name) => (projectId === queue.projectId && name === queue.name ? queue : undefined),
};

describe("submitJob", () => {
  it("dispatches immediate jobs after persisting them", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionCoordinator = new InMemoryExecutionCoordinator(jobRepository);
    const result = await submitJob({
      projectLookup,
      queueLookup,
      jobRepository,
      executionCoordinator,
      job: { projectId: project.id, queueName: queue.name, payload: { recipient: "ada@example.com" } },
    });

    expect(result).toMatchObject({ ok: true, job: { status: JobStatus.QUEUED, scheduledAt: null } });

    if (!result.ok) {
      throw new Error("Job submission should succeed");
    }

    await expect(jobRepository.findById(project.id, result.job.id)).resolves.toEqual(result.job);
    expect(executionCoordinator.dispatchedJobIds).toEqual([result.job.id]);
  });

  it.each([
    ["past", -1_000],
    ["current", 0],
  ] as const)("dispatches jobs scheduled for the %s time", async (_label, offsetMs) => {
    const jobRepository = new InMemoryJobRepository();
    const executionCoordinator = new InMemoryExecutionCoordinator(jobRepository);
    const scheduledAt = new Date(Date.now() + offsetMs);
    const result = await submitJob({
      projectLookup,
      queueLookup,
      jobRepository,
      executionCoordinator,
      job: {
        projectId: project.id,
        queueName: queue.name,
        payload: { recipient: "ada@example.com" },
        scheduledAt,
      },
    });

    expect(result).toMatchObject({ ok: true, job: { status: JobStatus.QUEUED, scheduledAt } });
    expect(executionCoordinator.dispatchedJobIds).toHaveLength(1);
  });

  it("persists future jobs as scheduled", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionCoordinator = new InMemoryExecutionCoordinator(jobRepository);
    const scheduledAt = new Date(Date.now() + 60_000);
    const result = await submitJob({
      projectLookup,
      queueLookup,
      jobRepository,
      executionCoordinator,
      job: { projectId: project.id, queueName: queue.name, payload: { recipient: "ada@example.com" }, scheduledAt },
    });

    expect(result).toMatchObject({ ok: true, job: { status: JobStatus.SCHEDULED, scheduledAt } });
    expect(executionCoordinator.dispatchedJobIds).toEqual([]);
  });

  it("does not dispatch an idempotent repeat", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionCoordinator = new InMemoryExecutionCoordinator(jobRepository);
    const input = {
      projectLookup,
      queueLookup,
      jobRepository,
      executionCoordinator,
      idempotencyKey: "email-ada-1",
      job: { projectId: project.id, queueName: queue.name, payload: { recipient: "ada@example.com" } },
    };

    const first = await submitJob(input);
    const second = await submitJob(input);

    expect(first).toEqual(second);
    expect(executionCoordinator.dispatchedJobIds).toHaveLength(1);
  });

  it("persists an immediate job as pending without dispatching while its queue is paused", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionCoordinator = new InMemoryExecutionCoordinator(jobRepository);
    const pausedQueue = { ...queue, status: QueueStatus.PAUSED, enabled: false } as const;
    const pausedQueueLookup: QueueLookup = {
      getById: async () => pausedQueue,
      getByName: async () => pausedQueue,
    };
    const result = await submitJob({
      projectLookup,
      queueLookup: pausedQueueLookup,
      jobRepository,
      executionCoordinator,
      job: { projectId: project.id, queueName: pausedQueue.name, payload: { recipient: "ada@example.com" } },
    });

    expect(result).toMatchObject({ ok: true, job: { status: JobStatus.PENDING } });
    expect(executionCoordinator.dispatchedJobIds).toEqual([]);
  });

  it("accepts a persisted pending job when its queue pauses before dispatch", async () => {
    const jobRepository = new InMemoryJobRepository();
    const pausedQueue = { ...queue, status: QueueStatus.PAUSED, enabled: false } as const;
    let lookupCount = 0;
    const racingQueueLookup: QueueLookup = {
      getById: async () => pausedQueue,
      getByName: async () => {
        lookupCount += 1;
        return lookupCount === 1 ? queue : pausedQueue;
      },
    };
    const result = await submitJob({
      projectLookup,
      queueLookup: racingQueueLookup,
      jobRepository,
      executionCoordinator: { dispatchJob: async () => ({ ok: false, error: "JOB_NOT_DISPATCHABLE" }) },
      job: { projectId: project.id, queueName: queue.name, payload: {} },
    });

    expect(result).toMatchObject({ ok: true, job: { status: JobStatus.PENDING } });
    expect(jobRepository.jobs.size).toBe(1);
  });

  it("does not mask a dispatch refusal while the persisted state remains active", async () => {
    const jobRepository = new InMemoryJobRepository();

    await expect(submitJob({
      projectLookup,
      queueLookup,
      jobRepository,
      executionCoordinator: { dispatchJob: async () => ({ ok: false, error: "JOB_NOT_DISPATCHABLE" }) },
      job: { projectId: project.id, queueName: queue.name, payload: {} },
    })).resolves.toEqual({ ok: false, error: "JOB_NOT_DISPATCHABLE" });
  });

  it("rejects an idempotency key reused with a different schedule", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionCoordinator = new InMemoryExecutionCoordinator(jobRepository);
    const submitAt = async (scheduledAt: Date) =>
      submitJob({
        projectLookup,
        queueLookup,
        jobRepository,
        executionCoordinator,
        idempotencyKey: "email-ada-scheduled",
        job: {
          projectId: project.id,
          queueName: queue.name,
          payload: { recipient: "ada@example.com" },
          scheduledAt,
        },
      });

    await submitAt(new Date(Date.now() + 60_000));

    await expect(submitAt(new Date(Date.now() + 120_000))).resolves.toEqual({
      ok: false,
      error: "IDEMPOTENCY_KEY_CONFLICT",
    });
  });

  it("does not submit a job to a queue outside its project", async () => {
    const result = await submitJob({
      projectLookup,
      queueLookup,
      jobRepository: new InMemoryJobRepository(),
      executionCoordinator: new InMemoryExecutionCoordinator(new InMemoryJobRepository()),
      job: {
        projectId: otherProject.id,
        queueName: queue.name,
        payload: {},
      },
    });

    expect(result).toEqual({ ok: false, error: "QUEUE_NOT_FOUND" });
  });
});
