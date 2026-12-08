import { describe, expect, it } from "vitest";
import { dispatchJob, prepareExecutionDispatch } from "../../src/executions/application/dispatch-job.js";
import type { ExecutionRepository } from "../../src/executions/application/execution-repository.js";
import type { Execution } from "../../src/executions/domain/execution.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import type { Job } from "../../src/jobs/domain/job.js";
import { SLOT_HOLDING_JOB_STATUSES, type JobStatus as JobStatusValue } from "../../src/jobs/domain/job-status.js";
import type { DatabaseSession } from "../../src/shared/database/types.js";
import type { OutboxRepository } from "../../src/shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../src/shared/outbox/application/outbox-service.js";
import type { OutboxEvent } from "../../src/shared/outbox/domain/outbox-event.js";
import { InMemoryJobEventRepository } from "../support/in-memory-job-event-repository.js";
import type { QueueRepository } from "../../src/queues/application/queue-repository.js";
import type { Queue } from "../../src/queues/domain/queue.js";
import { QueueStatus } from "../../src/queues/domain/queue-status.js";

class InMemoryJobRepository implements JobRepository {
  readonly jobs = new Map<string, Job>();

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
    const storedJob = await this.findById(projectId, jobId);

    if (!storedJob || !expectedStatuses.includes(storedJob.status)) {
      return undefined;
    }

    const transitionedJob = { ...storedJob, status };
    this.jobs.set(jobId, transitionedJob);

    return transitionedJob;
  }

  async createIdempotently(job: Job): Promise<Readonly<{ ok: true; job: Job; created: boolean }>> {
    this.jobs.set(job.id, job);

    return { ok: true, job, created: true };
  }

  async findById(projectId: string, jobId: string): Promise<Job | undefined> {
    const storedJob = this.jobs.get(jobId);

    return storedJob?.projectId === projectId ? storedJob : undefined;
  }

  async findByJobId(jobId: string): Promise<Job | undefined> {
    return this.jobs.get(jobId);
  }

  async countSlotHoldingByQueue(queueId: string): Promise<number> {
    return [...this.jobs.values()].filter((storedJob) =>
      storedJob.queueId === queueId && SLOT_HOLDING_JOB_STATUSES.includes(storedJob.status)).length;
  }

  async hasPendingAhead(candidate: Pick<Job, "id" | "queueId" | "createdAt">): Promise<boolean> {
    return [...this.jobs.values()].some((storedJob) =>
      storedJob.queueId === candidate.queueId
      && storedJob.status === "pending"
      && storedJob.id !== candidate.id
      && storedJob.createdAt < candidate.createdAt);
  }
}

class InMemoryExecutionRepository implements ExecutionRepository {
  readonly executions = new Map<string, Execution>();

  async create(execution: Execution): Promise<void> {
    this.executions.set(execution.id, execution);
  }

  async save(execution: Execution): Promise<void> {
    this.executions.set(execution.id, execution);
  }

  async findById(executionId: string): Promise<Execution | undefined> {
    return this.executions.get(executionId);
  }

  async listByJob(jobId: string): Promise<readonly Execution[]> {
    return [...this.executions.values()].filter((execution) => execution.jobId === jobId);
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

const job: Job = {
  id: "job_550e8400-e29b-41d4-a716-446655440000",
  projectId: "prj_550e8400-e29b-41d4-a716-446655440000",
  queueId: "que_550e8400-e29b-41d4-a716-446655440000",
  type: "email.send",
  payload: { recipient: "ada@example.com" },
  options: {},
  status: "pending",
  scheduledAt: null,
  createdAt: "2026-08-15T12:00:00.000Z",
};

const queue: Queue = {
  id: job.queueId,
  projectId: job.projectId,
  name: "emails",
  concurrency: 1,
  maxAttempts: 1,
  timeoutMs: 30_000,
  retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
  status: QueueStatus.ACTIVE,
  enabled: true,
  createdAt: job.createdAt,
};

const queueRepository: QueueRepository = {
  create: async () => ({ ok: true }),
  findByIdAndProjectId: async (queueId, projectId) =>
    queue.id === queueId && queue.projectId === projectId ? queue : undefined,
  findByNameAndProjectId: async (name, projectId) =>
    queue.name === name && queue.projectId === projectId ? queue : undefined,
  setStatus: async () => queue,
};

describe("dispatchJob", () => {
  it("prefers a job timeout override over the queue timeout", () => {
    const dispatch = prepareExecutionDispatch({
      job: { ...job, options: { timeoutMs: 10_000 } },
      queueName: "emails",
      timeoutMs: 30_000,
    });

    expect(dispatch.event.payload).toMatchObject({ payload: { timeoutMs: 10_000 } });
  });

  it("creates and dispatches one execution for a pending job", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const outboxRepository = new InMemoryOutboxRepository();
    const outboxService = new InMemoryOutboxService();
    await jobRepository.create(job);

    const result = await dispatchJob({
      job,
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository,
      outboxRepository,
      outboxService,
    });

    expect(result).toMatchObject({
      ok: true,
      executionId: expect.stringMatching(/^exe_/),
      job: { status: "queued" },
    });

    if (!result.ok) {
      throw new Error("Job dispatch should succeed");
    }

    expect(jobRepository.jobs.get(job.id)).toMatchObject({ status: "queued" });
    expect(executionRepository.executions.get(result.executionId)).toMatchObject({
      id: result.executionId,
      jobId: job.id,
      attempt: 1,
      status: "dispatched",
    });
    expect(jobEventRepository.events).toEqual([
      expect.objectContaining({
        projectId: job.projectId,
        jobId: job.id,
        executionId: result.executionId,
        type: "JOB_QUEUED",
        metadata: { attempt: 1 },
      }),
    ]);
    expect(outboxRepository.events).toEqual([
      {
        id: expect.stringMatching(/^out_/),
        eventType: "execution.requested",
        aggregateType: "execution",
        aggregateId: result.executionId,
        projectId: job.projectId,
        payload: {
          messageId: result.executionId,
          messageType: "execution.requested",
          version: 1,
          occurredAt: expect.any(String),
          correlationId: job.id,
          payload: {
            executionId: result.executionId,
            jobId: job.id,
            jobType: "email.send",
            queue: "emails",
            attempt: 1,
            timeoutMs: 30_000,
            leaseId: expect.stringMatching(/^lease_/),
            fencingToken: 1,
            payload: { recipient: "ada@example.com" },
          },
        },
        createdAt: expect.any(String),
        publishedAt: null,
        publishAttempts: 0,
        lastError: null,
      },
    ]);
  });

  it("returns the current pending job when the locked queue is paused", async () => {
    const jobRepository = new InMemoryJobRepository();
    await jobRepository.create(job);
    const pausedQueueRepository: QueueRepository = {
      ...queueRepository,
      findByIdAndProjectId: async () => ({ ...queue, status: QueueStatus.PAUSED, enabled: false }),
    };

    await expect(dispatchJob({
      job,
      queueRepository: pausedQueueRepository,
      jobRepository,
      executionRepository: new InMemoryExecutionRepository(),
      jobEventRepository: new InMemoryJobEventRepository(),
      outboxRepository: new InMemoryOutboxRepository(),
      outboxService: new InMemoryOutboxService(),
    })).resolves.toEqual({ ok: false, error: "QUEUE_PAUSED", job });
  });

  it.each(["queued", "running", "cancelling"] as const)(
    "defers a pending job while a %s job holds the only queue slot",
    async (slotHolderStatus) => {
      const jobRepository = new InMemoryJobRepository();
      const executionRepository = new InMemoryExecutionRepository();
      const outboxRepository = new InMemoryOutboxRepository();
      await jobRepository.create({
        ...job,
        id: "job_550e8400-e29b-41d4-a716-446655440001",
        status: slotHolderStatus,
        createdAt: "2026-08-15T11:00:00.000Z",
      });
      await jobRepository.create(job);

      await expect(dispatchJob({
        job,
        queueRepository,
        jobRepository,
        executionRepository,
        jobEventRepository: new InMemoryJobEventRepository(),
        outboxRepository,
        outboxService: new InMemoryOutboxService(),
      })).resolves.toEqual({ ok: false, error: "QUEUE_AT_CAPACITY", job });
      expect(executionRepository.executions.size).toBe(0);
      expect(outboxRepository.events).toEqual([]);
    },
  );

  it.each(["retrying", "succeeded", "dead", "cancelled", "scheduled"] as const)(
    "does not count a %s job against the queue concurrency",
    async (freeStatus) => {
      const jobRepository = new InMemoryJobRepository();
      await jobRepository.create({
        ...job,
        id: "job_550e8400-e29b-41d4-a716-446655440001",
        status: freeStatus,
        createdAt: "2026-08-15T11:00:00.000Z",
      });
      await jobRepository.create(job);

      await expect(dispatchJob({
        job,
        queueRepository,
        jobRepository,
        executionRepository: new InMemoryExecutionRepository(),
        jobEventRepository: new InMemoryJobEventRepository(),
        outboxRepository: new InMemoryOutboxRepository(),
        outboxService: new InMemoryOutboxService(),
      })).resolves.toMatchObject({ ok: true, job: { status: "queued" } });
    },
  );

  it("defers a new job behind older pending jobs even when a slot is free", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    await jobRepository.create({
      ...job,
      id: "job_550e8400-e29b-41d4-a716-446655440001",
      createdAt: "2026-08-15T11:00:00.000Z",
    });
    await jobRepository.create(job);

    await expect(dispatchJob({
      job,
      queueRepository,
      jobRepository,
      executionRepository,
      jobEventRepository: new InMemoryJobEventRepository(),
      outboxRepository: new InMemoryOutboxRepository(),
      outboxService: new InMemoryOutboxService(),
    })).resolves.toEqual({ ok: false, error: "QUEUE_BACKLOGGED", job });
    expect(executionRepository.executions.size).toBe(0);
  });

  it("returns the current persisted job when another dispatcher wins the transition", async () => {
    const jobRepository = new InMemoryJobRepository();
    const queuedJob = { ...job, status: "queued" } as const;
    await jobRepository.create(queuedJob);

    await expect(dispatchJob({
      job,
      queueRepository,
      jobRepository,
      executionRepository: new InMemoryExecutionRepository(),
      jobEventRepository: new InMemoryJobEventRepository(),
      outboxRepository: new InMemoryOutboxRepository(),
      outboxService: new InMemoryOutboxService(),
    })).resolves.toEqual({ ok: false, error: "JOB_STATE_CHANGED", job: queuedJob });
  });
});
