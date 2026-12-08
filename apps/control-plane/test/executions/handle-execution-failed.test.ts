import { describe, expect, it } from "vitest";
import type { ExecutionFailed } from "@jobs-architecture/protocol";
import { handleExecutionFailed } from "../../src/executions/application/handle-execution-failed.js";
import type { ExecutionRepository } from "../../src/executions/application/execution-repository.js";
import { createExecution, type Execution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import type { QueueLookup } from "../../src/queues/application/queue-lookup.js";
import { createQueue } from "../../src/queues/domain/queue.js";
import { InMemoryJobEventRepository } from "../support/in-memory-job-event-repository.js";

class InMemoryExecutionRepository implements ExecutionRepository {
  readonly executions = new Map<string, Execution>();
  saveCount = 0;

  async create(execution: Execution): Promise<void> {
    this.executions.set(execution.id, execution);
  }

  async findById(executionId: string): Promise<Execution | undefined> {
    return this.executions.get(executionId);
  }

  async save(execution: Execution): Promise<void> {
    this.saveCount += 1;
    this.executions.set(execution.id, execution);
  }

  async listByJob(jobId: string): Promise<readonly Execution[]> {
    return [...this.executions.values()].filter((execution) => execution.jobId === jobId);
  }
}

class InMemoryJobRepository implements JobRepository {
  readonly jobs = new Map<string, Job>();
  saveCount = 0;

  async create(job: Job): Promise<void> {
    this.jobs.set(job.id, job);
  }

  async save(job: Job): Promise<void> {
    this.saveCount += 1;
    this.jobs.set(job.id, job);
  }

  async transitionStatus(): Promise<Job | undefined> {
    return undefined;
  }

  async createIdempotently(job: Job): Promise<Readonly<{ ok: true; job: Job; created: boolean }>> {
    this.jobs.set(job.id, job);

    return { ok: true, job, created: true };
  }

  async findById(projectId: string, jobId: string): Promise<Job | undefined> {
    const job = this.jobs.get(jobId);

    return job?.projectId === projectId ? job : undefined;
  }

  async findByJobId(jobId: string): Promise<Job | undefined> {
    return this.jobs.get(jobId);
  }
}

const completedAt = "2026-08-15T12:00:01.000Z";

const createFailedMessage = (
  executionId: string,
  jobId: string,
  retryable = true,
  type = "Error",
): ExecutionFailed => ({
  messageId: "msg_001",
  messageType: "execution.failed",
  version: 1,
  occurredAt: completedAt,
  correlationId: jobId,
  payload: {
    executionId,
    completedAt,
    error: {
      type,
      message: "Delivery failed",
      retryable,
    },
  },
});

const queue = createQueue({
  projectId: "prj_001",
  name: "emails",
  concurrency: 1,
  maxAttempts: 3,
  timeoutMs: 1_000,
  retryPolicy: { strategy: "fixed", baseDelayMs: 5_000 },
  enabled: true,
});

const queueLookup: QueueLookup = {
  getById: async () => queue,
  getByName: async () => queue,
};

const fixedNow = (): Date => new Date("2026-08-15T12:00:00.000Z");
const noJitter = (): number => 0;

describe("handleExecutionFailed", () => {
  it("schedules the retry earlier by at most the jitter ratio", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const job = {
      ...createJob({ projectId: queue.projectId, queueId: queue.id, payload: {} }),
      status: JobStatus.RUNNING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository: new InMemoryJobEventRepository(),
      queueLookup,
      message: createFailedMessage(execution.id, job.id),
      now: fixedNow,
      random: () => 1,
    });

    expect(jobRepository.jobs.get(job.id)).toMatchObject({
      status: JobStatus.RETRYING,
      nextAttemptAt: "2026-08-15T12:00:04.000Z",
    });
  });

  it.each([
    { retryable: true, status: JobStatus.RETRYING, nextAttemptAt: "2026-08-15T12:00:05.000Z" },
    { retryable: false, status: JobStatus.DEAD, nextAttemptAt: null },
  ])("applies the existing failure decision after cancellation was requested", async ({ retryable, status, nextAttemptAt }) => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = {
      ...createJob({ projectId: queue.projectId, queueId: queue.id, payload: {} }),
      status: JobStatus.CANCELLING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: createFailedMessage(execution.id, job.id, retryable),
      now: fixedNow,
      random: noJitter,
    });

    expect(executionRepository.executions.get(execution.id)).toMatchObject({ status: ExecutionStatus.FAILED });
    expect(jobRepository.jobs.get(job.id)).toEqual({ ...job, status, nextAttemptAt });
  });

  it("schedules a retry using the queue policy", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = {
      ...createJob({ projectId: queue.projectId, queueId: queue.id, payload: {} }),
      status: JobStatus.RUNNING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: createFailedMessage(execution.id, job.id),
      now: fixedNow,
      random: noJitter,
    });

    expect(executionRepository.executions.get(execution.id)).toMatchObject({ status: ExecutionStatus.FAILED });
    expect(jobRepository.jobs.get(job.id)).toEqual({
      ...job,
      status: JobStatus.RETRYING,
      nextAttemptAt: "2026-08-15T12:00:05.000Z",
    });
  });

  it("marks a timed out execution and schedules the existing retry lifecycle", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = {
      ...createJob({ projectId: queue.projectId, queueId: queue.id, payload: {} }),
      status: JobStatus.RUNNING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: createFailedMessage(execution.id, job.id, true, "ExecutionTimeoutError"),
      now: fixedNow,
      random: noJitter,
    });

    expect(executionRepository.executions.get(execution.id)).toMatchObject({ status: ExecutionStatus.TIMED_OUT });
    expect(jobRepository.jobs.get(job.id)).toEqual({
      ...job,
      status: JobStatus.RETRYING,
      nextAttemptAt: "2026-08-15T12:00:05.000Z",
    });
  });

  it("keeps a non-retryable failure before timeout failed and dead", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = {
      ...createJob({ projectId: queue.projectId, queueId: queue.id, payload: {} }),
      status: JobStatus.RUNNING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: createFailedMessage(execution.id, job.id, false, "NonRetryableError"),
    });

    expect(executionRepository.executions.get(execution.id)).toMatchObject({ status: ExecutionStatus.FAILED });
    expect(jobRepository.jobs.get(job.id)).toMatchObject({ status: JobStatus.DEAD, nextAttemptAt: null });
  });

  it("marks a non-retryable failure as dead", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = {
      ...createJob({ projectId: queue.projectId, queueId: queue.id, payload: {} }),
      status: JobStatus.RUNNING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: createFailedMessage(execution.id, job.id, false),
    });

    expect(jobRepository.jobs.get(job.id)).toEqual({
      ...job,
      status: JobStatus.DEAD,
      nextAttemptAt: null,
    });
  });

  it("marks an exhausted job override as dead", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = {
      ...createJob({
        projectId: queue.projectId,
        queueId: queue.id,
        payload: {},
        options: { maxAttempts: 1 },
      }),
      status: JobStatus.RUNNING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: createFailedMessage(execution.id, job.id),
    });

    expect(jobRepository.jobs.get(job.id)).toEqual({
      ...job,
      status: JobStatus.DEAD,
      nextAttemptAt: null,
    });
  });

  it.each([
    { type: "Error", status: ExecutionStatus.FAILED },
    { type: "ExecutionTimeoutError", status: ExecutionStatus.TIMED_OUT },
  ])("ignores a semantically equal $type with a different messageId", async ({ type, status }) => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_001", queueId: "que_001", payload: {} }), status: JobStatus.RUNNING } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
      workerId: "wrk_001",
      startedAt: "2026-08-15T12:00:00.000Z",
    } as const;
    const message = createFailedMessage(execution.id, job.id, true, type);
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionFailed({ executionRepository, jobRepository, jobEventRepository, queueLookup, message, now: fixedNow, random: noJitter });
    await handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: { ...message, messageId: "msg_002" },
    });

    expect(executionRepository.executions.get(execution.id)).toEqual({
      ...execution,
      status,
      finishedAt: completedAt,
      error: {
        type,
        message: "Delivery failed",
        retryable: true,
      },
    });
    expect(jobRepository.jobs.get(job.id)).toEqual({
      ...job,
      status: JobStatus.RETRYING,
      nextAttemptAt: "2026-08-15T12:00:05.000Z",
    });
    expect(executionRepository.saveCount).toBe(1);
    expect(jobRepository.saveCount).toBe(1);
    expect(jobEventRepository.events).toHaveLength(2);
  });
});
