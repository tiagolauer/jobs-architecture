import { describe, expect, it } from "vitest";
import type { ExecutionFailed, ExecutionSucceeded } from "@jobs-architecture/protocol";
import { handleExecutionFailed } from "../../src/executions/application/handle-execution-failed.js";
import { handleExecutionSucceeded } from "../../src/executions/application/handle-execution-succeeded.js";
import type { ExecutionRepository } from "../../src/executions/application/execution-repository.js";
import type { Execution } from "../../src/executions/domain/execution.js";
import { createExecution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import type { Job } from "../../src/jobs/domain/job.js";
import { createJob } from "../../src/jobs/domain/job.js";
import { JobEventType } from "../../src/jobs/domain/job-event.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import type { QueueLookup } from "../../src/queues/application/queue-lookup.js";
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
const conflictProcessedAt = "2026-08-24T12:00:00.000Z";
const queueLookup: QueueLookup = {
  getById: async () => undefined,
  getByName: async () => undefined,
};
const createSucceededMessage = (executionId: string, jobId: string): ExecutionSucceeded => ({
  messageId: "msg_001",
  messageType: "execution.succeeded",
  version: 1,
  occurredAt: completedAt,
  correlationId: jobId,
  payload: {
    executionId,
    completedAt,
    result: { delivered: true, recipients: ["ada@example.com"], metadata: null },
  },
});

describe("handleExecutionSucceeded", () => {
  it("accepts the first success after cancellation was requested", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = {
      ...createJob({ projectId: "prj_cancelling_success", queueId: "que_001", payload: {} }),
      status: JobStatus.CANCELLING,
    } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: createSucceededMessage(execution.id, job.id),
    });

    expect(executionRepository.executions.get(execution.id)).toMatchObject({ status: ExecutionStatus.SUCCEEDED });
    expect(jobRepository.jobs.get(job.id)).toEqual({ ...job, status: JobStatus.SUCCEEDED });
  });

  it("ignores a semantically equal success with a different messageId and key order", async () => {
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
    const message = createSucceededMessage(execution.id, job.id);
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionSucceeded({ executionRepository, jobRepository, jobEventRepository, message });
    await handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: {
        ...message,
        messageId: "msg_002",
        payload: {
          ...message.payload,
          result: { metadata: null, recipients: ["ada@example.com"], delivered: true },
        },
      },
    });

    expect(executionRepository.executions.get(execution.id)).toEqual({
      ...execution,
      status: ExecutionStatus.SUCCEEDED,
      finishedAt: completedAt,
      result: { delivered: true, recipients: ["ada@example.com"], metadata: null },
    });
    expect(jobRepository.jobs.get(job.id)).toEqual({ ...job, status: JobStatus.SUCCEEDED });
    expect(executionRepository.saveCount).toBe(1);
    expect(jobRepository.saveCount).toBe(1);
    expect(jobEventRepository.events).toHaveLength(1);
  });

  it("records a different result after success as a terminal conflict", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_002", queueId: "que_002", payload: {} }), status: JobStatus.RUNNING } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    const message = createSucceededMessage(execution.id, job.id);
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionSucceeded({ executionRepository, jobRepository, jobEventRepository, message });
    const persistedExecution = executionRepository.executions.get(execution.id);
    const persistedJob = jobRepository.jobs.get(job.id);

    const conflict = {
      ...message,
      messageId: "msg_003",
      payload: { ...message.payload, result: { delivered: false } },
    };
    await expect(handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: conflict,
      now: () => new Date(conflictProcessedAt),
    })).resolves.toBeUndefined();

    expect(executionRepository.executions.get(execution.id)).toEqual(persistedExecution);
    expect(jobRepository.jobs.get(job.id)).toEqual(persistedJob);
    expect(executionRepository.saveCount).toBe(1);
    expect(jobRepository.saveCount).toBe(1);
    expect(jobEventRepository.events).toContainEqual(expect.objectContaining({
      type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
      occurredAt: conflictProcessedAt,
      metadata: {
        currentStatus: ExecutionStatus.SUCCEEDED,
        requestedStatus: ExecutionStatus.SUCCEEDED,
        messageId: conflict.messageId,
        originalOccurredAt: conflict.occurredAt,
      },
    }));
  });

  it("records failure after success as a terminal conflict", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_003", queueId: "que_003", payload: {} }), status: JobStatus.RUNNING } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.RUNNING } as const;
    const success = createSucceededMessage(execution.id, job.id);
    const failure: ExecutionFailed = {
      messageId: "msg_004",
      messageType: "execution.failed",
      version: 1,
      occurredAt: completedAt,
      correlationId: job.id,
      payload: {
        executionId: execution.id,
        completedAt,
        error: { type: "Error", message: "Late failure", retryable: true },
      },
    };
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionSucceeded({ executionRepository, jobRepository, jobEventRepository, message: success });
    const persistedExecution = executionRepository.executions.get(execution.id);
    const persistedJob = jobRepository.jobs.get(job.id);

    await expect(handleExecutionFailed({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      message: failure,
      now: () => new Date(conflictProcessedAt),
    })).resolves.toBeUndefined();

    expect(executionRepository.executions.get(execution.id)).toEqual(persistedExecution);
    expect(jobRepository.jobs.get(job.id)).toEqual(persistedJob);
    expect(executionRepository.saveCount).toBe(1);
    expect(jobRepository.saveCount).toBe(1);
    expect(jobEventRepository.events).toContainEqual(expect.objectContaining({
      type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
      occurredAt: conflictProcessedAt,
      metadata: {
        currentStatus: ExecutionStatus.SUCCEEDED,
        requestedStatus: ExecutionStatus.FAILED,
        messageId: failure.messageId,
        originalOccurredAt: failure.occurredAt,
      },
    }));
  });

  it("treats an abandoned execution as terminal", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_004", queueId: "que_004", payload: {} }), status: JobStatus.RUNNING } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.ABANDONED } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    const message = createSucceededMessage(execution.id, job.id);
    await expect(handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message,
      now: () => new Date(conflictProcessedAt),
    })).resolves.toBeUndefined();

    expect(executionRepository.executions.get(execution.id)).toEqual(execution);
    expect(jobRepository.jobs.get(job.id)).toEqual(job);
    expect(executionRepository.saveCount).toBe(0);
    expect(jobRepository.saveCount).toBe(0);
    expect(jobEventRepository.events).toContainEqual(expect.objectContaining({
      type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
      occurredAt: conflictProcessedAt,
      metadata: {
        currentStatus: ExecutionStatus.ABANDONED,
        requestedStatus: ExecutionStatus.SUCCEEDED,
        messageId: message.messageId,
        originalOccurredAt: message.occurredAt,
      },
    }));
  });
});
