import { describe, expect, it } from "vitest";
import type { ExecutionCancelled, ExecutionSucceeded } from "@jobs-architecture/protocol";
import { handleExecutionCancelled } from "../../src/executions/application/handle-execution-cancelled.js";
import { handleExecutionSucceeded } from "../../src/executions/application/handle-execution-succeeded.js";
import type { ExecutionRepository } from "../../src/executions/application/execution-repository.js";
import { createExecution, type Execution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobEventType } from "../../src/jobs/domain/job-event.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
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

const completedAt = "2026-08-20T12:00:02.000Z";
const processedAt = "2026-08-24T12:00:00.000Z";

const createCancelledMessage = (executionId: string, jobId: string): ExecutionCancelled => ({
  messageId: "msg_cancelled_001",
  messageType: "execution.cancelled",
  version: 1,
  occurredAt: completedAt,
  correlationId: jobId,
  payload: { executionId, completedAt },
});

const setup = () => {
  const executionRepository = new InMemoryExecutionRepository();
  const jobRepository = new InMemoryJobRepository();
  const jobEventRepository = new InMemoryJobEventRepository();
  const job = {
    ...createJob({ projectId: "prj_cancelled", queueId: "que_cancelled", payload: {} }),
    status: JobStatus.CANCELLING,
  } as const;
  const execution = {
    ...createExecution({ jobId: job.id }),
    status: ExecutionStatus.RUNNING,
    workerId: "wrk_cancelled",
  } as const;
  executionRepository.executions.set(execution.id, execution);
  jobRepository.jobs.set(job.id, job);
  return { executionRepository, jobRepository, jobEventRepository, job, execution };
};

describe("handleExecutionCancelled", () => {
  it("persists the cancelled execution and job", async () => {
    const { executionRepository, jobRepository, jobEventRepository, job, execution } = setup();

    await handleExecutionCancelled({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: createCancelledMessage(execution.id, job.id),
    });

    expect(executionRepository.executions.get(execution.id)).toEqual({
      ...execution,
      status: ExecutionStatus.CANCELLED,
      finishedAt: completedAt,
    });
    expect(jobRepository.jobs.get(job.id)).toEqual({ ...job, status: JobStatus.CANCELLED });
  });

  it("ignores a semantically duplicate cancellation", async () => {
    const { executionRepository, jobRepository, jobEventRepository, job, execution } = setup();
    const message = createCancelledMessage(execution.id, job.id);

    await handleExecutionCancelled({ executionRepository, jobRepository, jobEventRepository, message });
    await handleExecutionCancelled({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: { ...message, messageId: "msg_cancelled_002" },
    });

    expect(executionRepository.saveCount).toBe(1);
    expect(jobRepository.saveCount).toBe(1);
    expect(jobEventRepository.events).toHaveLength(0);
  });

  it("keeps cancellation when success arrives later and records the conflict", async () => {
    const { executionRepository, jobRepository, jobEventRepository, job, execution } = setup();
    await handleExecutionCancelled({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: createCancelledMessage(execution.id, job.id),
    });
    const persistedExecution = executionRepository.executions.get(execution.id);
    const persistedJob = jobRepository.jobs.get(job.id);
    const success: ExecutionSucceeded = {
      messageId: "msg_late_success",
      messageType: "execution.succeeded",
      version: 1,
      occurredAt: completedAt,
      correlationId: job.id,
      payload: { executionId: execution.id, completedAt, result: { delivered: true } },
    };

    await expect(handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: success,
      now: () => new Date(processedAt),
    })).resolves.toBeUndefined();

    expect(executionRepository.executions.get(execution.id)).toEqual(persistedExecution);
    expect(jobRepository.jobs.get(job.id)).toEqual(persistedJob);
    expect(jobEventRepository.events).toEqual([expect.objectContaining({
      type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
      occurredAt: processedAt,
      metadata: {
        currentStatus: ExecutionStatus.CANCELLED,
        requestedStatus: ExecutionStatus.SUCCEEDED,
        messageId: success.messageId,
        originalOccurredAt: success.occurredAt,
      },
    })]);
  });

  it("keeps success when cancellation arrives later and records the conflict", async () => {
    const { executionRepository, jobRepository, jobEventRepository, job, execution } = setup();
    const success: ExecutionSucceeded = {
      messageId: "msg_first_success",
      messageType: "execution.succeeded",
      version: 1,
      occurredAt: completedAt,
      correlationId: job.id,
      payload: { executionId: execution.id, completedAt, result: { delivered: true } },
    };
    await handleExecutionSucceeded({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: success,
    });
    const persistedExecution = executionRepository.executions.get(execution.id);
    const persistedJob = jobRepository.jobs.get(job.id);
    const cancellation = createCancelledMessage(execution.id, job.id);

    await expect(handleExecutionCancelled({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: cancellation,
      now: () => new Date(processedAt),
    })).resolves.toBeUndefined();

    expect(executionRepository.executions.get(execution.id)).toEqual(persistedExecution);
    expect(jobRepository.jobs.get(job.id)).toEqual(persistedJob);
    expect(jobEventRepository.events).toHaveLength(2);
    expect(jobEventRepository.events.filter(({ type }) => type === JobEventType.EXECUTION_TERMINAL_CONFLICT)).toEqual([
      expect.objectContaining({
        type: JobEventType.EXECUTION_TERMINAL_CONFLICT,
        occurredAt: processedAt,
        metadata: {
          currentStatus: ExecutionStatus.SUCCEEDED,
          requestedStatus: ExecutionStatus.CANCELLED,
          messageId: cancellation.messageId,
          originalOccurredAt: cancellation.occurredAt,
        },
      }),
    ]);
  });
});
