import { describe, expect, it } from "vitest";
import type { ExecutionStarted } from "@jobs-architecture/protocol";
import { handleExecutionStarted } from "../../src/executions/application/handle-execution-started.js";
import type { ExecutionRepository } from "../../src/executions/application/execution-repository.js";
import { createExecution, type Execution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
import type { OutboxEvent } from "../../src/shared/outbox/domain/outbox-event.js";
import { InMemoryJobEventRepository } from "../support/in-memory-job-event-repository.js";

const NOW = new Date("2026-08-15T12:00:00.000Z");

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

const createStartedMessage = (executionId: string, jobId: string): ExecutionStarted => ({
  messageId: "msg_001",
  messageType: "execution.started",
  version: 1,
  occurredAt: "2026-08-15T12:00:00.000Z",
  correlationId: jobId,
  payload: {
    executionId,
    jobId,
    workerId: "wrk_001",
    startedAt: "2026-08-15T12:00:00.000Z",
  },
});

describe("handleExecutionStarted", () => {
  it("moves a dispatched execution and its queued job to running", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_001", queueId: "que_001", payload: {} }), status: JobStatus.QUEUED } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.DISPATCHED } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: createStartedMessage(execution.id, job.id),
      now: () => NOW,
    });

    expect(executionRepository.executions.get(execution.id)).toEqual({
      ...execution,
      status: ExecutionStatus.RUNNING,
      workerId: "wrk_001",
      startedAt: "2026-08-15T12:00:00.000Z",
      leaseExpiresAt: "2026-08-15T12:00:30.000Z",
    });
    expect(jobRepository.jobs.get(job.id)).toEqual({ ...job, status: JobStatus.RUNNING });
  });

  it("leaves an already started execution and job unchanged for an identical duplicate", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_001", queueId: "que_001", payload: {} }), status: JobStatus.QUEUED } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.DISPATCHED } as const;
    const message = createStartedMessage(execution.id, job.id);
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await handleExecutionStarted({ executionRepository, jobRepository, jobEventRepository, message, now: () => NOW });
    await expect(handleExecutionStarted({ executionRepository, jobRepository, jobEventRepository, message, now: () => NOW })).resolves.toBeUndefined();

    expect(executionRepository.saveCount).toBe(1);
    expect(jobRepository.saveCount).toBe(1);
    expect(jobEventRepository.events).toHaveLength(1);
    expect(executionRepository.executions.get(execution.id)).toEqual({
      ...execution,
      status: ExecutionStatus.RUNNING,
      workerId: "wrk_001",
      startedAt: "2026-08-15T12:00:00.000Z",
      leaseExpiresAt: "2026-08-15T12:00:30.000Z",
    });
    expect(jobRepository.jobs.get(job.id)).toEqual({ ...job, status: JobStatus.RUNNING });
  });

  it("asks the reporting worker to stop when the execution was cancelled before it started", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const outboxEvents: OutboxEvent[] = [];
    const job = { ...createJob({ projectId: "prj_001", queueId: "que_001", payload: {} }), status: JobStatus.CANCELLED } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.CANCELLED,
      finishedAt: "2026-08-15T11:59:00.000Z",
    } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await expect(handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      outboxRepository: { create: async (event) => { outboxEvents.push(event); } },
      message: createStartedMessage(execution.id, job.id),
      now: () => NOW,
    })).resolves.toBeUndefined();

    expect(executionRepository.executions.get(execution.id)).toEqual(execution);
    expect(jobRepository.jobs.get(job.id)).toEqual(job);
    expect(executionRepository.saveCount).toBe(0);
    expect(jobRepository.saveCount).toBe(0);
    expect(jobEventRepository.events).toEqual([]);
    expect(outboxEvents).toEqual([
      expect.objectContaining({
        eventType: "execution.cancel.requested",
        aggregateId: execution.id,
        projectId: job.projectId,
        payload: {
          messageId: `cancel:${execution.id}`,
          messageType: "execution.cancel.requested",
          version: 1,
          occurredAt: NOW.toISOString(),
          correlationId: job.id,
          payload: { executionId: execution.id, jobId: job.id, workerId: "wrk_001", reason: "user_requested" },
        },
      }),
    ]);
  });

  it("rejects a duplicate start from a different worker", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_001", queueId: "que_001", payload: {} }), status: JobStatus.RUNNING } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
      workerId: "wrk_original",
    } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await expect(handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: createStartedMessage(execution.id, job.id),
      now: () => NOW,
    })).rejects.toThrow(`Execution worker mismatch: ${execution.id}`);

    expect(executionRepository.saveCount).toBe(0);
    expect(jobRepository.saveCount).toBe(0);
    expect(jobEventRepository.events).toEqual([]);
  });
});
