import { describe, expect, it } from "vitest";
import { ExecutionStartDecision, type ExecutionStarted } from "@jobs-architecture/protocol";
import { handleExecutionStarted } from "../../src/executions/application/handle-execution-started.js";
import type { ExecutionRepository } from "../../src/executions/application/execution-repository.js";
import { createExecution, type Execution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus } from "../../src/jobs/domain/job-status.js";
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
    projectId: "prj_001",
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

    await expect(handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: createStartedMessage(execution.id, job.id),
      now: () => NOW,
    })).resolves.toBe(ExecutionStartDecision.ACCEPTED);

    expect(executionRepository.executions.get(execution.id)).toEqual({
      ...execution,
      status: ExecutionStatus.RUNNING,
      workerId: "wrk_001",
      startedAt: "2026-08-15T12:00:00.000Z",
      leaseExpiresAt: "2026-08-15T12:00:30.000Z",
    });
    expect(jobRepository.jobs.get(job.id)).toEqual({ ...job, status: JobStatus.RUNNING });
  });

  it("refuses to start dispatched work on a worker that speaks another protocol revision, and says why", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_001", queueId: "que_001", payload: {} }), status: JobStatus.QUEUED } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.DISPATCHED } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await expect(handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: createStartedMessage(execution.id, job.id),
      now: () => NOW,
      isWorkerCompatible: async () => false,
    })).resolves.toBe(ExecutionStartDecision.REJECTED);

    expect(executionRepository.executions.get(execution.id)).toEqual(execution);
    expect(jobRepository.jobs.get(job.id)).toEqual(job);
    expect(jobEventRepository.events).toEqual([expect.objectContaining({
      type: "EXECUTION_START_REJECTED",
      metadata: expect.objectContaining({ reason: "incompatible_protocol", workerId: "wrk_001" }),
    })]);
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
    await expect(handleExecutionStarted({ executionRepository, jobRepository, jobEventRepository, message, now: () => NOW })).resolves.toBe(ExecutionStartDecision.ACCEPTED);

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

  it.each([
    ExecutionStatus.CANCELLED,
    ExecutionStatus.ABANDONED,
    ExecutionStatus.SUCCEEDED,
    ExecutionStatus.FAILED,
    ExecutionStatus.TIMED_OUT,
  ] as const)("rejects a start for a %s execution without changing any state", async (status) => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_001", queueId: "que_001", payload: {} }), status: JobStatus.CANCELLED } as const;
    const execution = {
      ...createExecution({ jobId: job.id }),
      status,
      finishedAt: "2026-08-15T11:59:00.000Z",
    } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);

    await expect(handleExecutionStarted({
      executionRepository,
      jobRepository,
      jobEventRepository,
      message: createStartedMessage(execution.id, job.id),
      now: () => NOW,
    })).resolves.toBe(ExecutionStartDecision.REJECTED);

    expect(executionRepository.executions.get(execution.id)).toEqual(execution);
    expect(jobRepository.jobs.get(job.id)).toEqual(job);
    expect(executionRepository.saveCount).toBe(0);
    expect(jobRepository.saveCount).toBe(0);
    expect(jobEventRepository.events).toEqual([
      expect.objectContaining({
        projectId: job.projectId,
        jobId: job.id,
        executionId: execution.id,
        type: "EXECUTION_START_REJECTED",
        metadata: { workerId: "wrk_001", attempt: 1, executionStatus: status },
        occurredAt: NOW.toISOString(),
      }),
    ]);
  });

  it("rejects a start for an unknown execution, another job or another project", async () => {
    const executionRepository = new InMemoryExecutionRepository();
    const jobRepository = new InMemoryJobRepository();
    const jobEventRepository = new InMemoryJobEventRepository();
    const job = { ...createJob({ projectId: "prj_001", queueId: "que_001", payload: {} }), status: JobStatus.QUEUED } as const;
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.DISPATCHED } as const;
    executionRepository.executions.set(execution.id, execution);
    jobRepository.jobs.set(job.id, job);
    const valid = createStartedMessage(execution.id, job.id);
    const claims: readonly ExecutionStarted[] = [
      createStartedMessage("exe_missing", job.id),
      createStartedMessage(execution.id, "job_other"),
      { ...valid, payload: { ...valid.payload, projectId: "prj_other" } },
    ];

    for (const message of claims) {
      await expect(handleExecutionStarted({
        executionRepository,
        jobRepository,
        jobEventRepository,
        message,
        now: () => NOW,
      })).resolves.toBe(ExecutionStartDecision.REJECTED);
    }

    expect(executionRepository.executions.get(execution.id)).toEqual(execution);
    expect(jobRepository.jobs.get(job.id)).toEqual(job);
    expect(jobEventRepository.events).toEqual([]);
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
    })).resolves.toBe(ExecutionStartDecision.REJECTED);

    expect(executionRepository.saveCount).toBe(0);
    expect(jobRepository.saveCount).toBe(0);
    expect(jobEventRepository.events).toEqual([
      expect.objectContaining({
        type: "EXECUTION_START_REJECTED",
        metadata: { workerId: "wrk_001", attempt: 1, executionStatus: ExecutionStatus.RUNNING },
      }),
    ]);
  });
});
