import { describe, expect, it } from "vitest";
import type { ExecutionRepository } from "../../src/executions/application/execution-repository.js";
import { createExecution, type Execution } from "../../src/executions/domain/execution.js";
import { ExecutionStatus } from "../../src/executions/domain/execution-status.js";
import { cancelJob } from "../../src/jobs/application/cancel-job.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus, type JobStatus as JobStatusValue } from "../../src/jobs/domain/job-status.js";
import type { ProjectLookup } from "../../src/projects/application/project-lookup.js";
import type { DatabaseSession } from "../../src/shared/database/types.js";
import type { OutboxRepository } from "../../src/shared/outbox/application/outbox-repository.js";
import type { OutboxService } from "../../src/shared/outbox/application/outbox-service.js";
import type { OutboxEvent } from "../../src/shared/outbox/domain/outbox-event.js";

const project = { id: "prj_550e8400-e29b-41d4-a716-446655440000", slug: "control-plane" };
const otherProject = { id: "prj_660e8400-e29b-41d4-a716-446655440000", slug: "other" };

const projectLookup: ProjectLookup = {
  getById: async (projectId) => {
    if (projectId === project.id) {
      return project;
    }

    return projectId === otherProject.id ? otherProject : undefined;
  },
};

class InMemoryJobRepository implements Pick<JobRepository, "findById" | "transitionStatus"> {
  readonly jobs = new Map<string, Job>();
  cancellations = 0;

  async findById(projectId: string, jobId: string): Promise<Job | undefined> {
    const job = this.jobs.get(jobId);

    return job?.projectId === projectId ? job : undefined;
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
    this.cancellations += 1;
    this.jobs.set(job.id, transitionedJob);

    return transitionedJob;
  }
}

class InMemoryExecutionRepository implements Pick<ExecutionRepository, "findLatestByJobId" | "save"> {
  execution: Execution | undefined;

  async findLatestByJobId(jobId: string): Promise<Execution | undefined> {
    return this.execution?.jobId === jobId ? this.execution : undefined;
  }

  async save(execution: Execution): Promise<void> {
    this.execution = execution;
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

const createJobWithStatus = (status: JobStatusValue): Job => ({
  ...createJob({ projectId: project.id, queueId: "que_550e8400-e29b-41d4-a716-446655440000", payload: {} }),
  status,
});

describe("cancelJob", () => {
  it.each([JobStatus.PENDING, JobStatus.SCHEDULED] as const)("persists %s jobs as cancelled", async (status) => {
    const jobRepository = new InMemoryJobRepository();
    const job = createJobWithStatus(status);
    jobRepository.jobs.set(job.id, job);

    const result = await cancelJob({ projectLookup, jobRepository, projectId: project.id, jobId: job.id });

    expect(result).toEqual({ ok: true, job: { ...job, status: JobStatus.CANCELLED } });
    expect(jobRepository.jobs.get(job.id)?.status).toBe(JobStatus.CANCELLED);
  });

  it("returns an already-cancelled job without saving again", async () => {
    const jobRepository = new InMemoryJobRepository();
    const job = createJobWithStatus(JobStatus.PENDING);
    jobRepository.jobs.set(job.id, job);

    const first = await cancelJob({ projectLookup, jobRepository, projectId: project.id, jobId: job.id });
    const second = await cancelJob({ projectLookup, jobRepository, projectId: project.id, jobId: job.id });

    expect(second).toEqual(first);
    expect(jobRepository.cancellations).toBe(1);
  });

  it("returns not found for missing projects and jobs outside the project", async () => {
    const jobRepository = new InMemoryJobRepository();
    const job = createJobWithStatus(JobStatus.PENDING);
    jobRepository.jobs.set(job.id, job);

    await expect(cancelJob({ projectLookup, jobRepository, projectId: "prj_770e8400-e29b-41d4-a716-446655440000", jobId: job.id }))
      .resolves.toEqual({ ok: false, error: "PROJECT_NOT_FOUND" });
    await expect(cancelJob({ projectLookup, jobRepository, projectId: otherProject.id, jobId: job.id }))
      .resolves.toEqual({ ok: false, error: "JOB_NOT_FOUND" });
  });

  it("cancels a queued job and its dispatched execution without contacting any worker", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    const outboxRepository = new InMemoryOutboxRepository();
    const job = createJobWithStatus(JobStatus.QUEUED);
    const execution = { ...createExecution({ jobId: job.id }), status: ExecutionStatus.DISPATCHED } as const;
    jobRepository.jobs.set(job.id, job);
    executionRepository.execution = execution;
    const input = {
      projectLookup,
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService: new InMemoryOutboxService(),
      projectId: project.id,
      jobId: job.id,
      now: () => new Date("2026-12-08T12:00:00.000Z"),
    };

    const first = await cancelJob(input);
    const second = await cancelJob(input);

    expect(first).toEqual({ ok: true, job: { ...job, status: JobStatus.CANCELLED } });
    expect(second).toEqual(first);
    expect(jobRepository.cancellations).toBe(1);
    expect(executionRepository.execution).toEqual({
      ...execution,
      status: ExecutionStatus.CANCELLED,
      finishedAt: "2026-12-08T12:00:00.000Z",
    });
    expect(outboxRepository.events).toEqual([]);
  });

  it("requests a running cancellation when the execution starts before the queued job is cancelled", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    const outboxRepository = new InMemoryOutboxRepository();
    const queuedSnapshot = createJobWithStatus(JobStatus.QUEUED);
    const execution = {
      ...createExecution({ jobId: queuedSnapshot.id }),
      status: ExecutionStatus.RUNNING,
      workerId: "wrk_550e8400-e29b-41d4-a716-446655440000",
    } as const;
    jobRepository.jobs.set(queuedSnapshot.id, queuedSnapshot);
    executionRepository.execution = execution;
    const racingJobRepository = {
      findById: async (projectId: string, jobId: string) => {
        const job = await jobRepository.findById(projectId, jobId);
        jobRepository.jobs.set(queuedSnapshot.id, { ...queuedSnapshot, status: JobStatus.RUNNING });

        return job;
      },
      transitionStatus: jobRepository.transitionStatus.bind(jobRepository),
    };

    await expect(cancelJob({
      projectLookup,
      jobRepository: racingJobRepository,
      executionRepository,
      outboxRepository,
      outboxService: new InMemoryOutboxService(),
      projectId: project.id,
      jobId: queuedSnapshot.id,
    })).resolves.toMatchObject({ ok: true, job: { status: JobStatus.CANCELLING } });
    expect(executionRepository.execution).toEqual(execution);
    expect(outboxRepository.events).toHaveLength(1);
  });

  it("cancels a job that is waiting for its next attempt", async () => {
    const jobRepository = new InMemoryJobRepository();
    const job = {
      ...createJobWithStatus(JobStatus.RETRYING),
      nextAttemptAt: "2026-12-08T12:05:00.000Z",
    } as const;
    jobRepository.jobs.set(job.id, job);

    await expect(cancelJob({ projectLookup, jobRepository, projectId: project.id, jobId: job.id }))
      .resolves.toMatchObject({ ok: true, job: { id: job.id, status: JobStatus.CANCELLED } });
    expect(jobRepository.cancellations).toBe(1);
  });

  it.each([JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.DEAD] as const)(
    "rejects cancellation of a %s job",
    async (status) => {
      const jobRepository = new InMemoryJobRepository();
      const executionRepository = new InMemoryExecutionRepository();
      const job = createJobWithStatus(status);
      jobRepository.jobs.set(job.id, job);

      await expect(cancelJob({
        projectLookup,
        jobRepository,
        executionRepository,
        outboxRepository: new InMemoryOutboxRepository(),
        outboxService: new InMemoryOutboxService(),
        projectId: project.id,
        jobId: job.id,
      })).resolves.toEqual({ ok: false, error: "JOB_NOT_CANCELLABLE" });
      expect(jobRepository.cancellations).toBe(0);
    },
  );

  it("rejects a queued cancellation when the execution store is unavailable", async () => {
    const jobRepository = new InMemoryJobRepository();
    const job = createJobWithStatus(JobStatus.QUEUED);
    jobRepository.jobs.set(job.id, job);

    await expect(cancelJob({ projectLookup, jobRepository, projectId: project.id, jobId: job.id }))
      .resolves.toEqual({ ok: false, error: "JOB_NOT_CANCELLABLE" });
    expect(jobRepository.cancellations).toBe(0);
  });

  it("persists a running cancellation request once", async () => {
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    const outboxRepository = new InMemoryOutboxRepository();
    const outboxService = new InMemoryOutboxService();
    const job = createJobWithStatus(JobStatus.RUNNING);
    const execution = {
      ...createExecution({ jobId: job.id }),
      status: ExecutionStatus.RUNNING,
      workerId: "wrk_550e8400-e29b-41d4-a716-446655440000",
    } as const;
    jobRepository.jobs.set(job.id, job);
    executionRepository.execution = execution;

    const input = {
      projectLookup,
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService,
      projectId: project.id,
      jobId: job.id,
    };
    const first = await cancelJob(input);
    const second = await cancelJob(input);

    expect(first).toEqual({ ok: true, job: { ...job, status: JobStatus.CANCELLING } });
    expect(second).toEqual(first);
    expect(outboxRepository.events).toHaveLength(1);
    expect(outboxRepository.events[0]).toMatchObject({
      eventType: "execution.cancel.requested",
      aggregateType: "execution",
      aggregateId: execution.id,
      projectId: project.id,
      payload: {
        messageType: "execution.cancel.requested",
        version: 1,
        correlationId: job.id,
        payload: {
          executionId: execution.id,
          jobId: job.id,
          workerId: execution.workerId,
          reason: "user_requested",
        },
      },
    });
  });

  it.each([
    undefined,
    { ...createExecution({ jobId: "job_missing_worker" }), status: ExecutionStatus.RUNNING },
  ])("rejects a running cancellation when execution context is unavailable", async (execution) => {
    const jobRepository = new InMemoryJobRepository();
    const executionRepository = new InMemoryExecutionRepository();
    const outboxRepository = new InMemoryOutboxRepository();
    const job = createJobWithStatus(JobStatus.RUNNING);
    jobRepository.jobs.set(job.id, job);
    executionRepository.execution = execution && { ...execution, jobId: job.id };

    await expect(cancelJob({
      projectLookup,
      jobRepository,
      executionRepository,
      outboxRepository,
      outboxService: new InMemoryOutboxService(),
      projectId: project.id,
      jobId: job.id,
    })).resolves.toEqual({ ok: false, error: "JOB_NOT_CANCELLABLE" });
    expect(jobRepository.jobs.get(job.id)).toEqual(job);
    expect(outboxRepository.events).toEqual([]);
  });
});
