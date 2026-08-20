import { describe, expect, it } from "vitest";
import { cancelJob } from "../../src/jobs/application/cancel-job.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import { createJob, type Job } from "../../src/jobs/domain/job.js";
import { JobStatus, type JobStatus as JobStatusValue } from "../../src/jobs/domain/job-status.js";
import type { ProjectLookup } from "../../src/projects/application/project-lookup.js";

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

class InMemoryJobRepository implements Pick<JobRepository, "cancelNotStarted" | "findById"> {
  readonly jobs = new Map<string, Job>();
  cancellations = 0;

  async findById(projectId: string, jobId: string): Promise<Job | undefined> {
    const job = this.jobs.get(jobId);

    return job?.projectId === projectId ? job : undefined;
  }

  async cancelNotStarted(projectId: string, jobId: string): Promise<Job | undefined> {
    const job = await this.findById(projectId, jobId);

    if (!job || (job.status !== JobStatus.PENDING && job.status !== JobStatus.SCHEDULED)) {
      return undefined;
    }

    const cancelledJob = { ...job, status: JobStatus.CANCELLED };
    this.cancellations += 1;
    this.jobs.set(job.id, cancelledJob);

    return cancelledJob;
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

  it("rejects cancellation after a job has started dispatching", async () => {
    const jobRepository = new InMemoryJobRepository();
    const job = createJobWithStatus(JobStatus.QUEUED);
    jobRepository.jobs.set(job.id, job);

    await expect(cancelJob({ projectLookup, jobRepository, projectId: project.id, jobId: job.id }))
      .resolves.toEqual({ ok: false, error: "JOB_NOT_CANCELLABLE" });
    expect(jobRepository.cancellations).toBe(0);
  });
});
