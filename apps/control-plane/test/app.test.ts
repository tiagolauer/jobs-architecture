import { afterEach, describe, expect, it } from "vitest";
import { buildApp } from "../src/app.js";
import type { JobRepository } from "../src/jobs/application/job-repository.js";
import type { Job } from "../src/jobs/domain/job.js";
import type {
  CreateProjectRepositoryResult,
  ProjectRepository,
} from "../src/projects/application/project-repository.js";
import type { Project } from "../src/projects/domain/project.js";
import type { CreateQueueRepositoryResult, QueueRepository } from "../src/queues/application/queue-repository.js";
import type { Queue } from "../src/queues/domain/queue.js";

const projectRepository: ProjectRepository = {
  create: async (): Promise<CreateProjectRepositoryResult> => ({ ok: true }),
  findById: async (): Promise<Project | undefined> => undefined,
};

const queueRepository: QueueRepository = {
  create: async (): Promise<CreateQueueRepositoryResult> => ({ ok: true }),
  findByIdAndProjectId: async (): Promise<Queue | undefined> => undefined,
  findByNameAndProjectId: async (): Promise<Queue | undefined> => undefined,
};

const jobRepository: JobRepository = {
  create: async (): Promise<void> => undefined,
  save: async (): Promise<void> => undefined,
  transitionStatus: async (): Promise<Job | undefined> => undefined,
  createIdempotently: async (job) => ({ ok: true, job, created: true }),
  findById: async (): Promise<Job | undefined> => undefined,
  findByJobId: async (): Promise<Job | undefined> => undefined,
  findPendingCandidateForActiveQueue: async (): Promise<Job | undefined> => undefined,
  claimPendingForActiveQueue: async (): Promise<Job | undefined> => undefined,
};

describe("GET /health/live", () => {
  const app = buildApp({ projectRepository, queueRepository, jobRepository });

  afterEach(async () => {
    await app.close();
  });

  it("returns the live health status", async () => {
    const response = await app.inject({ method: "GET", url: "/health/live" });

    expect(response.statusCode).toBe(200);
    expect(response.json()).toEqual({ status: "ok" });
  });
});
