import { afterEach, describe, expect, it } from "vitest";
import type { MessageBus, MessageEnvelope, Subscription } from "@jobs-architecture/protocol";
import { buildApp } from "../../src/app.js";
import type { JobRepository } from "../../src/jobs/application/job-repository.js";
import type { Job } from "../../src/jobs/domain/job.js";
import type {
  CreateProjectRepositoryResult,
  ProjectRepository,
} from "../../src/projects/application/project-repository.js";
import { createProject, type Project } from "../../src/projects/domain/project.js";
import type { CreateQueueRepositoryResult, QueueRepository } from "../../src/queues/application/queue-repository.js";
import type { Queue } from "../../src/queues/domain/queue.js";
import type { WorkerRepository } from "../../src/workers/application/worker-repository.js";
import { createWorker, type Worker } from "../../src/workers/domain/worker.js";

class InMemoryProjectRepository implements ProjectRepository {
  private readonly projects = new Map<string, Project>();

  async create(project: Project): Promise<CreateProjectRepositoryResult> {
    this.projects.set(project.id, project);
    return { ok: true };
  }

  async findById(id: string): Promise<Project | undefined> {
    return this.projects.get(id);
  }
}

class InMemoryWorkerRepository implements WorkerRepository {
  private readonly workers = new Map<string, Worker>();

  async create(worker: Worker): Promise<void> {
    this.workers.set(worker.id, worker);
  }

  async findById(projectId: string, workerId: string): Promise<Worker | undefined> {
    const worker = this.workers.get(workerId);
    return worker?.projectId === projectId ? worker : undefined;
  }

  async saveLastHeartbeat(): Promise<void> {}
}

class InMemoryMessageBus implements MessageBus {
  readonly published: Array<Readonly<{ routingKey: string; message: MessageEnvelope<unknown, string> }>> = [];

  async publish<TPayload>(routingKey: string, message: MessageEnvelope<TPayload, string>): Promise<void> {
    this.published.push({ routingKey, message });
  }

  async subscribe<TPayload>(_subscription: Subscription<TPayload>): Promise<() => Promise<void>> {
    return async () => undefined;
  }

  async close(): Promise<void> {}
}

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
  findPendingQueueCandidate: async (): Promise<Job | undefined> => undefined,
  claimPendingForActiveQueue: async (): Promise<Job | undefined> => undefined,
};

const createRegisteredWorker = (projectId: string): Worker => {
  const result = createWorker({
    projectId,
    name: "email-worker",
    queues: ["emails"],
    capabilities: ["email.send"],
    runtimeVersion: "1.0.0",
  });
  if (!result.ok) {
    throw new Error(result.error);
  }
  return result.worker;
};

describe("worker drain HTTP route", () => {
  const apps: Array<ReturnType<typeof buildApp>> = [];

  afterEach(async () => {
    await Promise.all(apps.splice(0).map((app) => app.close()));
  });

  it("accepts repeated drain commands for a worker in its project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const workerRepository = new InMemoryWorkerRepository();
    const messageBus = new InMemoryMessageBus();
    const project = createProject({ slug: "worker-drain" });
    await projectRepository.create(project);
    const worker = createRegisteredWorker(project.id);
    await workerRepository.create(worker);
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      workerRepository,
      messageBus,
    });
    apps.push(app);

    for (let attempt = 0; attempt < 2; attempt += 1) {
      const response = await app.inject({
        method: "POST",
        url: `/api/v1/projects/${project.id}/workers/${worker.id}/drain`,
      });
      expect(response.statusCode).toBe(202);
      expect(response.json()).toEqual({ id: worker.id });
    }

    expect(messageBus.published).toHaveLength(2);
    expect(messageBus.published[0]).toMatchObject({
      routingKey: `project.${project.id}.worker.${worker.id}.drain`,
      message: {
        messageId: expect.any(String),
        messageType: "worker.drain.requested",
        version: 1,
        occurredAt: expect.any(String),
        correlationId: worker.id,
        payload: { workerId: worker.id, reason: "operator_requested" },
      },
    });
  });

  it("does not expose or command a worker through another project", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const workerRepository = new InMemoryWorkerRepository();
    const messageBus = new InMemoryMessageBus();
    const owner = createProject({ slug: "worker-owner" });
    const other = createProject({ slug: "worker-other" });
    await projectRepository.create(owner);
    await projectRepository.create(other);
    const worker = createRegisteredWorker(owner.id);
    await workerRepository.create(worker);
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      workerRepository,
      messageBus,
    });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${other.id}/workers/${worker.id}/drain`,
    });

    expect(response.statusCode).toBe(404);
    expect(response.json().error.code).toBe("WORKER_NOT_FOUND");
    expect(messageBus.published).toHaveLength(0);
  });

  it("returns not found without publishing for a missing worker", async () => {
    const projectRepository = new InMemoryProjectRepository();
    const workerRepository = new InMemoryWorkerRepository();
    const messageBus = new InMemoryMessageBus();
    const project = createProject({ slug: "worker-missing" });
    await projectRepository.create(project);
    const app = buildApp({
      projectRepository,
      queueRepository,
      jobRepository,
      workerRepository,
      messageBus,
    });
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: `/api/v1/projects/${project.id}/workers/wrk_550e8400-e29b-41d4-a716-446655440000/drain`,
    });

    expect(response.statusCode).toBe(404);
    expect(response.json().error.code).toBe("WORKER_NOT_FOUND");
    expect(messageBus.published).toHaveLength(0);
  });
});
