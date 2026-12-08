import type {
  JobListFilter,
  JobRepository,
} from "../../src/jobs/application/job-repository.js";
import type { Job } from "../../src/jobs/domain/job.js";
import type { ProjectApiKeyRepository } from "../../src/projects/application/project-api-key-repository.js";
import type { ProjectApiKey } from "../../src/projects/domain/api-key.js";
import type {
  CreateProjectRepositoryResult,
  ProjectRepository,
} from "../../src/projects/application/project-repository.js";
import type { Project } from "../../src/projects/domain/project.js";
import type { CreateQueueRepositoryResult, QueueRepository } from "../../src/queues/application/queue-repository.js";
import type { Queue, QueueSettingsPatch } from "../../src/queues/domain/queue.js";
import type { WorkerListFilter, WorkerRepository } from "../../src/workers/application/worker-repository.js";
import type { Worker } from "../../src/workers/domain/worker.js";

export class InMemoryProjectRepository implements ProjectRepository {
  readonly projects = new Map<string, Project>();

  async create(project: Project): Promise<CreateProjectRepositoryResult> {
    if ([...this.projects.values()].some(({ slug }) => slug === project.slug)) {
      return { ok: false, error: "PROJECT_SLUG_ALREADY_EXISTS" };
    }

    this.projects.set(project.id, project);

    return { ok: true };
  }

  async findById(id: string): Promise<Project | undefined> {
    return this.projects.get(id);
  }

  async list(limit: number): Promise<readonly Project[]> {
    return [...this.projects.values()].sort((left, right) => left.slug.localeCompare(right.slug)).slice(0, limit);
  }
}

export class InMemoryProjectApiKeyRepository implements ProjectApiKeyRepository {
  readonly keys: ProjectApiKey[] = [];

  async add(key: ProjectApiKey): Promise<void> {
    this.keys.push(key);
  }

  async replaceAll(key: ProjectApiKey): Promise<void> {
    const kept = this.keys.filter(({ projectId }) => projectId !== key.projectId);
    this.keys.splice(0, this.keys.length, ...kept, key);
  }

  async listByProject(projectId: string): Promise<readonly ProjectApiKey[]> {
    return this.keys.filter((key) => key.projectId === projectId);
  }

  async remove(projectId: string, keyId: string): Promise<boolean> {
    const index = this.keys.findIndex((key) => key.projectId === projectId && key.id === keyId);

    if (index < 0) {
      return false;
    }

    this.keys.splice(index, 1);

    return true;
  }

  async findProjectIdByHash(keyHash: string): Promise<string | undefined> {
    return this.keys.find((key) => key.keyHash === keyHash)?.projectId;
  }
}

export class InMemoryQueueRepository implements QueueRepository {
  readonly queues = new Map<string, Queue>();

  async create(queue: Queue): Promise<CreateQueueRepositoryResult> {
    this.queues.set(queue.id, queue);

    return { ok: true };
  }

  async findByIdAndProjectId(queueId: string, projectId: string): Promise<Queue | undefined> {
    const queue = this.queues.get(queueId);

    return queue?.projectId === projectId ? queue : undefined;
  }

  async findByNameAndProjectId(name: string, projectId: string): Promise<Queue | undefined> {
    return [...this.queues.values()].find((queue) => queue.name === name && queue.projectId === projectId);
  }

  async updateSettings(queueId: string, projectId: string, settings: QueueSettingsPatch): Promise<Queue | undefined> {
    const queue = await this.findByIdAndProjectId(queueId, projectId);

    if (!queue) {
      return undefined;
    }

    const updated = { ...queue, ...settings };
    this.queues.set(queue.id, updated);

    return updated;
  }

  async setStatus(): Promise<Queue | undefined> {
    return undefined;
  }

  async listByProject(projectId: string): Promise<readonly Queue[]> {
    return [...this.queues.values()]
      .filter((queue) => queue.projectId === projectId)
      .sort((left, right) => left.name.localeCompare(right.name));
  }
}

const isBeforeCursor = (job: Job, after: JobListFilter["after"]): boolean =>
  after === undefined
  || job.createdAt < after.createdAt
  || (job.createdAt === after.createdAt && job.id < after.id);

export class InMemoryJobRepository implements Pick<JobRepository, "list" | "findById"> {
  readonly jobs = new Map<string, Job>();

  async findById(projectId: string, jobId: string): Promise<Job | undefined> {
    const job = this.jobs.get(jobId);

    return job?.projectId === projectId ? job : undefined;
  }

  async list({ projectId, status, queueId, after, limit }: JobListFilter): Promise<readonly Job[]> {
    return [...this.jobs.values()]
      .filter((job) => job.projectId === projectId)
      .filter((job) => status === undefined || job.status === status)
      .filter((job) => queueId === undefined || job.queueId === queueId)
      .filter((job) => isBeforeCursor(job, after))
      .sort((left, right) => right.createdAt.localeCompare(left.createdAt) || right.id.localeCompare(left.id))
      .slice(0, limit);
  }
}

export class InMemoryWorkerRepository implements WorkerRepository {
  readonly workers = new Map<string, Worker>();

  async create(worker: Worker): Promise<void> {
    this.workers.set(worker.id, worker);
  }

  async findById(projectId: string, workerId: string): Promise<Worker | undefined> {
    const worker = this.workers.get(workerId);

    return worker?.projectId === projectId ? worker : undefined;
  }

  async list({ projectId, heartbeatSince, heartbeatBefore, limit }: WorkerListFilter): Promise<readonly Worker[]> {
    return [...this.workers.values()]
      .filter((worker) => worker.projectId === projectId)
      .filter((worker) => heartbeatSince === undefined
        || (worker.lastHeartbeat !== null && worker.lastHeartbeat > heartbeatSince))
      .filter((worker) => heartbeatBefore === undefined
        || worker.lastHeartbeat === null
        || worker.lastHeartbeat <= heartbeatBefore)
      .slice(0, limit);
  }

  async saveLastHeartbeat(): Promise<void> {}
}
