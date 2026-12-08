import { describe, expect, it } from "vitest";
import { PROTOCOL_REVISION } from "@jobs-architecture/protocol";
import { handleWorkerRegistered } from "../../src/workers/application/handle-worker-registered.js";
import { registerWorker } from "../../src/workers/application/register-worker.js";
import type { WorkerRepository } from "../../src/workers/application/worker-repository.js";
import {
  createWorker,
  getWorkerStatus,
  speaksCurrentProtocol,
  type Worker,
  WorkerStatus,
} from "../../src/workers/domain/worker.js";
import { createProject, type Project } from "../../src/projects/domain/project.js";
import type { ProjectLookup } from "../../src/projects/application/project-lookup.js";
import { isResourceId } from "../../src/shared/ids/id.js";

class InMemoryWorkerRepository implements WorkerRepository {
  readonly workers = new Map<string, Worker>();

  async create(worker: Worker): Promise<void> {
    this.workers.set(worker.id, worker);
  }
}

describe("speaksCurrentProtocol", () => {
  const register = (protocolRevision: number | undefined): Worker => {
    const created = createWorker({
      projectId: "prj_550e8400-e29b-41d4-a716-446655440000",
      name: "email-worker",
      queues: ["emails"],
      capabilities: [],
      runtimeVersion: "v24.0.0",
      protocolRevision,
    });

    if (!created.ok) {
      throw new Error("Worker creation should succeed");
    }

    return created.worker;
  };

  it("accepts only the revision the control plane was built with", () => {
    expect(speaksCurrentProtocol(register(PROTOCOL_REVISION))).toBe(true);
    expect(speaksCurrentProtocol(register(PROTOCOL_REVISION + 1))).toBe(false);
  });

  it("treats a worker that never announced a revision as incompatible", () => {
    const worker = register(undefined);

    expect(worker.protocolRevision).toBeNull();
    expect(speaksCurrentProtocol(worker)).toBe(false);
  });
});

describe("createWorker", () => {
  it("creates a registered worker with its advertised queues and capabilities", () => {
    const result = createWorker({
      projectId: "prj_550e8400-e29b-41d4-a716-446655440000",
      name: "email-worker",
      queues: ["emails"],
      capabilities: ["send-email"],
      runtimeVersion: "node-22.14.0",
    });

    expect(result).toMatchObject({
      ok: true,
      worker: {
        projectId: "prj_550e8400-e29b-41d4-a716-446655440000",
        name: "email-worker",
        queues: ["emails"],
        capabilities: ["send-email"],
        runtimeVersion: "node-22.14.0",
        lastHeartbeat: null,
      },
    });

    if (!result.ok) {
      throw new Error("Worker creation should succeed");
    }

    expect(isResourceId(result.worker.id, "wrk")).toBe(true);
    expect(Number.isNaN(Date.parse(result.worker.registeredAt))).toBe(false);
  });

  it("derives online status from the last heartbeat and timeout", () => {
    const created = createWorker({
      projectId: "prj_550e8400-e29b-41d4-a716-446655440000",
      name: "email-worker",
      queues: ["emails"],
      capabilities: [],
      runtimeVersion: "node-22.14.0",
    });

    if (!created.ok) {
      throw new Error("Worker creation should succeed");
    }

    const worker = { ...created.worker, lastHeartbeat: "2026-08-20T12:00:00.000Z" };
    expect(getWorkerStatus(worker, new Date("2026-08-20T12:00:29.999Z"))).toBe(WorkerStatus.ONLINE);
    expect(getWorkerStatus(worker, new Date("2026-08-20T12:00:30.000Z"))).toBe(WorkerStatus.OFFLINE);
  });

  it("rejects a registration without queues", () => {
    expect(
      createWorker({
        projectId: "prj_550e8400-e29b-41d4-a716-446655440000",
        name: "email-worker",
        queues: [],
        capabilities: ["send-email"],
        runtimeVersion: "node-22.14.0",
      }),
    ).toEqual({ ok: false, error: "INVALID_WORKER_REGISTRATION" });
  });
});

describe("registerWorker", () => {
  it("maps a worker.registered message through the worker registry", async () => {
    const project = createProject({ slug: "worker-message" });
    const projectLookup: ProjectLookup = {
      getById: async (projectId: string): Promise<Project | undefined> => (projectId === project.id ? project : undefined),
    };
    const workerRepository = new InMemoryWorkerRepository();

    await handleWorkerRegistered({
      projectLookup,
      workerRepository,
      message: {
        messageId: "msg_001",
        messageType: "worker.registered",
        version: 1,
        occurredAt: "2026-08-15T12:00:00.000Z",
        correlationId: project.id,
        payload: {
          workerId: "wrk_550e8400-e29b-41d4-a716-446655440001",
          name: "email-worker",
          queues: ["emails"],
          capabilities: ["email.send"],
          runtimeVersion: "v22.14.0",
        },
      },
    });

    expect(workerRepository.workers.get("wrk_550e8400-e29b-41d4-a716-446655440001")).toMatchObject({
      projectId: project.id,
      name: "email-worker",
      queues: ["emails"],
      capabilities: ["email.send"],
      runtimeVersion: "v22.14.0",
    });
  });

  it("persists the worker ID received from a registration", async () => {
    const project = createProject({ slug: "registered-worker" });
    const projectLookup: ProjectLookup = {
      getById: async (projectId: string): Promise<Project | undefined> => (projectId === project.id ? project : undefined),
    };
    const workerRepository = new InMemoryWorkerRepository();
    const worker = {
      workerId: "wrk_550e8400-e29b-41d4-a716-446655440001",
      projectId: project.id,
      name: "email-worker",
      queues: ["emails"],
      capabilities: ["email.send"],
      runtimeVersion: "v22.14.0",
    };

    const result = await registerWorker({ projectLookup, workerRepository, worker });

    expect(result).toMatchObject({ ok: true, worker: { id: worker.workerId } });
    expect(workerRepository.workers.has(worker.workerId)).toBe(true);
  });

  it("registers a worker for an existing project", async () => {
    const project = createProject({ slug: "workers" });
    const projectLookup: ProjectLookup = {
      getById: async (projectId: string): Promise<Project | undefined> => (projectId === project.id ? project : undefined),
    };
    const workerRepository = new InMemoryWorkerRepository();

    const result = await registerWorker({
      projectLookup,
      workerRepository,
      worker: {
        projectId: project.id,
        name: "email-worker",
        queues: ["emails"],
        capabilities: ["send-email"],
        runtimeVersion: "node-22.14.0",
      },
    });

    expect(result).toMatchObject({
      ok: true,
      worker: {
        projectId: project.id,
        name: "email-worker",
      },
    });

    if (!result.ok) {
      throw new Error("Worker registration should succeed");
    }

    expect(workerRepository.workers.get(result.worker.id)).toEqual(result.worker);
  });

  it("does not register a worker for a missing project", async () => {
    const workerRepository = new InMemoryWorkerRepository();
    const projectLookup: ProjectLookup = { getById: async (): Promise<Project | undefined> => undefined };

    await expect(
      registerWorker({
        projectLookup,
        workerRepository,
        worker: {
          projectId: "prj_550e8400-e29b-41d4-a716-446655440000",
          name: "email-worker",
          queues: ["emails"],
          capabilities: ["send-email"],
          runtimeVersion: "node-22.14.0",
        },
      }),
    ).resolves.toEqual({ ok: false, error: "PROJECT_NOT_FOUND" });

    expect(workerRepository.workers.size).toBe(0);
  });
});
