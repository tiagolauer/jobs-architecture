import type { InjectOptions } from "fastify";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTestBackends, isDockerAvailable, type TestBackends } from "../../packages/testing/src/index.js";
import { createControlPlane, type ControlPlane } from "../../apps/control-plane/src/composition/control-plane.js";
import { ExecutionStatus } from "../../apps/control-plane/src/executions/domain/execution-status.js";
import { JobStatus } from "../../apps/control-plane/src/jobs/domain/job-status.js";

const TEST_TIMEOUT = 120_000;
const ADMIN_TOKEN = "foundation-admin-token-0123456789abcdef";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type ProjectResponse = Readonly<{ id: string; apiKey: string }>;

describeDocker("Control Plane foundation on the real composition (requires Docker)", () => {
  let backends: TestBackends | undefined;
  let controlPlane: ControlPlane | undefined;

  const call = (request: InjectOptions, token: string) => {
    if (!controlPlane) {
      throw new Error("Control Plane fixture was not initialized");
    }

    return controlPlane.app.inject({ ...request, headers: { authorization: `Bearer ${token}`, ...request.headers } });
  };

  beforeAll(async () => {
    backends = await createTestBackends();
    controlPlane = await createControlPlane({
      databaseUrl: backends.postgres.connectionString,
      rabbitMqUrl: backends.rabbitMq.connectionString,
      adminToken: ADMIN_TOKEN,
      metricsToken: undefined,
      workerKeySecret: undefined,
      previousWorkerKeySecret: undefined,
      retentionDays: 7,
      jobRetentionDays: 0,
      dispatchRedeliverySeconds: 60,
      logLevel: "silent",
    }, { backgroundProcesses: [] });
    await controlPlane.app.ready();
  }, TEST_TIMEOUT);

  afterAll(async () => {
    await controlPlane?.close();
    await backends?.rabbitMq.stop();
    await backends?.postgres.stop();
  }, TEST_TIMEOUT);

  it("persists a project, a queue and a dispatched job through the authenticated HTTP API", async () => {
    if (!controlPlane) {
      throw new Error("Control Plane fixture was not initialized");
    }

    const { repositories } = controlPlane;
    const anonymous = await controlPlane.app.inject({ method: "POST", url: "/api/v1/projects", payload: { slug: "x" } });
    const projectResponse = await call({ method: "POST", url: "/api/v1/projects", payload: { slug: "foundation" } }, ADMIN_TOKEN);
    const project = projectResponse.json<ProjectResponse>();
    const otherProjectResponse = await call(
      { method: "POST", url: "/api/v1/projects", payload: { slug: "foundation-other" } },
      ADMIN_TOKEN,
    );
    const otherProject = otherProjectResponse.json<ProjectResponse>();

    expect(anonymous.statusCode).toBe(401);
    expect(projectResponse.statusCode).toBe(201);
    expect(otherProjectResponse.statusCode).toBe(201);
    await expect(repositories.projectRepository.findById(project.id))
      .resolves.toMatchObject({ id: project.id, slug: "foundation" });

    const queueResponse = await call({
      method: "POST",
      url: `/api/v1/projects/${project.id}/queues`,
      payload: {
        name: "emails",
        concurrency: 10,
        maxAttempts: 3,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      },
    }, project.apiKey);
    const queue = queueResponse.json<{ id: string; projectId: string }>();

    expect(queueResponse.statusCode).toBe(201);
    expect(queue.projectId).toBe(project.id);

    const request: InjectOptions = {
      method: "POST",
      url: `/api/v1/projects/${project.id}/jobs`,
      headers: { "idempotency-key": "foundation-email-1" },
      payload: { type: "email.send", queue: "emails", payload: { recipient: "ada@example.com" } },
    };
    const created = await call(request, project.apiKey);
    const repeated = await call(request, project.apiKey);
    const job = created.json<{ id: string; status: string; queue: string }>();

    expect(created.statusCode).toBe(201);
    expect(job).toMatchObject({ id: expect.stringMatching(/^job_/), status: JobStatus.QUEUED, queue: "emails" });
    expect(repeated.statusCode).toBe(201);
    expect(repeated.json()).toEqual(created.json());
    await expect(repositories.jobRepository.findById(project.id, job.id)).resolves.toMatchObject({
      id: job.id,
      projectId: project.id,
      queueId: queue.id,
      status: JobStatus.QUEUED,
    });
    await expect(repositories.executionRepository.listByJob(job.id)).resolves.toEqual([
      expect.objectContaining({ attempt: 1, status: ExecutionStatus.DISPATCHED }),
    ]);

    const found = await call({ method: "GET", url: `/api/v1/projects/${project.id}/jobs/${job.id}` }, project.apiKey);
    const crossProject = await call(
      { method: "GET", url: `/api/v1/projects/${otherProject.id}/jobs/${job.id}` },
      otherProject.apiKey,
    );
    const foreignKey = await call(
      { method: "GET", url: `/api/v1/projects/${project.id}/jobs/${job.id}` },
      otherProject.apiKey,
    );

    expect(found.statusCode).toBe(200);
    expect(found.json()).toMatchObject({ ...created.json(), maxAttempts: 3, nextAttemptAt: null });
    expect(crossProject.statusCode).toBe(404);
    expect(foreignKey.statusCode).toBe(403);
  });
});
