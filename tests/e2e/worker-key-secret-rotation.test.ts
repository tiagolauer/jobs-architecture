import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import type { WorkerRegisteredMessage } from "../../packages/protocol/src/index.js";
import { isDockerAvailable } from "../../packages/testing/src/index.js";
import { createWorker, RabbitMqWorkerTransport } from "../../packages/worker/src/index.js";
import { ADMIN_TOKEN, startControlPlaneProcess, waitFor, type ApiRequest } from "./control-plane-process.js";

const TEST_TIMEOUT_MS = 240_000;
const OLD_SECRET = "e2e-old-worker-key-secret-0123456789abcd";
const NEW_SECRET = "e2e-new-worker-key-secret-0123456789abcd";
const JOB_TYPE = "invoice.render";
const QUEUE = "invoices";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type JobResponse = Readonly<{ id: string; status: string }>;
type DeadLetterResponse = Readonly<{ routingKey: string; messageType: string | null; reason: string | null }>;
type Worker = ReturnType<typeof createWorker>;

const startWorker = async (
  projectId: string,
  rabbitMqUrl: string,
  workerKey: string,
  name: string,
): Promise<Worker> => {
  const worker = createWorker({
    projectId,
    name,
    queues: [QUEUE],
    transport: new RabbitMqWorkerTransport({ url: rabbitMqUrl, workerKey }),
    heartbeatIntervalMs: 500,
    gracePeriodMs: 5_000,
  });
  worker.handle(JOB_TYPE, async (payload) => payload);
  await worker.start();

  return worker;
};

const runJob = async (request: ApiRequest, projectPath: string, apiKey: string): Promise<JobResponse> => {
  const submitted = await request<JobResponse>("POST", `${projectPath}/jobs`, apiKey, {
    type: JOB_TYPE,
    queue: QUEUE,
    payload: { invoice: randomUUID() },
  });

  return waitFor(async () => {
    const job = await request<JobResponse>("GET", `${projectPath}/jobs/${submitted.body.id}`, apiKey);

    return job.body.status === "succeeded" ? job.body : undefined;
  }, "the job to succeed");
};

const registrationSignedWith = async (
  rabbitMqUrl: string,
  projectId: string,
  workerKey: string,
): Promise<void> => {
  const transport = new RabbitMqWorkerTransport({ url: rabbitMqUrl, workerKey });
  const registration: WorkerRegisteredMessage = {
    messageId: randomUUID(),
    messageType: "worker.registered",
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId: projectId,
    payload: {
      workerId: `wrk_${randomUUID()}`,
      name: "stale-key",
      queues: [QUEUE],
      capabilities: [JOB_TYPE],
      runtimeVersion: process.version,
    },
  };

  try {
    await transport.connect();
    await transport.publish(`project.${projectId}.worker.registered`, registration);
  } finally {
    await transport.close();
  }
};

describeDocker("rotating the worker key master secret", () => {
  it("keeps old worker keys working while the previous secret is configured, and only then", async () => {
    const controlPlane = await startControlPlaneProcess({ WORKER_KEY_SECRET: OLD_SECRET });
    const { request, rabbitMq } = controlPlane;
    const workers: Worker[] = [];

    try {
      const project = await request<{ id: string; apiKey: string }>("POST", "/api/v1/projects", ADMIN_TOKEN, {
        slug: "secret-rotation",
      });
      const projectId = project.body.id;
      const apiKey = project.body.apiKey;
      const projectPath = `/api/v1/projects/${projectId}`;
      await request<unknown>("POST", `${projectPath}/queues`, apiKey, {
        name: QUEUE,
        concurrency: 5,
        maxAttempts: 1,
        timeoutMs: 30_000,
        retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
        enabled: true,
      });
      const oldKey = await request<{ workerKey: string }>("POST", `${projectPath}/worker-key`, apiKey);

      await controlPlane.restart({ WORKER_KEY_SECRET: NEW_SECRET, WORKER_KEY_SECRET_PREVIOUS: OLD_SECRET });
      workers.push(await startWorker(projectId, rabbitMq.connectionString, oldKey.body.workerKey, "old-key"));
      await waitFor(async () => {
        const online = await request<{ items: readonly unknown[] }>("GET", `${projectPath}/workers?status=online`, apiKey);

        return online.body.items.length === 1 ? online : undefined;
      }, "the worker with the old key to come online during the rotation");
      const jobDuringRotation = await runJob(request, projectPath, apiKey);

      const newKey = await request<{ workerKey: string; version: number }>("POST", `${projectPath}/worker-key`, apiKey);
      await workers.splice(0).at(0)?.shutdown();
      workers.push(await startWorker(projectId, rabbitMq.connectionString, newKey.body.workerKey, "new-key"));

      await controlPlane.restart({ WORKER_KEY_SECRET: NEW_SECRET });
      const jobAfterRotation = await runJob(request, projectPath, apiKey);
      await registrationSignedWith(rabbitMq.connectionString, projectId, oldKey.body.workerKey);
      const deadLetter = await waitFor(async () => {
        const listed = await request<{ deadLetters: readonly DeadLetterResponse[] }>(
          "GET",
          "/api/v1/dead-letters",
          ADMIN_TOKEN,
        );

        return listed.body.deadLetters.find(({ routingKey }) => routingKey === `project.${projectId}.worker.registered`);
      }, "the registration signed with the retired key to be dead-lettered");

      expect(jobDuringRotation.status).toBe("succeeded");
      expect(newKey.body.version).toBe(2);
      expect(newKey.body.workerKey).not.toBe(oldKey.body.workerKey);
      expect(jobAfterRotation.status).toBe("succeeded");
      expect(deadLetter).toMatchObject({ messageType: "worker.registered", reason: "unauthenticated" });
    } finally {
      await Promise.all(workers.map((worker) => worker.shutdown()));
      await controlPlane.stop();
    }
  }, TEST_TIMEOUT_MS);
});
