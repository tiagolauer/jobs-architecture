import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { isDockerAvailable } from "../../packages/testing/src/index.js";
import { ExecutionStatus } from "../../apps/control-plane/src/executions/domain/execution-status.js";
import { JobStatus } from "../../apps/control-plane/src/jobs/domain/job-status.js";
import {
  createFailureEnvironment,
  createProjectAndQueue,
  startWorker,
  submitJob,
  TEST_TIMEOUT_MS,
  waitFor,
  waitForExecutions,
  waitForJobStatus,
  waitForWorkerRegistration,
} from "./failure-harness.js";

const describeDocker = isDockerAvailable() ? describe : describe.skip;
const LOCAL_TIMEOUT_MS = 1_000;
const LEASE_DURATION_MS = 4_000;
const WORKER_FIXTURE_PATH = fileURLToPath(new URL("./fixtures/timeout-worker.mjs", import.meta.url));

const startWorkerProcess = (projectId: string, rabbitMqUrl: string) => {
  const child = spawn(process.execPath, [WORKER_FIXTURE_PATH], {
    env: { ...process.env, PROJECT_ID: projectId, RABBITMQ_URL: rabbitMqUrl },
    stdio: ["ignore", "pipe", "pipe"],
    windowsHide: true,
  });
  let stderr = "";
  let exited = false;
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk: string) => {
    stderr += chunk;
  });
  const readySignal = new Promise<void>((resolve) => {
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      if (chunk.includes("READY")) {
        resolve();
      }
    });
  });
  const exit = new Promise<void>((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", () => {
      exited = true;
      resolve();
    });
  });
  const ready = Promise.race([
    readySignal,
    exit.then(() => {
      throw new Error(`Worker process exited before READY: ${stderr}`);
    }),
  ]);

  return {
    ready,
    stop: async () => {
      if (!exited) {
        child.kill("SIGKILL");
      }
      await exit;
    },
  };
};

describeDocker("worker crash recovery", () => {
  it("uses lease expiry after a crashed worker cannot run its local timeout", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane({ leaseDurationMs: LEASE_DURATION_MS });
    let crashedWorker: ReturnType<typeof startWorkerProcess> | undefined;
    let replacement: Awaited<ReturnType<typeof startWorker>> | undefined;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "worker-crash");
      crashedWorker = startWorkerProcess(projectId, environment.rabbitMq.connectionString);
      await crashedWorker.ready;

      const jobId = await submitJob(controlPlane, projectId, null, LOCAL_TIMEOUT_MS);
      await waitForExecutions(
        controlPlane,
        jobId,
        (executions) => executions[0]?.status === ExecutionStatus.RUNNING,
        "execution owned by worker process",
      );
      const killedAt = Date.now();
      await crashedWorker.stop();
      const exitedAt = Date.now();
      expect(exitedAt).toBeGreaterThanOrEqual(killedAt);

      await waitFor(
        async () => exitedAt + LOCAL_TIMEOUT_MS <= Date.now() ? true : undefined,
        "local timeout interval after worker process exit",
      );
      const jobAfterLocalTimeout = await controlPlane.jobRepository.findById(projectId, jobId);
      const afterLocalTimeout = await controlPlane.executionRepository.listByJob(jobId);
      const failedReports = await controlPlane.database.query<Readonly<{ count: number }>>(
        "SELECT COUNT(*)::integer AS count FROM messaging_inbox WHERE message_type = 'execution.failed'",
      );
      expect(jobAfterLocalTimeout?.status).toBe(JobStatus.RUNNING);
      expect(afterLocalTimeout).toEqual([
        expect.objectContaining({
          attempt: 1,
          status: ExecutionStatus.RUNNING,
          error: null,
        }),
      ]);
      expect(failedReports.rows[0]?.count).toBe(0);
      expect(Date.parse(afterLocalTimeout[0]!.leaseExpiresAt!)).toBeGreaterThan(Date.now());

      await waitFor(async () => {
        const [current] = await controlPlane.executionRepository.listByJob(jobId);
        if (!current?.leaseExpiresAt || Date.parse(current.leaseExpiresAt) > Date.now()) {
          return undefined;
        }
        return await controlPlane.leaseReaper.runOnce() === 1 ? true : undefined;
      }, "lease reaper recovery after worker process exit");
      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.RETRYING);
      await expect(controlPlane.executionRepository.listByJob(jobId)).resolves.toEqual([
        expect.objectContaining({
          attempt: 1,
          fencingToken: 1,
          status: ExecutionStatus.ABANDONED,
        }),
      ]);

      replacement = await startWorker({
        environment,
        projectId,
        name: "recovery-worker",
        handler: async () => ({ recovered: true }),
      });
      await waitForWorkerRegistration(controlPlane, projectId);
      await expect(controlPlane.retryCoordinator.runOnce()).resolves.toBe(1);
      await controlPlane.outboxPublisher.publishBatch();
      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);

      const executions = await controlPlane.executionRepository.listByJob(jobId);
      expect(executions).toEqual([
        expect.objectContaining({ attempt: 1, fencingToken: 1, status: ExecutionStatus.ABANDONED }),
        expect.objectContaining({
          attempt: 2,
          fencingToken: 2,
          status: ExecutionStatus.SUCCEEDED,
          result: { recovered: true },
        }),
      ]);
    } finally {
      await crashedWorker?.stop();
      await replacement?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
