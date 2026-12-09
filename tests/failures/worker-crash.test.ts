import { execFile, spawn } from "node:child_process";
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
const LOCAL_TIMEOUT_MS = 3_000;
const LEASE_DURATION_MS = 8_000;
const WORKER_READY_TIMEOUT_MS = 15_000;
const WORKER_STOP_TIMEOUT_MS = 5_000;
const WORKSPACE_ROOT = fileURLToPath(new URL("../..", import.meta.url));
const VITEST_PATH = fileURLToPath(
  new URL("../../apps/control-plane/node_modules/vitest/vitest.mjs", import.meta.url),
);
const WORKER_FIXTURE_PATH = fileURLToPath(
  new URL("../fixtures/timeout-worker-process.vitest.config.ts", import.meta.url),
);

const startWorkerProcess = (projectId: string, rabbitMqUrl: string) => {
  const child = spawn(process.execPath, [
    VITEST_PATH,
    "run",
    "--pool=threads",
    "--no-file-parallelism",
    "--maxWorkers=1",
    "--root",
    WORKSPACE_ROOT,
    "--config",
    WORKER_FIXTURE_PATH,
    "--reporter=dot",
  ], {
    env: { ...process.env, PROJECT_ID: projectId, RABBITMQ_URL: rabbitMqUrl },
    stdio: ["ignore", "pipe", "pipe"],
    windowsHide: true,
  });
  let stderr = "";
  let exited = false;
  const childPid = child.pid;
  type ExitResult = Readonly<{ exitedAt: number; error?: Error }>;
  child.stderr.setEncoding("utf8");
  const onStderrData = (chunk: string) => {
    stderr += chunk;
  };
  child.stderr.on("data", onStderrData);
  child.stdout.setEncoding("utf8");
  let resolveReady: (() => void) | undefined;
  const readySignal = new Promise<void>((resolve) => {
    resolveReady = resolve;
  });
  const onReadyData = (chunk: string) => {
    if (chunk.includes("READY")) {
      child.stdout.off("data", onReadyData);
      resolveReady?.();
    }
  };
  child.stdout.on("data", onReadyData);
  const exit = new Promise<ExitResult>((resolve) => {
    const onError = (error: Error) => {
      exited = true;
      child.stderr.off("data", onStderrData);
      child.stdout.off("data", onReadyData);
      child.off("exit", onExit);
      resolve({ exitedAt: Date.now(), error });
    };
    const onExit = () => {
      exited = true;
      child.stderr.off("data", onStderrData);
      child.stdout.off("data", onReadyData);
      child.off("error", onError);
      resolve({ exitedAt: Date.now() });
    };
    child.once("error", onError);
    child.once("exit", onExit);
  });
  const processDetails = () => `PID ${childPid ?? "unknown"}; stderr: ${stderr || "<empty>"}`;
  const waitForExit = async (): Promise<ExitResult> => {
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        exit,
        new Promise<never>((_resolve, reject) => {
          timeout = setTimeout(
            () => reject(new Error(`Worker process did not stop within ${WORKER_STOP_TIMEOUT_MS}ms; ${processDetails()}`)),
            WORKER_STOP_TIMEOUT_MS,
          );
        }),
      ]);
    } finally {
      child.stdout.off("data", onReadyData);
      if (timeout) {
        clearTimeout(timeout);
      }
    }
  };
  const forceKillOnWindows = async (): Promise<Error | undefined> => {
    if (process.platform !== "win32" || typeof childPid !== "number" || !Number.isSafeInteger(childPid) || childPid <= 0) {
      return undefined;
    }
    return await new Promise<Error | undefined>((resolve) => {
      execFile(
        "taskkill.exe",
        ["/PID", String(childPid), "/T", "/F"],
        { timeout: WORKER_STOP_TIMEOUT_MS, windowsHide: true },
        (error) => resolve(error ?? undefined),
      );
    });
  };
  const terminate = async (): Promise<ExitResult> => {
    let killError: Error | undefined;
    if (!exited) {
      const killAccepted = child.kill("SIGKILL");
      if (!killAccepted) {
        killError = await forceKillOnWindows();
      }
    }
    try {
      return await waitForExit();
    } catch (error) {
      const fallbackError = await forceKillOnWindows();
      try {
        return await waitForExit();
      } catch {
        throw new Error(`Worker process termination timed out; ${processDetails()}`, {
          cause: fallbackError ?? killError ?? error,
        });
      }
    }
  };
  const ready = (async () => {
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        readySignal,
        exit.then((result) => {
          throw result.error ?? new Error("Worker process exited before READY");
        }),
        new Promise<never>((_resolve, reject) => {
          timeout = setTimeout(
            () => reject(new Error(`Worker process was not READY within ${WORKER_READY_TIMEOUT_MS}ms`)),
            WORKER_READY_TIMEOUT_MS,
          );
        }),
      ]);
    } catch (error) {
      const result = await terminate();
      throw new Error(`Worker process startup failed; ${processDetails()}`, {
        cause: result.error ?? error,
      });
    } finally {
      if (timeout) {
        clearTimeout(timeout);
      }
    }
  })();

  return {
    ready,
    stop: async (): Promise<number> => {
      const result = await terminate();
      if (result.error) {
        throw result.error;
      }
      return result.exitedAt;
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
      const [running] = await waitForExecutions(
        controlPlane,
        jobId,
        (executions) => executions[0]?.status === ExecutionStatus.RUNNING,
        "execution owned by worker process",
      );
      if (!running?.startedAt) {
        throw new Error("Running execution has no startedAt");
      }
      const localDeadline = Date.parse(running.startedAt) + LOCAL_TIMEOUT_MS;
      const killedAt = Date.now();
      const exitedAt = await crashedWorker.stop();
      expect(exitedAt).toBeGreaterThanOrEqual(killedAt);
      expect(exitedAt).toBeLessThan(localDeadline);

      await waitFor(
        async () => Math.max(localDeadline, exitedAt + LOCAL_TIMEOUT_MS) <= Date.now()
          ? true
          : undefined,
        "local timeout deadlines after worker process exit",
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
