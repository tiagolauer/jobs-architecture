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
  waitForExecutions,
  waitForJobStatus,
  waitForWorkerRegistration,
} from "./failure-harness.js";

const LEASE_LONGER_THAN_THE_RESTART_MS = 120_000;
const REPORT_DELAY_AFTER_SHUTDOWN_BEGINS_MS = 300;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("PostgreSQL restart", () => {
  it("survives the database process restarting and applies the report sent meanwhile once", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane({ leaseDurationMs: LEASE_LONGER_THAN_THE_RESTART_MS });
    let worker: Awaited<ReturnType<typeof startWorker>> | undefined;
    let releaseHandler: (() => void) | undefined;
    let signalHandlerStarted: (() => void) | undefined;
    const handlerStarted = new Promise<void>((resolve) => {
      signalHandlerStarted = resolve;
    });
    const handlerReleased = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    let handlerCalls = 0;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "postgres-restart");
      worker = await startWorker({
        environment,
        projectId,
        name: "postgres-restart-worker",
        handler: async () => {
          handlerCalls += 1;
          signalHandlerStarted?.();
          await handlerReleased;
          return { delivered: true };
        },
      });
      await waitForWorkerRegistration(controlPlane, projectId);
      const jobId = await submitJob(controlPlane, projectId, null);
      await handlerStarted;
      await waitForExecutions(
        controlPlane,
        jobId,
        (executions) => executions[0]?.status === ExecutionStatus.RUNNING,
        "running execution before the restart",
      );

      const restarted = environment.postgres.restart();
      await new Promise<void>((resolve) => setTimeout(resolve, REPORT_DELAY_AFTER_SHUTDOWN_BEGINS_MS));
      releaseHandler?.();
      await restarted;

      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);
      const followUpJobId = await submitJob(controlPlane, projectId, null);
      await waitForJobStatus(controlPlane, projectId, followUpJobId, JobStatus.SUCCEEDED);
      const executions = await controlPlane.executionRepository.listByJob(jobId);
      const health = await controlPlane.api({ method: "GET", url: "/health/ready" });

      expect(handlerCalls).toBe(2);
      expect(executions).toHaveLength(1);
      expect(executions[0]).toMatchObject({ status: ExecutionStatus.SUCCEEDED, result: { delivered: true } });
      expect(health.statusCode).toBe(200);
    } finally {
      releaseHandler?.();
      await worker?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
