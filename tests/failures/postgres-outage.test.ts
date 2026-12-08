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

const OUTAGE_MS = 2_500;
const LEASE_LONGER_THAN_THE_OUTAGE_MS = 60_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("PostgreSQL outage recovery", () => {
  it("holds a worker report while the database is unavailable and applies it once when it returns", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane({ leaseDurationMs: LEASE_LONGER_THAN_THE_OUTAGE_MS });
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
      const projectId = await createProjectAndQueue(controlPlane, "postgres-outage");
      worker = await startWorker({
        environment,
        projectId,
        name: "postgres-outage-worker",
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
        "running execution before the PostgreSQL outage",
      );

      await environment.postgres.interruptConnections();
      releaseHandler?.();
      const duringOutage = await controlPlane.app.inject({
        method: "GET",
        url: `/api/v1/projects/${projectId}/jobs/${jobId}`,
      });
      await new Promise<void>((resolve) => setTimeout(resolve, OUTAGE_MS));
      await environment.postgres.restoreConnections();

      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);
      const followUpJobId = await submitJob(controlPlane, projectId, null);
      await waitForJobStatus(controlPlane, projectId, followUpJobId, JobStatus.SUCCEEDED);

      const executions = await controlPlane.executionRepository.listByJob(jobId);
      expect(duringOutage.statusCode).toBe(500);
      expect(handlerCalls).toBe(2);
      expect(executions).toHaveLength(1);
      expect(executions[0]).toMatchObject({ status: ExecutionStatus.SUCCEEDED, result: { delivered: true } });
    } finally {
      releaseHandler?.();
      await environment.postgres.restoreConnections();
      await worker?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
