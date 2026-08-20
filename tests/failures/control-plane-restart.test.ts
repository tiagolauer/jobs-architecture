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
  waitForOutboxRow,
  waitForWorkerRegistration,
  type ControlPlaneHarness,
} from "./failure-harness.js";

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("control plane restart recovery", () => {
  it("rebuilds services from PostgreSQL, renews the running lease and publishes pending outbox work", async () => {
    const environment = await createFailureEnvironment();
    let controlPlane: ControlPlaneHarness | undefined;
    let worker: Awaited<ReturnType<typeof startWorker>> | undefined;
    let releaseLongJob: (() => void) | undefined;
    const longJobReleased = new Promise<void>((resolve) => {
      releaseLongJob = resolve;
    });
    let handlerCalls = 0;

    try {
      controlPlane = await environment.startControlPlane();
      const projectId = await createProjectAndQueue(controlPlane, "control-plane-restart");
      worker = await startWorker({
        environment,
        projectId,
        name: "restart-worker",
        handler: async (payload) => {
          handlerCalls += 1;
          if (typeof payload === "object" && payload !== null && !Array.isArray(payload) && payload.mode === "long") {
            await longJobReleased;
          }
          return payload;
        },
      });
      await waitForWorkerRegistration(controlPlane, projectId);

      const runningJobId = await submitJob(controlPlane, projectId, { mode: "long" });
      const runningExecutions = await waitForExecutions(
        controlPlane,
        runningJobId,
        (executions) => executions[0]?.status === ExecutionStatus.RUNNING,
        "running execution before restart",
      );
      const leaseBeforeRestart = Date.parse(runningExecutions[0]!.leaseExpiresAt!);

      await controlPlane.outboxPublisher.stop();
      const pendingJobId = await submitJob(controlPlane, projectId, { mode: "pending" });
      const pendingExecutions = await waitForExecutions(
        controlPlane,
        pendingJobId,
        (executions) => executions[0]?.status === ExecutionStatus.DISPATCHED,
        "pending execution before restart",
      );
      await waitForOutboxRow(
        controlPlane,
        pendingExecutions[0]!.id,
        (row) => row.published_at === null,
      );

      await controlPlane.stop();
      controlPlane = await environment.startControlPlane();

      await waitForExecutions(
        controlPlane,
        runningJobId,
        (executions) => Date.parse(executions[0]?.leaseExpiresAt ?? "") > leaseBeforeRestart,
        "lease renewal after restart",
      );
      await waitForJobStatus(controlPlane, projectId, pendingJobId, JobStatus.SUCCEEDED);
      await waitForOutboxRow(
        controlPlane,
        pendingExecutions[0]!.id,
        (row) => row.published_at !== null,
      );

      releaseLongJob?.();
      await waitForJobStatus(controlPlane, projectId, runningJobId, JobStatus.SUCCEEDED);
      await expect(controlPlane.executionRepository.listByJob(runningJobId)).resolves.toHaveLength(1);
      await expect(controlPlane.executionRepository.listByJob(pendingJobId)).resolves.toHaveLength(1);
      expect(handlerCalls).toBe(2);
    } finally {
      releaseLongJob?.();
      await worker?.shutdown();
      await controlPlane?.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
