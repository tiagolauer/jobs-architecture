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

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("retry exhaustion", () => {
  it("fails three attempts and leaves the job dead", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane();
    let worker: Awaited<ReturnType<typeof startWorker>> | undefined;
    let handlerCalls = 0;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "retry-exhaustion", 3);
      worker = await startWorker({
        environment,
        projectId,
        name: "retry-worker",
        handler: async () => {
          handlerCalls += 1;
          throw new Error(`failure-${handlerCalls}`);
        },
      });
      await waitForWorkerRegistration(controlPlane, projectId);
      const jobId = await submitJob(controlPlane, projectId, null);

      for (let attempt = 1; attempt < 3; attempt += 1) {
        await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.RETRYING);
        await waitForExecutions(
          controlPlane,
          jobId,
          (executions) => executions.length === attempt && executions.every(
            (execution) => execution.status === ExecutionStatus.FAILED,
          ),
          `${attempt} failed execution attempts`,
        );
        await expect(controlPlane.retryCoordinator.runOnce()).resolves.toBe(1);
        await controlPlane.outboxPublisher.publishBatch();
      }

      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.DEAD);
      const executions = await waitForExecutions(
        controlPlane,
        jobId,
        (items) => items.length === 3 && items.every(
          (execution) => execution.status === ExecutionStatus.FAILED,
        ),
        "three exhausted executions",
      );
      expect(handlerCalls).toBe(3);
      expect(executions.map(({ attempt, status }) => ({ attempt, status }))).toEqual([
        { attempt: 1, status: ExecutionStatus.FAILED },
        { attempt: 2, status: ExecutionStatus.FAILED },
        { attempt: 3, status: ExecutionStatus.FAILED },
      ]);
    } finally {
      await worker?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
