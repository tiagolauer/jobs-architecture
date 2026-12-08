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

const OUTAGE_OBSERVATION_MS = 1_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("start handshake during a control plane outage", () => {
  it("holds the request without running the handler and starts it once the control plane returns", async () => {
    const environment = await createFailureEnvironment();
    let controlPlane: ControlPlaneHarness | undefined;
    let worker: Awaited<ReturnType<typeof startWorker>> | undefined;
    let handlerCalls = 0;
    const handler = async () => {
      handlerCalls += 1;
      return { started: true };
    };

    try {
      controlPlane = await environment.startControlPlane();
      const projectId = await createProjectAndQueue(controlPlane, "start-handshake-outage");
      worker = await startWorker({ environment, projectId, name: "handshake-worker", handler });
      await waitForWorkerRegistration(controlPlane, projectId);
      await worker.shutdown();
      worker = undefined;

      const jobId = await submitJob(controlPlane, projectId, null);
      const dispatched = await waitForExecutions(
        controlPlane,
        jobId,
        (executions) => executions[0]?.status === ExecutionStatus.DISPATCHED,
        "dispatched execution before the outage",
      );
      await waitForOutboxRow(controlPlane, dispatched[0]!.id, (row) => row.published_at !== null);
      await controlPlane.stop();
      controlPlane = undefined;

      worker = await startWorker({ environment, projectId, name: "handshake-worker", handler });
      await new Promise<void>((resolve) => setTimeout(resolve, OUTAGE_OBSERVATION_MS));
      expect(handlerCalls).toBe(0);

      controlPlane = await environment.startControlPlane();
      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);
      const persisted = await controlPlane.executionRepository.listByJob(jobId);

      expect(handlerCalls).toBe(1);
      expect(persisted).toEqual([
        expect.objectContaining({
          id: dispatched[0]!.id,
          status: ExecutionStatus.SUCCEEDED,
          result: { started: true },
        }),
      ]);
    } finally {
      await worker?.shutdown();
      await controlPlane?.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
