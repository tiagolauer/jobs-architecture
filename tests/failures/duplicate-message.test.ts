import { describe, expect, it } from "vitest";
import { executionRequestedSchema } from "../../packages/protocol/src/index.js";
import { isDockerAvailable } from "../../packages/testing/src/index.js";
import { ExecutionStatus } from "../../apps/control-plane/src/executions/domain/execution-status.js";
import { JobStatus } from "../../apps/control-plane/src/jobs/domain/job-status.js";
import {
  createFailureEnvironment,
  createProjectAndQueue,
  publishExecutionRequest,
  startWorker,
  submitJob,
  TEST_TIMEOUT_MS,
  waitFor,
  waitForExecutions,
  waitForJobStatus,
  waitForOutboxRow,
  waitForWorkerRegistration,
} from "./failure-harness.js";

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("duplicate execution delivery", () => {
  it("allows duplicate side effects without duplicating or corrupting persisted state", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane();
    let worker: Awaited<ReturnType<typeof startWorker>> | undefined;
    let releaseHandlers: (() => void) | undefined;
    const handlersReleased = new Promise<void>((resolve) => {
      releaseHandlers = resolve;
    });
    let handlerCalls = 0;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "duplicate-delivery");
      worker = await startWorker({
        environment,
        projectId,
        name: "duplicate-worker",
        handler: async () => {
          handlerCalls += 1;
          await handlersReleased;
          return { sideEffect: "applied" };
        },
      });
      await waitForWorkerRegistration(controlPlane, projectId);
      const jobId = await submitJob(controlPlane, projectId, null);
      const executions = await waitForExecutions(
        controlPlane,
        jobId,
        (items) => items[0]?.status === ExecutionStatus.RUNNING,
        "first duplicate-delivery execution",
      );
      await waitFor(async () => handlerCalls === 1 ? true : undefined, "first handler call");
      const outbox = await waitForOutboxRow(
        controlPlane,
        executions[0]!.id,
        (row) => row.published_at !== null,
      );
      const requested = executionRequestedSchema.parse(outbox.payload);

      await publishExecutionRequest(controlPlane, projectId, requested);
      await waitFor(async () => handlerCalls === 2 ? true : undefined, "duplicate handler call");
      releaseHandlers?.();

      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);
      const persisted = await controlPlane.executionRepository.listByJob(jobId);
      expect(handlerCalls).toBe(2);
      expect(persisted).toHaveLength(1);
      expect(persisted[0]).toMatchObject({
        id: executions[0]!.id,
        status: ExecutionStatus.SUCCEEDED,
        result: { sideEffect: "applied" },
      });
    } finally {
      releaseHandlers?.();
      await worker?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
