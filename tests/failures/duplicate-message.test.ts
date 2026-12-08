import { describe, expect, it } from "vitest";
import { executionRequestedSchema } from "../../packages/protocol/src/index.js";
import { isDockerAvailable } from "../../packages/testing/src/index.js";
import { ExecutionStatus } from "../../apps/control-plane/src/executions/domain/execution-status.js";
import { JobStatus } from "../../apps/control-plane/src/jobs/domain/job-status.js";
import { MESSAGING_INBOX_TABLE } from "../../apps/control-plane/src/shared/inbox/messaging-inbox-migration.js";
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
  type ControlPlaneHarness,
} from "./failure-harness.js";

const describeDocker = isDockerAvailable() ? describe : describe.skip;

const countProcessedStarts = async (controlPlane: ControlPlaneHarness): Promise<number> => {
  const { rows } = await controlPlane.database.query<{ processed: string }>(
    `SELECT COUNT(*) AS processed
    FROM ${MESSAGING_INBOX_TABLE}
    WHERE message_type = 'execution.started' AND processed_at IS NOT NULL`,
  );

  return Number(rows[0]?.processed);
};

const publishCopiesUntilAnotherStartIsProcessed = async (
  controlPlane: ControlPlaneHarness,
  projectId: string,
  requested: Parameters<typeof publishExecutionRequest>[2],
): Promise<void> => {
  const expected = await countProcessedStarts(controlPlane) + 1;

  await waitFor(async () => {
    if (await countProcessedStarts(controlPlane) >= expected) {
      return true;
    }

    await publishExecutionRequest(controlPlane, projectId, requested);

    return undefined;
  }, `${expected} processed execution.started messages`);
};

describeDocker("duplicate execution delivery", () => {
  it("runs the handler once when copies of the request reach the owner, another worker and a finished execution", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane();
    let owner: Awaited<ReturnType<typeof startWorker>> | undefined;
    let otherWorker: Awaited<ReturnType<typeof startWorker>> | undefined;
    let releaseHandler: (() => void) | undefined;
    const handlerReleased = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    let ownerHandlerCalls = 0;
    let otherHandlerCalls = 0;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "duplicate-delivery");
      owner = await startWorker({
        environment,
        projectId,
        name: "duplicate-owner",
        handler: async () => {
          ownerHandlerCalls += 1;
          await handlerReleased;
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
      await waitFor(async () => ownerHandlerCalls === 1 ? true : undefined, "first handler call");
      const outbox = await waitForOutboxRow(
        controlPlane,
        executions[0]!.id,
        (row) => row.published_at !== null,
      );
      const requested = executionRequestedSchema.parse(outbox.payload);
      otherWorker = await startWorker({
        environment,
        projectId,
        name: "duplicate-other",
        handler: async () => {
          otherHandlerCalls += 1;
          return { sideEffect: "applied twice" };
        },
      });

      await publishCopiesUntilAnotherStartIsProcessed(controlPlane, projectId, requested);
      releaseHandler?.();
      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);

      await publishCopiesUntilAnotherStartIsProcessed(controlPlane, projectId, requested);
      await otherWorker.shutdown();
      await owner.shutdown();

      const persisted = await controlPlane.executionRepository.listByJob(jobId);
      expect(ownerHandlerCalls).toBe(1);
      expect(otherHandlerCalls).toBe(0);
      expect(persisted).toHaveLength(1);
      expect(persisted[0]).toMatchObject({
        id: executions[0]!.id,
        status: ExecutionStatus.SUCCEEDED,
        result: { sideEffect: "applied" },
      });
      await expect(controlPlane.jobRepository.findById(projectId, jobId)).resolves.toMatchObject({
        status: JobStatus.SUCCEEDED,
      });
    } finally {
      releaseHandler?.();
      await otherWorker?.shutdown();
      await owner?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
