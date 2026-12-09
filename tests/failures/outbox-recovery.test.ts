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
} from "./failure-harness.js";

const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("outbox broker recovery", () => {
  it("keeps dispatch pending while RabbitMQ is down and completes it after recovery", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane({ startOutboxPublisher: false });
    let warmWorker: Awaited<ReturnType<typeof startWorker>> | undefined;
    let recoveredWorker: Awaited<ReturnType<typeof startWorker>> | undefined;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "outbox-recovery");
      warmWorker = await startWorker({
        environment,
        projectId,
        name: "outbox-worker",
        handler: async (payload) => payload,
      });
      await waitForWorkerRegistration(controlPlane, projectId);
      await warmWorker.shutdown();
      warmWorker = undefined;

      await environment.rabbitMq.stopBroker();
      const jobId = await submitJob(controlPlane, projectId, { persisted: true });
      const executions = await waitForExecutions(
        controlPlane,
        jobId,
        (items) => items[0]?.status === ExecutionStatus.DISPATCHED,
        "persisted execution while broker is down",
      );
      await expect(controlPlane.outboxPublisher.publishBatch()).resolves.toMatchObject({
        failed: 1,
        published: 0,
      });
      await expect(controlPlane.jobRepository.findById(projectId, jobId)).resolves.toMatchObject({
        status: JobStatus.QUEUED,
      });
      await waitForOutboxRow(
        controlPlane,
        executions[0]!.id,
        (row) => row.published_at === null && row.publish_attempts >= 1,
      );

      await environment.rabbitMq.startBroker();
      controlPlane.outboxPublisher.start();
      recoveredWorker = await startWorker({
        environment,
        projectId,
        name: "outbox-worker",
        handler: async (payload) => payload,
      });
      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);
      await waitForOutboxRow(
        controlPlane,
        executions[0]!.id,
        (row) => row.published_at !== null && row.publish_attempts >= 1,
      );
      await expect(controlPlane.executionRepository.listByJob(jobId)).resolves.toEqual([
        expect.objectContaining({
          status: ExecutionStatus.SUCCEEDED,
          result: { persisted: true },
        }),
      ]);
    } finally {
      await warmWorker?.shutdown();
      await recoveredWorker?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
