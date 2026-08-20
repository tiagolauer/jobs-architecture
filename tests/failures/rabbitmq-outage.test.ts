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

describeDocker("RabbitMQ result-report outage recovery", () => {
  it("retains and retries the terminal report without reexecuting the handler", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane();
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
      const projectId = await createProjectAndQueue(controlPlane, "rabbitmq-result-outage");
      worker = await startWorker({
        environment,
        projectId,
        name: "result-outage-worker",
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
        "running execution before RabbitMQ outage",
      );

      await environment.rabbitMq.stopBroker();
      releaseHandler?.();
      await new Promise<void>((resolve) => setTimeout(resolve, 150));

      expect(handlerCalls).toBe(1);
      await expect(controlPlane.jobRepository.findById(projectId, jobId)).resolves.toMatchObject({
        status: JobStatus.RUNNING,
      });

      await environment.rabbitMq.startBroker();
      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);
      const executions = await controlPlane.executionRepository.listByJob(jobId);
      expect(executions).toEqual([
        expect.objectContaining({ status: ExecutionStatus.SUCCEEDED, result: { delivered: true } }),
      ]);
      expect(handlerCalls).toBe(1);
    } finally {
      releaseHandler?.();
      await worker?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
