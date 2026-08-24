import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import {
  executionRequestedPayloadSchema,
  type ExecutionRequestedPayload,
  type ExecutionStartedMessage,
} from "../../packages/protocol/src/index.js";
import {
  executionEventRoutingKey,
  executionRoutingKey,
  RabbitMqWorkerTransport,
} from "../../packages/worker/src/index.js";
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
const LOCAL_TIMEOUT_MS = 100;
const LEASE_DURATION_MS = 2_000;

describeDocker("worker crash recovery", () => {
  it("uses lease expiry after a crashed worker cannot run its local timeout", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane({ leaseDurationMs: LEASE_DURATION_MS });
    const crashedTransport = new RabbitMqWorkerTransport({
      url: environment.rabbitMq.connectionString,
      confirmTimeoutMs: 1_000,
    });
    let replacement: Awaited<ReturnType<typeof startWorker>> | undefined;
    let unsubscribe: (() => Promise<void>) | undefined;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "worker-crash");
      await crashedTransport.connect();
      let signalAccepted: (() => void) | undefined;
      const accepted = new Promise<void>((resolve) => {
        signalAccepted = resolve;
      });
      unsubscribe = await crashedTransport.subscribe<ExecutionRequestedPayload>({
        queueName: `worker.${projectId}.recovery-worker.default`,
        routingKey: executionRoutingKey(projectId, "default"),
        parsePayload: (payload) => executionRequestedPayloadSchema.parse(payload),
        onMessage: async (message, acknowledgement) => {
          const startedAt = new Date().toISOString();
          const started: ExecutionStartedMessage = {
            messageId: randomUUID(),
            messageType: "execution.started",
            version: 1,
            occurredAt: startedAt,
            correlationId: message.payload.jobId,
            payload: {
              executionId: message.payload.executionId,
              jobId: message.payload.jobId,
              workerId: "wrk_crashed",
              startedAt,
            },
          };
          await crashedTransport.publish(
            executionEventRoutingKey(projectId, started.messageType),
            started,
          );
          acknowledgement.ack();
          signalAccepted?.();
        },
      });

      const jobId = await submitJob(controlPlane, projectId, null, LOCAL_TIMEOUT_MS);
      await accepted;
      await unsubscribe();
      unsubscribe = undefined;
      await crashedTransport.close();
      const running = await waitForExecutions(
        controlPlane,
        jobId,
        (executions) => executions[0]?.status === ExecutionStatus.RUNNING,
        "execution owned by crashed worker",
      );
      await waitFor(
        async () => Date.parse(running[0]!.startedAt!) + LOCAL_TIMEOUT_MS <= Date.now()
          ? true
          : undefined,
        "local timeout deadline after worker crash",
      );
      const afterLocalTimeout = await controlPlane.executionRepository.listByJob(jobId);
      expect(afterLocalTimeout).toEqual([
        expect.objectContaining({
          attempt: 1,
          status: ExecutionStatus.RUNNING,
        }),
      ]);
      expect(Date.parse(afterLocalTimeout[0]!.leaseExpiresAt!)).toBeGreaterThan(Date.now());

      await waitFor(
        async () => Date.parse(running[0]!.leaseExpiresAt!) <= Date.now() ? true : undefined,
        "expired crashed-worker lease",
      );

      await expect(controlPlane.leaseReaper.runOnce()).resolves.toBe(1);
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
      await unsubscribe?.();
      await crashedTransport.close();
      await replacement?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
