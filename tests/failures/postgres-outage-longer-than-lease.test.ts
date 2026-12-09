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

const LEASE_DURATION_MS = 1_000;
const OUTAGE_LONGER_THAN_THE_LEASE_MS = 2_500;
const HEARTBEAT_THAT_NEVER_COMES_MS = 600_000;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("PostgreSQL outage longer than the lease", () => {
  it("abandons the execution, runs the job again and keeps the late report from overwriting it", async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane({
      leaseDurationMs: LEASE_DURATION_MS,
      startRetryCoordinator: true,
    });
    let worker: Awaited<ReturnType<typeof startWorker>> | undefined;
    let releaseFirstRun: (() => void) | undefined;
    let signalFirstRunStarted: (() => void) | undefined;
    const firstRunStarted = new Promise<void>((resolve) => {
      signalFirstRunStarted = resolve;
    });
    const firstRunReleased = new Promise<void>((resolve) => {
      releaseFirstRun = resolve;
    });
    let handlerCalls = 0;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "postgres-outage-longer-than-lease");
      worker = await startWorker({
        environment,
        projectId,
        name: "outlived-lease-worker",
        heartbeatIntervalMs: HEARTBEAT_THAT_NEVER_COMES_MS,
        handler: async () => {
          handlerCalls += 1;

          if (handlerCalls === 1) {
            signalFirstRunStarted?.();
            await firstRunReleased;
          }

          return { run: handlerCalls };
        },
      });
      await waitForWorkerRegistration(controlPlane, projectId);
      const jobId = await submitJob(controlPlane, projectId, null);
      await firstRunStarted;
      await waitForExecutions(
        controlPlane,
        jobId,
        (executions) => executions[0]?.status === ExecutionStatus.RUNNING,
        "the first execution to be running",
      );

      await environment.postgres.interruptConnections();
      await new Promise<void>((resolve) => setTimeout(resolve, OUTAGE_LONGER_THAN_THE_LEASE_MS));
      await environment.postgres.restoreConnections();
      const reaped = await controlPlane.leaseReaper.runOnce();
      releaseFirstRun?.();

      await waitForJobStatus(controlPlane, projectId, jobId, JobStatus.SUCCEEDED);
      const executions = await waitForExecutions(
        controlPlane,
        jobId,
        (all) => all.length === 2 && all.every(({ status }) => status !== ExecutionStatus.RUNNING),
        "both executions to finish",
      );
      const [first, second] = [...executions].sort((left, right) => left.attempt - right.attempt);

      expect(reaped).toBe(1);
      expect(handlerCalls).toBe(2);
      expect(first).toMatchObject({ attempt: 1, status: ExecutionStatus.ABANDONED });
      expect(second).toMatchObject({ attempt: 2, status: ExecutionStatus.SUCCEEDED, result: { run: 2 } });
      expect(second?.fencingToken).toBeGreaterThan(first?.fencingToken ?? Number.POSITIVE_INFINITY);
    } finally {
      releaseFirstRun?.();
      await environment.postgres.restoreConnections();
      await worker?.shutdown();
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
