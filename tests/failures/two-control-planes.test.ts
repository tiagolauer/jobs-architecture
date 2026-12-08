import { describe, expect, it } from "vitest";
import { isDockerAvailable } from "../../packages/testing/src/index.js";
import { EXECUTIONS_TABLE } from "../../apps/control-plane/src/executions/infrastructure/executions-migration.js";
import { JobStatus } from "../../apps/control-plane/src/jobs/domain/job-status.js";
import { EVENTS_OUTBOX_TABLE } from "../../apps/control-plane/src/shared/outbox/infrastructure/events-outbox-migration.js";
import {
  createFailureEnvironment,
  createProjectAndQueue,
  startWorker,
  submitJob,
  TEST_TIMEOUT_MS,
  waitFor,
  waitForJobStatus,
  waitForWorkerRegistration,
  type ControlPlaneOptions,
} from "./failure-harness.js";

const JOB_COUNT = 40;
const HANDLER_WORK_MS = 5;
const CONTROL_PLANE_OPTIONS: ControlPlaneOptions = {
  startSchedulerCoordinator: true,
  startRetryCoordinator: true,
  startLeaseReaper: true,
  leaseDurationMs: 60_000,
};
const describeDocker = isDockerAvailable() ? describe : describe.skip;

describeDocker("two control planes on one database and broker", () => {
  it("runs every job exactly once while both instances dispatch, publish and consume", async () => {
    const environment = await createFailureEnvironment();
    const first = await environment.startControlPlane(CONTROL_PLANE_OPTIONS);
    const second = await environment.startControlPlane(CONTROL_PLANE_OPTIONS);
    const workers: Array<Awaited<ReturnType<typeof startWorker>>> = [];
    const handlerCallsByJob = new Map<string, number>();

    try {
      const projectId = await createProjectAndQueue(first, "two-control-planes");

      for (const name of ["shared-worker-a", "shared-worker-b"]) {
        workers.push(await startWorker({
          environment,
          projectId,
          name,
          handler: async (_payload, context) => {
            handlerCallsByJob.set(context.jobId, (handlerCallsByJob.get(context.jobId) ?? 0) + 1);
            await new Promise<void>((resolve) => setTimeout(resolve, HANDLER_WORK_MS));
            return null;
          },
        }));
      }
      await waitForWorkerRegistration(second, projectId);

      const jobIds: string[] = [];
      for (let index = 0; index < JOB_COUNT; index += 1) {
        jobIds.push(await submitJob(index % 2 === 0 ? first : second, projectId, { index }));
      }
      for (const [index, jobId] of jobIds.entries()) {
        await waitForJobStatus(index % 2 === 0 ? second : first, projectId, jobId, JobStatus.SUCCEEDED);
      }
      await waitFor(async () => {
        const { rows } = await first.database.query<{ pending: string }>(
          `SELECT count(*) AS pending FROM ${EVENTS_OUTBOX_TABLE} WHERE published_at IS NULL`,
        );

        return Number(rows[0]?.pending) === 0 ? true : undefined;
      }, "an empty outbox");

      const { rows: repeatedExecutions } = await first.database.query(
        `SELECT job_id FROM ${EXECUTIONS_TABLE} GROUP BY job_id HAVING count(*) > 1`,
      );
      expect(handlerCallsByJob.size).toBe(JOB_COUNT);
      expect([...handlerCallsByJob.values()].filter((calls) => calls !== 1)).toEqual([]);
      expect(repeatedExecutions).toEqual([]);
    } finally {
      await Promise.allSettled(workers.map((worker) => worker.shutdown()));
      await second.stop();
      await first.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
