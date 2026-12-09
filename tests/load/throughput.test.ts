import { describe, expect, it } from "vitest";
import { isDockerAvailable } from "../../packages/testing/src/index.js";
import { EXECUTIONS_TABLE } from "../../apps/control-plane/src/executions/infrastructure/executions-migration.js";
import { JOBS_TABLE } from "../../apps/control-plane/src/jobs/infrastructure/jobs-migration.js";
import { QUEUES_TABLE } from "../../apps/control-plane/src/queues/infrastructure/queues-migration.js";
import {
  createFailureEnvironment,
  createProjectAndQueue,
  startWorker,
  submitJob,
  TEST_TIMEOUT_MS,
  waitFor,
  waitForWorkerRegistration,
} from "../failures/failure-harness.js";

const JOB_COUNT = 300;
const WORKER_COUNT = 2;
const QUEUE_CONCURRENCY = 20;
const SUBMISSION_BATCH_SIZE = 25;
const COMPLETION_TIMEOUT_MS = 120_000;
const MILLISECONDS_PER_SECOND = 1_000;
const RESULT_MARKER = "LOAD_RESULT";
const describeDocker = isDockerAvailable() ? describe : describe.skip;

type ExecutionTimingRow = Readonly<{
  id: string;
  created_at: Date;
  started_at: Date;
}>;

const percentile = (sortedValues: readonly number[], fraction: number): number =>
  sortedValues[Math.min(sortedValues.length - 1, Math.floor(sortedValues.length * fraction))] ?? Number.NaN;

const summarize = (values: readonly number[]) => {
  const sorted = [...values].sort((left, right) => left - right);

  return { p50: percentile(sorted, 0.5), p95: percentile(sorted, 0.95), p99: percentile(sorted, 0.99), max: sorted.at(-1) };
};

describeDocker("throughput and start handshake latency", () => {
  it(`finishes ${JOB_COUNT} jobs once each and reports how long starts took`, async () => {
    const environment = await createFailureEnvironment();
    const controlPlane = await environment.startControlPlane({
      startSchedulerCoordinator: true,
      leaseDurationMs: COMPLETION_TIMEOUT_MS,
      productionPollIntervals: true,
    });
    const workers: Array<Awaited<ReturnType<typeof startWorker>>> = [];
    const handlerEnteredAt = new Map<string, number>();
    let handlerCalls = 0;

    try {
      const projectId = await createProjectAndQueue(controlPlane, "load");
      const { rows: queues } = await controlPlane.database.query<{ id: string }>(
        `SELECT id FROM ${QUEUES_TABLE} WHERE project_id = $1`,
        [projectId],
      );
      const resized = await controlPlane.api({
        method: "PATCH",
        url: `/api/v1/projects/${projectId}/queues/${queues[0]?.id}`,
        payload: { concurrency: QUEUE_CONCURRENCY },
      });
      expect(resized.statusCode).toBe(200);

      for (let index = 0; index < WORKER_COUNT; index += 1) {
        workers.push(await startWorker({
          environment,
          projectId,
          name: `load-worker-${index}`,
          handler: async (_payload, context) => {
            handlerEnteredAt.set(context.executionId, Date.now());
            handlerCalls += 1;
            return null;
          },
        }));
      }
      await waitForWorkerRegistration(controlPlane, projectId);

      const startedAt = performance.now();
      for (let submitted = 0; submitted < JOB_COUNT; submitted += SUBMISSION_BATCH_SIZE) {
        await Promise.all(Array.from(
          { length: Math.min(SUBMISSION_BATCH_SIZE, JOB_COUNT - submitted) },
          (_, offset) => submitJob(controlPlane, projectId, { index: submitted + offset }),
        ));
      }
      const submittedAt = performance.now();
      await waitFor(async () => {
        const { rows } = await controlPlane.database.query<{ succeeded: string }>(
          `SELECT count(*) AS succeeded FROM ${JOBS_TABLE} WHERE project_id = $1 AND status = 'succeeded'`,
          [projectId],
        );

        return Number(rows[0]?.succeeded) === JOB_COUNT ? true : undefined;
      }, `${JOB_COUNT} succeeded jobs`, COMPLETION_TIMEOUT_MS);
      const finishedAt = performance.now();

      const { rows: timings } = await controlPlane.database.query<ExecutionTimingRow>(
        `SELECT executions.id, executions.created_at, executions.started_at
        FROM ${EXECUTIONS_TABLE} AS executions
        JOIN ${JOBS_TABLE} AS jobs ON jobs.id = executions.job_id
        WHERE jobs.project_id = $1`,
        [projectId],
      );
      const handshakeMs = timings.map((row) => (handlerEnteredAt.get(row.id) ?? Number.NaN) - row.started_at.getTime());
      const dispatchToStartMs = timings.map((row) => row.started_at.getTime() - row.created_at.getTime());
      const elapsedSeconds = (finishedAt - startedAt) / MILLISECONDS_PER_SECOND;
      const result = {
        jobs: JOB_COUNT,
        workers: WORKER_COUNT,
        queueConcurrency: QUEUE_CONCURRENCY,
        submissionSeconds: Number(((submittedAt - startedAt) / MILLISECONDS_PER_SECOND).toFixed(2)),
        elapsedSeconds: Number(elapsedSeconds.toFixed(2)),
        jobsPerSecond: Number((JOB_COUNT / elapsedSeconds).toFixed(1)),
        startHandshakeMs: summarize(handshakeMs),
        dispatchToStartMs: summarize(dispatchToStartMs),
      };

      console.info(`${RESULT_MARKER} ${JSON.stringify(result)}`);

      expect(timings).toHaveLength(JOB_COUNT);
      expect(handlerCalls).toBe(JOB_COUNT);
      expect(handshakeMs.every((value) => Number.isFinite(value) && value >= 0)).toBe(true);
    } finally {
      await Promise.allSettled(workers.map((worker) => worker.shutdown()));
      await controlPlane.stop();
      await environment.stop();
    }
  }, TEST_TIMEOUT_MS);
});
