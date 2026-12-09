import { randomUUID } from "node:crypto";
import type { InjectOptions, LightMyRequestResponse } from "fastify";
import type { ExecutionRequested, JsonValue } from "../../packages/protocol/src/index.js";
import {
  createWorker,
  RabbitMqWorkerTransport,
  type JobHandler,
  type Worker,
} from "../../packages/worker/src/index.js";
import {
  createTestBackends,
  type TestPostgres,
  type TestRabbitMq,
} from "../../packages/testing/src/index.js";
import { createControlPlane } from "../../apps/control-plane/src/composition/control-plane.js";
import {
  BackgroundProcessName,
  type ControlPlaneSettings,
} from "../../apps/control-plane/src/composition/control-plane-settings.js";
import type { LeaseReaper } from "../../apps/control-plane/src/executions/application/lease-reaper.js";
import type { RetryCoordinator } from "../../apps/control-plane/src/executions/application/retry-coordinator.js";
import type { Execution } from "../../apps/control-plane/src/executions/domain/execution.js";
import type { PostgresExecutionRepository } from "../../apps/control-plane/src/executions/infrastructure/postgres-execution-repository.js";
import type { Job } from "../../apps/control-plane/src/jobs/domain/job.js";
import type { PostgresJobRepository } from "../../apps/control-plane/src/jobs/infrastructure/postgres-job-repository.js";
import type { Database } from "../../apps/control-plane/src/shared/database/types.js";
import {
  executionRoutingKey,
  type RabbitMqMessageBus,
} from "../../apps/control-plane/src/shared/messaging/rabbitmq-message-bus.js";
import type { OutboxPublisher } from "../../apps/control-plane/src/shared/outbox/application/outbox-publisher.js";
import { EVENTS_OUTBOX_TABLE } from "../../apps/control-plane/src/shared/outbox/infrastructure/events-outbox-migration.js";
import type { PostgresOutboxRepository } from "../../apps/control-plane/src/shared/outbox/infrastructure/postgres-outbox-repository.js";

export const TEST_TIMEOUT_MS = 180_000;
export const ADMIN_TOKEN = "failure-admin-token-0123456789abcdef0123";
const POLL_INTERVAL_MS = 25;
const POLL_TIMEOUT_MS = 20_000;
const SERVICE_POLL_INTERVAL_MS = 25;
const TEST_LEASE_DURATION_MS = 300;
const OPERATIONAL_RETENTION_DAYS = 7;

export type ControlPlaneOptions = Readonly<{
  startOutboxPublisher?: boolean;
  startRetryCoordinator?: boolean;
  startLeaseReaper?: boolean;
  startSchedulerCoordinator?: boolean;
  leaseDurationMs?: number;
  productionPollIntervals?: boolean;
}>;

export type ControlPlaneHarness = Readonly<{
  api: (request: InjectOptions) => Promise<LightMyRequestResponse>;
  database: Database;
  messageBus: RabbitMqMessageBus;
  jobRepository: PostgresJobRepository;
  executionRepository: PostgresExecutionRepository;
  outboxRepository: PostgresOutboxRepository;
  outboxPublisher: OutboxPublisher;
  retryCoordinator: RetryCoordinator;
  leaseReaper: LeaseReaper;
  stop: () => Promise<void>;
}>;

export type FailureEnvironment = Readonly<{
  postgres: TestPostgres;
  rabbitMq: TestRabbitMq;
  startControlPlane: (options?: ControlPlaneOptions) => Promise<ControlPlaneHarness>;
  stop: () => Promise<void>;
}>;

type ProjectResponse = Readonly<{ id: string }>;
type JobResponse = Readonly<{ id: string; status: string }>;
type OutboxRow = Readonly<{
  published_at: Date | null;
  publish_attempts: number;
  payload: JsonValue;
}>;

export const waitFor = async <T>(
  action: () => Promise<T | undefined>,
  description: string,
  timeoutMs = POLL_TIMEOUT_MS,
): Promise<T> => {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    const result = await action();
    if (result !== undefined) {
      return result;
    }
    await new Promise<void>((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }

  throw new Error(`Timed out waiting for ${description}`);
};

const enabledProcesses = (options: ControlPlaneOptions) => [
  ...(options.startOutboxPublisher === false ? [] : [BackgroundProcessName.OUTBOX_PUBLISHER]),
  ...(options.startSchedulerCoordinator ? [BackgroundProcessName.DISPATCH_SCHEDULER] : []),
  ...(options.startRetryCoordinator ? [BackgroundProcessName.RETRY_COORDINATOR] : []),
  ...(options.startLeaseReaper ? [BackgroundProcessName.LEASE_REAPER] : []),
];

const startControlPlane = async (
  databaseUrl: string,
  rabbitMqUrl: string,
  options: ControlPlaneOptions = {},
): Promise<ControlPlaneHarness> => {
  const settings: ControlPlaneSettings = {
    databaseUrl,
    rabbitMqUrl,
    adminToken: ADMIN_TOKEN,
    metricsToken: undefined,
    workerKeySecret: undefined,
    previousWorkerKeySecret: undefined,
    retentionDays: OPERATIONAL_RETENTION_DAYS,
    jobRetentionDays: 0,
    dispatchRedeliverySeconds: 0,
    logLevel: "silent",
  };
  const controlPlane = await createControlPlane(settings, {
    leaseDurationMs: options.leaseDurationMs ?? TEST_LEASE_DURATION_MS,
    pollIntervalMs: options.productionPollIntervals ? undefined : SERVICE_POLL_INTERVAL_MS,
    messageBus: { confirmTimeoutMs: 1_000, reconnectDelayMs: 50 },
    backgroundProcesses: enabledProcesses(options),
  });
  const { app, database, messageBus, repositories, processes } = controlPlane;
  await app.ready();
  controlPlane.start();

  let stopped = false;
  return {
    api: (request) => app.inject({
      ...request,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}`, ...request.headers },
    }),
    database,
    messageBus,
    jobRepository: repositories.jobRepository,
    executionRepository: repositories.executionRepository,
    outboxRepository: repositories.outboxRepository,
    outboxPublisher: processes.outboxPublisher,
    retryCoordinator: processes.retryCoordinator,
    leaseReaper: processes.leaseReaper,
    stop: async () => {
      if (stopped) {
        return;
      }
      stopped = true;
      await controlPlane.close();
    },
  };
};

export const createFailureEnvironment = async (): Promise<FailureEnvironment> => {
  const { postgres, rabbitMq } = await createTestBackends();

  return {
    postgres,
    rabbitMq,
    startControlPlane: (options) => startControlPlane(
      postgres.connectionString,
      rabbitMq.connectionString,
      options,
    ),
    stop: async () => {
      await rabbitMq.stop();
      await postgres.stop();
    },
  };
};

export const createProjectAndQueue = async (
  controlPlane: ControlPlaneHarness,
  slug: string,
  maxAttempts = 3,
): Promise<string> => {
  const projectResponse = await controlPlane.api({
    method: "POST",
    url: "/api/v1/projects",
    payload: { slug },
  });
  if (projectResponse.statusCode !== 201) {
    throw new Error(`Project creation failed: ${projectResponse.body}`);
  }
  const projectId = projectResponse.json<ProjectResponse>().id;
  const queueResponse = await controlPlane.api({
    method: "POST",
    url: `/api/v1/projects/${projectId}/queues`,
    payload: {
      name: "default",
      concurrency: 10,
      maxAttempts,
      timeoutMs: 30_000,
      retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
      enabled: true,
    },
  });
  if (queueResponse.statusCode !== 201) {
    throw new Error(`Queue creation failed: ${queueResponse.body}`);
  }
  return projectId;
};

export const submitJob = async (
  controlPlane: ControlPlaneHarness,
  projectId: string,
  payload: JsonValue,
  timeoutMs?: number,
): Promise<string> => {
  const response = await controlPlane.api({
    method: "POST",
    url: `/api/v1/projects/${projectId}/jobs`,
    headers: { "idempotency-key": randomUUID() },
    payload: {
      type: "failure.run",
      queue: "default",
      payload,
      ...(timeoutMs === undefined ? {} : { options: { timeoutMs } }),
    },
  });
  if (response.statusCode !== 201) {
    throw new Error(`Job submission failed: ${response.body}`);
  }
  return response.json<JobResponse>().id;
};

export const startWorker = async (input: Readonly<{
  environment: FailureEnvironment;
  projectId: string;
  name: string;
  handler: JobHandler;
  heartbeatIntervalMs?: number;
  gracePeriodMs?: number;
}>): Promise<Worker> => {
  const worker = createWorker({
    projectId: input.projectId,
    name: input.name,
    queues: ["default"],
    transport: new RabbitMqWorkerTransport({
      url: input.environment.rabbitMq.connectionString,
      confirmTimeoutMs: 1_000,
    }),
    heartbeatIntervalMs: input.heartbeatIntervalMs ?? 50,
    gracePeriodMs: input.gracePeriodMs ?? 1_000,
    reportRetryDelaysMs: [50, 100, 200],
  });
  worker.handle("failure.run", input.handler);
  await worker.start();
  return worker;
};

export const waitForWorkerRegistration = (
  controlPlane: ControlPlaneHarness,
  projectId: string,
): Promise<string> => waitFor(async () => {
  const { rows } = await controlPlane.database.query<Readonly<{ id: string }>>(
    "SELECT id FROM workers_workers WHERE project_id = $1 ORDER BY registered_at DESC LIMIT 1",
    [projectId],
  );
  return rows[0]?.id;
}, "worker registration");

export const waitForJobStatus = (
  controlPlane: ControlPlaneHarness,
  projectId: string,
  jobId: string,
  status: Job["status"],
): Promise<Job> => waitFor(async () => {
  const job = await controlPlane.jobRepository.findById(projectId, jobId);
  return job?.status === status ? job : undefined;
}, `job ${jobId} status ${status}`);

export const waitForExecutions = (
  controlPlane: ControlPlaneHarness,
  jobId: string,
  predicate: (executions: readonly Execution[]) => boolean,
  description: string,
): Promise<readonly Execution[]> => waitFor(async () => {
  const executions = await controlPlane.executionRepository.listByJob(jobId);
  return predicate(executions) ? executions : undefined;
}, description);

export const waitForOutboxRow = (
  controlPlane: ControlPlaneHarness,
  executionId: string,
  predicate: (row: OutboxRow) => boolean,
): Promise<OutboxRow> => waitFor(async () => {
  const { rows } = await controlPlane.database.query<OutboxRow>(
    `SELECT published_at, publish_attempts, payload
    FROM ${EVENTS_OUTBOX_TABLE}
    WHERE aggregate_id = $1`,
    [executionId],
  );
  const row = rows[0];
  return row && predicate(row) ? row : undefined;
}, `outbox event for ${executionId}`);

export const publishExecutionRequest = async (
  controlPlane: ControlPlaneHarness,
  projectId: string,
  message: ExecutionRequested,
): Promise<void> => controlPlane.messageBus.publish(
  executionRoutingKey(projectId, message.payload.queue),
  message,
);
