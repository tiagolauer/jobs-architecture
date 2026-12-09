import { DispatchRedelivery } from "../executions/application/dispatch-redelivery.js";
import type { ExecutionOutcome } from "../executions/domain/execution-outcome.js";
import { LeaseReaper } from "../executions/application/lease-reaper.js";
import { RetryCoordinator } from "../executions/application/retry-coordinator.js";
import { ScheduleCoordinator } from "../schedules/application/schedule-coordinator.js";
import { SchedulerCoordinator } from "../scheduling/application/scheduler-coordinator.js";
import type { Database } from "../shared/database/types.js";
import { deleteProcessedInboxMessagesBefore } from "../shared/inbox/inbox-retention.js";
import type { RabbitMqMessageBus } from "../shared/messaging/rabbitmq-message-bus.js";
import { OutboxPublisher } from "../shared/outbox/application/outbox-publisher.js";
import { RetentionSweeper, type RetentionTarget } from "../shared/retention/application/retention-sweeper.js";
import { BackgroundProcessName, type ControlPlaneSettings } from "./control-plane-settings.js";
import type { ControlPlaneRepositories } from "./repositories.js";

export type BackgroundProcess = Readonly<{
  start: () => void;
  stop: () => Promise<void>;
}>;

export type ControlPlaneProcesses = Readonly<{
  outboxPublisher: OutboxPublisher;
  dispatchScheduler: SchedulerCoordinator;
  recurringSchedules: ScheduleCoordinator;
  retryCoordinator: RetryCoordinator;
  leaseReaper: LeaseReaper;
  dispatchRedelivery: DispatchRedelivery | undefined;
  retentionSweeper: RetentionSweeper | undefined;
}>;

export type BackgroundProcessDependencies = Readonly<{
  database: Database;
  messageBus: RabbitMqMessageBus;
  repositories: ControlPlaneRepositories;
  settings: ControlPlaneSettings;
  pollIntervalMs: number | undefined;
  onExecutionFinished: (outcome: ExecutionOutcome) => void;
}>;

const MILLISECONDS_PER_DAY = 86_400_000;
const MILLISECONDS_PER_SECOND = 1_000;

const createRetentionTargets = (
  database: Database,
  repositories: ControlPlaneRepositories,
  { retentionDays, jobRetentionDays }: ControlPlaneSettings,
): readonly RetentionTarget[] => {
  const operationalRetentionMs = retentionDays * MILLISECONDS_PER_DAY;
  const operationalTargets: readonly RetentionTarget[] = retentionDays > 0
    ? [
      {
        name: "outbox",
        retentionMs: operationalRetentionMs,
        deleteExpired: (cutoff, limit) => repositories.outboxRepository.deletePublishedBefore(cutoff, limit),
      },
      {
        name: "inbox",
        retentionMs: operationalRetentionMs,
        deleteExpired: (cutoff, limit) => deleteProcessedInboxMessagesBefore(database, cutoff, limit),
      },
      {
        name: "job_events",
        retentionMs: operationalRetentionMs,
        deleteExpired: (cutoff, limit) => repositories.jobEventRepository.deleteForFinishedJobsBefore(cutoff, limit),
      },
      {
        name: "dead_letters",
        retentionMs: operationalRetentionMs,
        deleteExpired: (cutoff, limit) => repositories.deadLetterRepository.deleteReceivedBefore(cutoff, limit),
      },
    ]
    : [];
  const jobTargets: readonly RetentionTarget[] = jobRetentionDays > 0
    ? [
      {
        name: "jobs",
        retentionMs: jobRetentionDays * MILLISECONDS_PER_DAY,
        deleteExpired: (cutoff, limit) => repositories.jobRepository.deleteFinishedBefore(cutoff, limit),
      },
    ]
    : [];

  return [...operationalTargets, ...jobTargets];
};

export const createBackgroundProcesses = ({
  database,
  messageBus,
  repositories,
  settings,
  pollIntervalMs,
  onExecutionFinished,
}: BackgroundProcessDependencies): ControlPlaneProcesses => {
  const {
    jobRepository,
    jobEventRepository,
    executionRepository,
    queueLookup,
    outboxRepository,
    outboxService,
    scheduleRepository,
  } = repositories;
  const dispatchRedeliveryIntervalMs = settings.dispatchRedeliverySeconds * MILLISECONDS_PER_SECOND;
  const dispatchDependencies = {
    jobRepository,
    queueLookup,
    executionRepository,
    jobEventRepository,
    outboxRepository,
    outboxService,
    pollIntervalMs,
  } as const;
  const retentionTargets = createRetentionTargets(database, repositories, settings);

  return {
    outboxPublisher: new OutboxPublisher(outboxRepository, messageBus, {
      pollIntervalMs,
      ...(dispatchRedeliveryIntervalMs > 0 ? { executionRequestTtlMs: dispatchRedeliveryIntervalMs } : {}),
    }),
    dispatchScheduler: new SchedulerCoordinator(dispatchDependencies),
    recurringSchedules: new ScheduleCoordinator({ scheduleRepository, jobRepository, queueLookup, pollIntervalMs }),
    retryCoordinator: new RetryCoordinator(dispatchDependencies),
    leaseReaper: new LeaseReaper({
      executionRepository,
      jobRepository,
      jobEventRepository,
      queueLookup,
      outboxService,
      pollIntervalMs,
      onExecutionFinished,
    }),
    dispatchRedelivery: dispatchRedeliveryIntervalMs > 0
      ? new DispatchRedelivery({ ...dispatchDependencies, redeliveryIntervalMs: dispatchRedeliveryIntervalMs })
      : undefined,
    retentionSweeper: retentionTargets.length > 0 ? new RetentionSweeper({ targets: retentionTargets }) : undefined,
  };
};

export const inStartOrder = (
  processes: ControlPlaneProcesses,
): ReadonlyArray<readonly [BackgroundProcessName, BackgroundProcess | undefined]> => [
  [BackgroundProcessName.OUTBOX_PUBLISHER, processes.outboxPublisher],
  [BackgroundProcessName.DISPATCH_SCHEDULER, processes.dispatchScheduler],
  [BackgroundProcessName.RECURRING_SCHEDULES, processes.recurringSchedules],
  [BackgroundProcessName.RETRY_COORDINATOR, processes.retryCoordinator],
  [BackgroundProcessName.LEASE_REAPER, processes.leaseReaper],
  [BackgroundProcessName.DISPATCH_REDELIVERY, processes.dispatchRedelivery],
  [BackgroundProcessName.RETENTION_SWEEPER, processes.retentionSweeper],
];
