import type { Environment } from "../shared/config/environment.js";
import type { RabbitMqConfig } from "../shared/messaging/rabbitmq-message-bus.js";

export type ControlPlaneSettings = Omit<Environment, "port" | "shutdownTimeoutMs">;

export const BackgroundProcessName = {
  OUTBOX_PUBLISHER: "outbox-publisher",
  DISPATCH_SCHEDULER: "dispatch-scheduler",
  RECURRING_SCHEDULES: "recurring-schedules",
  RETRY_COORDINATOR: "retry-coordinator",
  LEASE_REAPER: "lease-reaper",
  DISPATCH_REDELIVERY: "dispatch-redelivery",
  RETENTION_SWEEPER: "retention-sweeper",
} as const;

export type BackgroundProcessName = (typeof BackgroundProcessName)[keyof typeof BackgroundProcessName];

export const ALL_BACKGROUND_PROCESSES: readonly BackgroundProcessName[] = Object.values(BackgroundProcessName);

export type ControlPlaneTuning = Readonly<{
  leaseDurationMs?: number;
  pollIntervalMs?: number;
  messageBus?: Omit<RabbitMqConfig, "url" | "signBody">;
  backgroundProcesses?: readonly BackgroundProcessName[];
}>;
