export const NotificationChannel = {
  OUTBOX_PENDING: "runner_outbox_pending",
  DISPATCH_CAPACITY: "runner_dispatch_capacity",
} as const;

export type NotificationChannel = (typeof NotificationChannel)[keyof typeof NotificationChannel];

export const NOTIFICATION_CHANNELS: readonly NotificationChannel[] = Object.values(NotificationChannel);
