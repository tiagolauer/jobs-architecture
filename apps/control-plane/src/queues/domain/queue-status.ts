export const QueueStatus = {
  ACTIVE: "ACTIVE",
  PAUSED: "PAUSED",
} as const;

export type QueueStatus = (typeof QueueStatus)[keyof typeof QueueStatus];
