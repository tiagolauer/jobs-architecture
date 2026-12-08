export const DEAD_LETTER_EXCHANGE = "runner.dead-letter";
export const DEAD_LETTER_QUEUE = "runner.dead-letter";

export const DeadLetterReason = {
  INVALID_MESSAGE: "invalid_message",
  REJECTED_BY_CONSUMER: "rejected_by_consumer",
  UNAUTHENTICATED: "unauthenticated",
} as const;

export type DeadLetterReason = (typeof DeadLetterReason)[keyof typeof DeadLetterReason];

export const DeadLetterHeader = {
  REASON: "x-dead-letter-reason",
  SOURCE_QUEUE: "x-dead-letter-source-queue",
  DEAD_LETTERED_AT: "x-dead-lettered-at",
} as const;

export type DeadLetterHeaders = Readonly<Record<(typeof DeadLetterHeader)[keyof typeof DeadLetterHeader], string>>;

export const createDeadLetterHeaders = (
  reason: DeadLetterReason,
  sourceQueue: string,
  deadLetteredAt: Date,
): DeadLetterHeaders => ({
  [DeadLetterHeader.REASON]: reason,
  [DeadLetterHeader.SOURCE_QUEUE]: sourceQueue,
  [DeadLetterHeader.DEAD_LETTERED_AT]: deadLetteredAt.toISOString(),
});
