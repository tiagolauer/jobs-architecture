export type DeadLetterDelivery = Readonly<{
  routingKey: string;
  messageType: string | undefined;
  reason: string | undefined;
  sourceQueue: string | undefined;
  deadLetteredAt: string | undefined;
  signature: string | undefined;
  content: Buffer;
}>;

export type DeadLetterHandler = (delivery: DeadLetterDelivery) => Promise<void>;
