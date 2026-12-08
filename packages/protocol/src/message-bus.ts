import type { MessageEnvelope } from "./types.js";

export type MessageAcknowledgement = Readonly<{
  ack: () => void;
  nack: () => void;
}>;

export type Subscription<TPayload = unknown> = Readonly<{
  queueName: string;
  routingKey: string;
  queueOptions?: Readonly<{
    durable: boolean;
    exclusive: boolean;
    autoDelete: boolean;
  }>;
  prefetch?: number;
  parsePayload: (payload: unknown) => TPayload;
  classifyError?: (error: unknown) => "discard" | "requeue";
  onMessage: (message: MessageEnvelope<TPayload, string>, acknowledgement: MessageAcknowledgement) => Promise<void>;
}>;

export type PublishOptions = Readonly<{
  expiresInMs?: number;
}>;

export interface MessageBus {
  publish<TPayload>(
    routingKey: string,
    message: MessageEnvelope<TPayload, string>,
    options?: PublishOptions,
  ): Promise<void>;
  subscribe<TPayload>(subscription: Subscription<TPayload>): Promise<() => Promise<void>>;
  close(): Promise<void>;
}
