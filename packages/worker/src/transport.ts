import { connect, type ChannelModel, type ConfirmChannel, type ConsumeMessage } from "amqplib";
import {
  createDeadLetterHeaders,
  DEAD_LETTER_EXCHANGE,
  DEAD_LETTER_QUEUE,
  DeadLetterReason,
  SIGNATURE_HEADER,
  signMessageBody,
  unknownMessageEnvelopeSchema,
  verifyAnySignature,
  type MessageAcknowledgement,
  type MessageBus,
  type MessageEnvelope,
  type PublishOptions,
  type Subscription,
} from "@jobs-architecture/protocol";

export const EXECUTIONS_EXCHANGE = "runner.executions";
const EXCHANGE_TYPE = "topic";
const DEAD_LETTER_EXCHANGE_TYPE = "fanout";
const DEFAULT_CONFIRM_TIMEOUT_MS = 10_000;
const CONNECTION_CLOSE_TIMEOUT_MS = 5_000;
const DEFAULT_RECONNECT_DELAY_MS = 500;
const UNLIMITED_PREFETCH = 0;

export type RabbitMqWorkerTransportConfig = Readonly<{
  url: string;
  workerKey?: string;
  confirmTimeoutMs?: number;
  reconnectDelayMs?: number;
}>;

export interface WorkerTransport extends MessageBus {
  connect(): Promise<void>;
}

type RabbitMqConnection = {
  readonly connection: ChannelModel;
  readonly channel: ConfirmChannel;
  readonly closed: Promise<Error>;
  fail: (error: Error) => void;
  failure?: Error;
  closing?: Promise<void>;
};

type StoredSubscription = Subscription<unknown>;

type ActiveSubscription = Readonly<{
  connection: RabbitMqConnection;
  consumerTag: string;
}>;

const readSignature = (delivery: ConsumeMessage): string | undefined => {
  const value: unknown = delivery.properties.headers?.[SIGNATURE_HEADER];

  return typeof value === "string" ? value : undefined;
};

export const executionRoutingKey = (projectId: string, queueName: string): string =>
  `project.${projectId}.queue.${queueName}`;

export const executionEventRoutingKey = (projectId: string, eventType: string): string =>
  `project.${projectId}.${eventType}`;

export const executionCancellationRoutingKey = (projectId: string, workerId: string): string =>
  `project.${projectId}.worker.${workerId}.execution.cancel.requested`;

export const workerDrainRoutingKey = (projectId: string, workerId: string): string =>
  `project.${projectId}.worker.${workerId}.drain`;

export const workerRegistrationRoutingKey = (projectId: string): string => `project.${projectId}.worker.registered`;

export const workerHeartbeatRoutingKey = (projectId: string): string => `project.${projectId}.worker.heartbeat`;

export class RabbitMqWorkerTransport implements WorkerTransport {
  private readonly subscriptions = new Map<number, StoredSubscription>();
  private readonly activeSubscriptions = new Map<number, ActiveSubscription>();
  private activeConnection: RabbitMqConnection | undefined;
  private connecting: Promise<RabbitMqConnection> | undefined;
  private reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  private nextSubscriptionId = 1;
  private generation = 0;

  constructor(private readonly config: RabbitMqWorkerTransportConfig) {}

  async connect(): Promise<void> {
    await this.requireConnection();
  }

  async publish<TPayload>(
    routingKey: string,
    message: MessageEnvelope<TPayload, string>,
    options?: PublishOptions,
  ): Promise<void> {
    const activeConnection = await this.requireConnection();

    try {
      const body = Buffer.from(JSON.stringify(message));
      const { workerKey } = this.config;

      activeConnection.channel.publish(EXECUTIONS_EXCHANGE, routingKey, body, {
        contentType: "application/json",
        persistent: true,
        type: message.messageType,
        ...(workerKey === undefined ? {} : { headers: { [SIGNATURE_HEADER]: signMessageBody(workerKey, body) } }),
        ...(options?.expiresInMs === undefined ? {} : { expiration: String(options.expiresInMs) }),
      });
      await this.waitForConfirms(activeConnection);
    } catch (error) {
      const publishError = error instanceof Error ? error : new Error(String(error));
      activeConnection.fail(publishError);
      await this.closeConnection(activeConnection);
      throw publishError;
    }
  }

  async subscribe<TPayload>(subscription: Subscription<TPayload>): Promise<() => Promise<void>> {
    const id = this.nextSubscriptionId;
    this.nextSubscriptionId += 1;
    const stored: StoredSubscription = {
      ...subscription,
      parsePayload: (payload) => subscription.parsePayload(payload),
      onMessage: async (message, acknowledgement) => subscription.onMessage(
        message as MessageEnvelope<TPayload, string>,
        acknowledgement,
      ),
    };
    this.subscriptions.set(id, stored);

    try {
      await this.activateSubscription(id, stored, await this.requireConnection());
    } catch (error) {
      this.subscriptions.delete(id);
      throw error;
    }

    return async () => {
      this.subscriptions.delete(id);
      const active = this.activeSubscriptions.get(id);
      this.activeSubscriptions.delete(id);

      if (active && !active.connection.failure) {
        await active.connection.channel.cancel(active.consumerTag);
      }
    };
  }

  async close(): Promise<void> {
    this.generation += 1;
    this.subscriptions.clear();
    this.activeSubscriptions.clear();
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = undefined;
    }
    const activeConnection = this.activeConnection;
    this.activeConnection = undefined;

    if (activeConnection) {
      activeConnection.fail(new Error("RabbitMQ transport closed"));
      await this.closeConnection(activeConnection);
    }
  }

  private async requireConnection(): Promise<RabbitMqConnection> {
    if (this.activeConnection && !this.activeConnection.failure) {
      return this.activeConnection;
    }

    if (this.connecting) {
      return this.connecting;
    }

    if (!this.config.url) {
      throw new Error("RABBITMQ_URL is required");
    }

    const generation = this.generation;
    const connecting = this.openConnection(generation);
    this.connecting = connecting;

    try {
      return await connecting;
    } finally {
      if (this.connecting === connecting) {
        this.connecting = undefined;
      }
    }
  }

  private async openConnection(generation: number): Promise<RabbitMqConnection> {
    const connection = await connect(this.config.url);

    try {
      const channel = await connection.createConfirmChannel();
      await channel.assertExchange(EXECUTIONS_EXCHANGE, EXCHANGE_TYPE, { durable: true });
      await channel.assertExchange(DEAD_LETTER_EXCHANGE, DEAD_LETTER_EXCHANGE_TYPE, { durable: true });
      await channel.assertQueue(DEAD_LETTER_QUEUE, { durable: true });
      await channel.bindQueue(DEAD_LETTER_QUEUE, DEAD_LETTER_EXCHANGE, "");
      let closeTransport: ((error: Error) => void) | undefined;
      const closed = new Promise<Error>((resolve) => {
        closeTransport = resolve;
      });
      const activeConnection: RabbitMqConnection = {
        connection,
        channel,
        closed,
        fail: (error) => {
          if (activeConnection.failure) {
            return;
          }
          activeConnection.failure = error;
          if (this.activeConnection === activeConnection) {
            this.activeConnection = undefined;
          }
          for (const [id, active] of this.activeSubscriptions) {
            if (active.connection === activeConnection) {
              this.activeSubscriptions.delete(id);
            }
          }
          closeTransport?.(error);
          this.scheduleReconnect();
        },
      };
      connection.once("error", activeConnection.fail);
      connection.once("close", () => activeConnection.fail(new Error("RabbitMQ connection closed")));
      channel.once("error", activeConnection.fail);
      channel.once("close", () => activeConnection.fail(new Error("RabbitMQ channel closed")));

      if (generation !== this.generation) {
        activeConnection.fail(new Error("RabbitMQ transport closed while connecting"));
        await this.closeConnection(activeConnection);
        throw activeConnection.failure;
      }

      this.activeConnection = activeConnection;
      await this.restoreSubscriptions(activeConnection);
      return activeConnection;
    } catch (error) {
      await Promise.allSettled([connection.close()]);
      throw error;
    }
  }

  private async restoreSubscriptions(activeConnection: RabbitMqConnection): Promise<void> {
    for (const [id, subscription] of this.subscriptions) {
      await this.activateSubscription(id, subscription, activeConnection);
    }
  }

  private async activateSubscription(
    id: number,
    subscription: StoredSubscription,
    activeConnection: RabbitMqConnection,
  ): Promise<void> {
    if (this.activeSubscriptions.get(id)?.connection === activeConnection) {
      return;
    }

    const { channel } = activeConnection;
    await channel.assertQueue(subscription.queueName, subscription.queueOptions ?? { durable: true });
    await channel.bindQueue(subscription.queueName, EXECUTIONS_EXCHANGE, subscription.routingKey);
    await channel.prefetch(subscription.prefetch ?? UNLIMITED_PREFETCH);
    const { consumerTag } = await channel.consume(subscription.queueName, (message) => {
      void this.consume(message, subscription, activeConnection);
    });
    this.activeSubscriptions.set(id, { connection: activeConnection, consumerTag });
  }

  private scheduleReconnect(): void {
    if (this.subscriptions.size === 0 || this.reconnectTimer) {
      return;
    }

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      void this.requireConnection().catch(() => this.scheduleReconnect());
    }, this.config.reconnectDelayMs ?? DEFAULT_RECONNECT_DELAY_MS);
  }

  private async waitForConfirms(activeConnection: RabbitMqConnection): Promise<void> {
    let timeout: ReturnType<typeof setTimeout> | undefined;
    const confirmTimeout = new Promise<never>((_, reject) => {
      timeout = setTimeout(
        () => reject(new Error("RabbitMQ publisher confirm timed out")),
        this.config.confirmTimeoutMs ?? DEFAULT_CONFIRM_TIMEOUT_MS,
      );
    });

    try {
      await Promise.race([
        activeConnection.channel.waitForConfirms(),
        activeConnection.closed.then((error) => Promise.reject(error)),
        confirmTimeout,
      ]);
    } finally {
      if (timeout) {
        clearTimeout(timeout);
      }
    }
  }

  private closeConnection(activeConnection: RabbitMqConnection): Promise<void> {
    if (this.activeConnection === activeConnection) {
      this.activeConnection = undefined;
    }

    activeConnection.closing ??= this.terminateConnection(activeConnection);

    return activeConnection.closing;
  }

  private async terminateConnection({ connection }: RabbitMqConnection): Promise<void> {
    let timeout: ReturnType<typeof setTimeout> | undefined;
    const socketClosed = new Promise<void>((resolve) => {
      connection.once("close", () => resolve());
    });
    const timedOut = new Promise<void>((resolve) => {
      timeout = setTimeout(resolve, CONNECTION_CLOSE_TIMEOUT_MS);
    });

    await Promise.race([Promise.allSettled([connection.close()]), socketClosed, timedOut]);

    if (timeout) {
      clearTimeout(timeout);
    }
  }

  private async consume<TPayload>(
    delivery: ConsumeMessage | null,
    subscription: Subscription<TPayload>,
    activeConnection: RabbitMqConnection,
  ): Promise<void> {
    if (!delivery) {
      return;
    }

    let settled = false;
    const deadLetter = (reason: DeadLetterReason): Promise<void> => {
      if (settled || activeConnection.failure) {
        return Promise.resolve();
      }
      settled = true;
      return this.deadLetter(delivery, subscription.queueName, reason, activeConnection);
    };
    const acknowledgement: MessageAcknowledgement = {
      ack: () => {
        if (settled || activeConnection.failure) {
          return;
        }
        activeConnection.channel.ack(delivery);
        settled = true;
      },
      nack: () => {
        void deadLetter(DeadLetterReason.REJECTED_BY_CONSUMER);
      },
    };

    const { workerKey } = this.config;

    if (workerKey !== undefined && !verifyAnySignature(workerKey, delivery.content, readSignature(delivery))) {
      await deadLetter(DeadLetterReason.UNAUTHENTICATED);
      return;
    }

    let message: MessageEnvelope<TPayload, string>;
    try {
      const decodedMessage = unknownMessageEnvelopeSchema.parse(JSON.parse(delivery.content.toString())) as MessageEnvelope<unknown, string>;
      message = {
        ...decodedMessage,
        payload: subscription.parsePayload(decodedMessage.payload),
      };
    } catch {
      await deadLetter(DeadLetterReason.INVALID_MESSAGE);
      return;
    }

    try {
      await subscription.onMessage(message, acknowledgement);
    } catch {
      await deadLetter(DeadLetterReason.REJECTED_BY_CONSUMER);
    }
  }

  private async deadLetter(
    delivery: ConsumeMessage,
    sourceQueue: string,
    reason: DeadLetterReason,
    activeConnection: RabbitMqConnection,
  ): Promise<void> {
    if (activeConnection.failure) {
      return;
    }

    try {
      activeConnection.channel.publish(DEAD_LETTER_EXCHANGE, delivery.fields.routingKey, delivery.content, {
        contentType: delivery.properties.contentType,
        persistent: true,
        type: delivery.properties.type,
        headers: createDeadLetterHeaders(reason, sourceQueue, new Date(), readSignature(delivery)),
      });
      await this.waitForConfirms(activeConnection);
    } catch {
      if (!activeConnection.failure) {
        activeConnection.channel.nack(delivery, false, true);
      }
      return;
    }

    if (!activeConnection.failure) {
      activeConnection.channel.ack(delivery);
    }
  }
}
