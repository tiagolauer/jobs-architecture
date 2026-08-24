import { connect, type ChannelModel, type ConfirmChannel, type ConsumeMessage } from "amqplib";
import { isProtocolValidationError, unknownMessageEnvelopeSchema } from "@jobs-architecture/protocol";
import type { MessageAcknowledgement, MessageEnvelope } from "@jobs-architecture/protocol";
import type { MessageBus, Subscription } from "./message-bus.js";

export const EXECUTIONS_EXCHANGE = "runner.executions";
const EXCHANGE_TYPE = "topic";
const DEFAULT_CONFIRM_TIMEOUT_MS = 10_000;
const DEFAULT_RECONNECT_DELAY_MS = 100;

export type RabbitMqConfig = Readonly<{
  url: string;
  confirmTimeoutMs?: number;
  reconnectDelayMs?: number;
}>;

type RabbitMqConnection = {
  readonly connection: ChannelModel;
  readonly channel: ConfirmChannel;
  readonly closed: Promise<Error>;
  fail: (error: Error) => void;
  failure?: Error;
};

type StoredSubscription = Readonly<{
  queueName: string;
  routingKey: string;
  parsePayload: (payload: unknown) => unknown;
  classifyError?: (error: unknown) => "discard" | "requeue";
  onMessage: (
    message: MessageEnvelope<unknown, string>,
    acknowledgement: MessageAcknowledgement,
  ) => Promise<void>;
}>;

type ActiveSubscription = Readonly<{
  connection: RabbitMqConnection;
  consumerTag: string;
}>;

export const executionRoutingKey = (projectId: string, queueName: string): string =>
  `project.${projectId}.queue.${queueName}`;

export class RabbitMqMessageBus implements MessageBus {
  private readonly subscriptions = new Map<number, StoredSubscription>();
  private readonly activeSubscriptions = new Map<number, ActiveSubscription>();
  private activeConnection: RabbitMqConnection | undefined;
  private connecting: Promise<RabbitMqConnection> | undefined;
  private reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  private nextSubscriptionId = 1;
  private generation = 0;
  private closed = false;

  private constructor(private readonly config: RabbitMqConfig) {}

  static async connect(config: RabbitMqConfig): Promise<RabbitMqMessageBus> {
    const messageBus = new RabbitMqMessageBus(config);
    await messageBus.requireConnection();
    return messageBus;
  }

  async publish<TPayload>(routingKey: string, message: MessageEnvelope<TPayload, string>): Promise<void> {
    const activeConnection = await this.requireConnection();

    try {
      activeConnection.channel.publish(
        EXECUTIONS_EXCHANGE,
        routingKey,
        Buffer.from(JSON.stringify(message)),
        {
          contentType: "application/json",
          persistent: true,
          type: message.messageType,
        },
      );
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
      queueName: subscription.queueName,
      routingKey: subscription.routingKey,
      parsePayload: subscription.parsePayload,
      classifyError: subscription.classifyError,
      onMessage: async (message, acknowledgement) => subscription.onMessage(
        message as MessageEnvelope<TPayload, string>,
        acknowledgement,
      ),
    };
    this.subscriptions.set(id, stored);

    try {
      const activeConnection = await this.requireConnection();
      await this.activateSubscription(id, stored, activeConnection);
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
    if (this.closed) {
      return;
    }

    this.closed = true;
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
      activeConnection.fail(new Error("RabbitMQ message bus closed"));
      await this.closeConnection(activeConnection);
    }
  }

  private async requireConnection(): Promise<RabbitMqConnection> {
    if (this.closed) {
      throw new Error("RabbitMQ message bus is closed");
    }

    if (this.activeConnection && !this.activeConnection.failure) {
      return this.activeConnection;
    }

    if (this.connecting) {
      return this.connecting;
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
      let resolveClosed: ((error: Error) => void) | undefined;
      const closed = new Promise<Error>((resolve) => {
        resolveClosed = resolve;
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
          resolveClosed?.(error);
          this.scheduleReconnect();
        },
      };
      connection.once("error", activeConnection.fail);
      connection.once("close", () => activeConnection.fail(new Error("RabbitMQ connection closed")));
      channel.once("error", activeConnection.fail);
      channel.once("close", () => activeConnection.fail(new Error("RabbitMQ channel closed")));

      if (this.closed || generation !== this.generation) {
        activeConnection.fail(new Error("RabbitMQ message bus closed while connecting"));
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
    await channel.assertQueue(subscription.queueName, { durable: true });
    await channel.bindQueue(subscription.queueName, EXECUTIONS_EXCHANGE, subscription.routingKey);
    const { consumerTag } = await channel.consume(subscription.queueName, (message) => {
      void this.consume(message, subscription, activeConnection);
    });
    this.activeSubscriptions.set(id, { connection: activeConnection, consumerTag });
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

  private scheduleReconnect(): void {
    if (this.closed || this.subscriptions.size === 0 || this.reconnectTimer) {
      return;
    }

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      void this.requireConnection().catch(() => this.scheduleReconnect());
    }, this.config.reconnectDelayMs ?? DEFAULT_RECONNECT_DELAY_MS);
  }

  private async closeConnection(activeConnection: RabbitMqConnection): Promise<void> {
    if (this.activeConnection === activeConnection) {
      this.activeConnection = undefined;
    }
    await Promise.allSettled([activeConnection.channel.close()]);
    await Promise.allSettled([activeConnection.connection.close()]);
  }

  private async consume(
    delivery: ConsumeMessage | null,
    subscription: StoredSubscription,
    activeConnection: RabbitMqConnection,
  ): Promise<void> {
    if (!delivery) {
      return;
    }

    let settled = false;
    const reject = (requeue: boolean): void => {
      if (settled || activeConnection.failure) {
        return;
      }

      activeConnection.channel.nack(delivery, false, requeue);
      settled = true;
    };
    const acknowledgement: MessageAcknowledgement = {
      ack: () => {
        if (settled || activeConnection.failure) {
          return;
        }

        activeConnection.channel.ack(delivery);
        settled = true;
      },
      nack: () => reject(false),
    };

    let message: MessageEnvelope<unknown, string>;
    try {
      const decodedMessage = unknownMessageEnvelopeSchema.parse(
        JSON.parse(delivery.content.toString()),
      ) as MessageEnvelope<unknown, string>;
      message = {
        ...decodedMessage,
        payload: subscription.parsePayload(decodedMessage.payload),
      };
    } catch {
      reject(false);
      return;
    }

    try {
      await subscription.onMessage(message, acknowledgement);
    } catch (error) {
      const disposition = isProtocolValidationError(error)
        ? "discard"
        : subscription.classifyError?.(error) ?? "requeue";
      reject(disposition === "requeue");
    }
  }
}

export type { MessageBus, Subscription } from "@jobs-architecture/protocol";
