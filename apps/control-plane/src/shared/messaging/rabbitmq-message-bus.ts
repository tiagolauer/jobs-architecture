import { connect, type ChannelModel, type ConfirmChannel, type ConsumeMessage, type Options } from "amqplib";
import {
  createDeadLetterHeaders,
  DEAD_LETTER_EXCHANGE,
  DEAD_LETTER_QUEUE,
  DeadLetterHeader,
  DeadLetterReason,
  isProtocolValidationError,
  SIGNATURE_HEADER,
  unknownMessageEnvelopeSchema,
} from "@jobs-architecture/protocol";
import type {
  IncomingDelivery,
  MessageAcknowledgement,
  MessageEnvelope,
  PublishOptions,
} from "@jobs-architecture/protocol";
import type { DeadLetterDelivery, DeadLetterHandler } from "./dead-letter-delivery.js";
import type { MessageBus, Subscription } from "./message-bus.js";

export const EXECUTIONS_EXCHANGE = "runner.executions";
const EXCHANGE_TYPE = "topic";
const DEAD_LETTER_EXCHANGE_TYPE = "fanout";
const DEFAULT_CONFIRM_TIMEOUT_MS = 10_000;
const CONNECTION_CLOSE_TIMEOUT_MS = 5_000;
const DEFAULT_RECONNECT_DELAY_MS = 100;
const DEFAULT_REQUEUE_DELAY_MS = 1_000;

export type MessageBodySigner = (routingKey: string, body: Buffer) => Promise<string | undefined>;

export type RabbitMqConfig = Readonly<{
  url: string;
  confirmTimeoutMs?: number;
  reconnectDelayMs?: number;
  requeueDelayMs?: number;
  signBody?: MessageBodySigner;
}>;

type RabbitMqConnection = {
  readonly connection: ChannelModel;
  readonly channel: ConfirmChannel;
  readonly closed: Promise<Error>;
  fail: (error: Error) => void;
  failure?: Error;
  closing?: Promise<void>;
};

type StoredSubscription = Readonly<{
  queueName: string;
  routingKey: string;
  parsePayload: (payload: unknown) => unknown;
  classifyError?: (error: unknown) => "discard" | "requeue";
  authenticate?: (delivery: IncomingDelivery) => Promise<boolean>;
  onMessage: (
    message: MessageEnvelope<unknown, string>,
    acknowledgement: MessageAcknowledgement,
  ) => Promise<void>;
}>;

type StoredConsumer = Readonly<{
  queueName: string;
  routingKey?: string;
  deliver: (delivery: ConsumeMessage, activeConnection: RabbitMqConnection) => Promise<void>;
}>;

type ActiveSubscription = Readonly<{
  connection: RabbitMqConnection;
  consumerTag: string;
}>;

export const executionRoutingKey = (projectId: string, queueName: string): string =>
  `project.${projectId}.queue.${queueName}`;

const readHeader = (delivery: ConsumeMessage, name: string): string | undefined => {
  const value: unknown = delivery.properties.headers?.[name];

  return typeof value === "string" ? value : undefined;
};

const toDeadLetterDelivery = (delivery: ConsumeMessage): DeadLetterDelivery => {
  const messageType: unknown = delivery.properties.type;

  return {
    routingKey: delivery.fields.routingKey,
    messageType: typeof messageType === "string" ? messageType : undefined,
    reason: readHeader(delivery, DeadLetterHeader.REASON),
    sourceQueue: readHeader(delivery, DeadLetterHeader.SOURCE_QUEUE),
    deadLetteredAt: readHeader(delivery, DeadLetterHeader.DEAD_LETTERED_AT),
    signature: readHeader(delivery, SIGNATURE_HEADER),
    content: delivery.content,
  };
};

export type RawPublication = Readonly<{
  routingKey: string;
  content: Buffer;
  messageType: string | null;
  signature: string | null;
}>;

export class RabbitMqMessageBus implements MessageBus {
  private readonly subscriptions = new Map<number, StoredConsumer>();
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

  async publish<TPayload>(
    routingKey: string,
    message: MessageEnvelope<TPayload, string>,
    options?: PublishOptions,
  ): Promise<void> {
    const content = Buffer.from(JSON.stringify(message));
    const signature = await this.config.signBody?.(routingKey, content);

    await this.publishContent(routingKey, content, {
      type: message.messageType,
      ...(signature === undefined ? {} : { headers: { [SIGNATURE_HEADER]: signature } }),
      ...(options?.expiresInMs === undefined ? {} : { expiration: String(options.expiresInMs) }),
    });
  }

  republish({ routingKey, content, messageType, signature }: RawPublication): Promise<void> {
    return this.publishContent(routingKey, content, {
      ...(messageType === null ? {} : { type: messageType }),
      ...(signature === null ? {} : { headers: { [SIGNATURE_HEADER]: signature } }),
    });
  }

  private async publishContent(routingKey: string, content: Buffer, options: Options.Publish): Promise<void> {
    const activeConnection = await this.requireConnection();

    try {
      activeConnection.channel.publish(EXECUTIONS_EXCHANGE, routingKey, content, {
        contentType: "application/json",
        persistent: true,
        ...options,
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
    const stored: StoredSubscription = {
      queueName: subscription.queueName,
      routingKey: subscription.routingKey,
      parsePayload: subscription.parsePayload,
      classifyError: subscription.classifyError,
      authenticate: subscription.authenticate,
      onMessage: async (message, acknowledgement) => subscription.onMessage(
        message as MessageEnvelope<TPayload, string>,
        acknowledgement,
      ),
    };

    return this.register({
      queueName: stored.queueName,
      routingKey: stored.routingKey,
      deliver: (delivery, activeConnection) => this.consume(delivery, stored, activeConnection),
    });
  }

  consumeDeadLetters(handler: DeadLetterHandler): Promise<() => Promise<void>> {
    return this.register({
      queueName: DEAD_LETTER_QUEUE,
      deliver: (delivery, activeConnection) => this.consumeDeadLetter(delivery, handler, activeConnection),
    });
  }

  private async register(consumer: StoredConsumer): Promise<() => Promise<void>> {
    const id = this.nextSubscriptionId;
    this.nextSubscriptionId += 1;
    this.subscriptions.set(id, consumer);

    try {
      const activeConnection = await this.requireConnection();
      await this.activateSubscription(id, consumer, activeConnection);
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

  isConnected(): boolean {
    return !this.closed && this.activeConnection !== undefined && !this.activeConnection.failure;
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
      await channel.assertExchange(DEAD_LETTER_EXCHANGE, DEAD_LETTER_EXCHANGE_TYPE, { durable: true });
      await channel.assertQueue(DEAD_LETTER_QUEUE, { durable: true });
      await channel.bindQueue(DEAD_LETTER_QUEUE, DEAD_LETTER_EXCHANGE, "");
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
    consumer: StoredConsumer,
    activeConnection: RabbitMqConnection,
  ): Promise<void> {
    if (this.activeSubscriptions.get(id)?.connection === activeConnection) {
      return;
    }

    const { channel } = activeConnection;
    await channel.assertQueue(consumer.queueName, { durable: true });
    if (consumer.routingKey !== undefined) {
      await channel.bindQueue(consumer.queueName, EXECUTIONS_EXCHANGE, consumer.routingKey);
    }
    const { consumerTag } = await channel.consume(consumer.queueName, (delivery) => {
      if (delivery) {
        void consumer.deliver(delivery, activeConnection);
      }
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

  private async consumeDeadLetter(
    delivery: ConsumeMessage,
    handler: DeadLetterHandler,
    activeConnection: RabbitMqConnection,
  ): Promise<void> {
    try {
      await handler(toDeadLetterDelivery(delivery));
    } catch (error) {
      process.emitWarning(error instanceof Error ? error : new Error(String(error)));
      await this.waitBeforeRequeue();
      if (!activeConnection.failure) {
        activeConnection.channel.nack(delivery, false, true);
      }
      return;
    }

    if (!activeConnection.failure) {
      activeConnection.channel.ack(delivery);
    }
  }

  private async consume(
    delivery: ConsumeMessage,
    subscription: StoredSubscription,
    activeConnection: RabbitMqConnection,
  ): Promise<void> {
    let settled = false;
    const settle = (action: () => void): void => {
      if (settled || activeConnection.failure) {
        return;
      }

      settled = true;
      action();
    };
    const requeue = (): void => settle(() => activeConnection.channel.nack(delivery, false, true));
    const deadLetter = (reason: DeadLetterReason): Promise<void> => {
      if (settled || activeConnection.failure) {
        return Promise.resolve();
      }

      settled = true;
      return this.deadLetter(delivery, subscription.queueName, reason, activeConnection);
    };
    const acknowledgement: MessageAcknowledgement = {
      ack: () => settle(() => activeConnection.channel.ack(delivery)),
      nack: () => {
        void deadLetter(DeadLetterReason.REJECTED_BY_CONSUMER);
      },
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
      await deadLetter(DeadLetterReason.INVALID_MESSAGE);
      return;
    }

    try {
      const authenticated = !subscription.authenticate || await subscription.authenticate({
        routingKey: delivery.fields.routingKey,
        content: delivery.content,
        signature: readHeader(delivery, SIGNATURE_HEADER),
        message,
      });

      if (!authenticated) {
        await deadLetter(DeadLetterReason.UNAUTHENTICATED);
        return;
      }

      await subscription.onMessage(message, acknowledgement);
    } catch (error) {
      if (isProtocolValidationError(error)) {
        await deadLetter(DeadLetterReason.INVALID_MESSAGE);
        return;
      }

      if (subscription.classifyError?.(error) === "discard") {
        await deadLetter(DeadLetterReason.REJECTED_BY_CONSUMER);
        return;
      }

      await this.waitBeforeRequeue();
      requeue();
    }
  }

  private waitBeforeRequeue(): Promise<void> {
    const delayMs = this.config.requeueDelayMs ?? DEFAULT_REQUEUE_DELAY_MS;

    return delayMs > 0
      ? new Promise((resolve) => {
        setTimeout(resolve, delayMs).unref();
      })
      : Promise.resolve();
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
        headers: createDeadLetterHeaders(reason, sourceQueue, new Date(), readHeader(delivery, SIGNATURE_HEADER)),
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

export type { MessageBus, Subscription } from "@jobs-architecture/protocol";
