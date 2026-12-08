import { connect, type ChannelModel, type ConfirmChannel, type ConsumeMessage } from "amqplib";
import {
  unknownMessageEnvelopeSchema,
  type MessageAcknowledgement,
  type MessageBus,
  type MessageEnvelope,
  type Subscription,
} from "@jobs-architecture/protocol";

export const EXECUTIONS_EXCHANGE = "runner.executions";
const EXCHANGE_TYPE = "topic";
const DEFAULT_CONFIRM_TIMEOUT_MS = 10_000;
const UNLIMITED_PREFETCH = 0;

export type RabbitMqWorkerTransportConfig = Readonly<{
  url: string;
  confirmTimeoutMs?: number;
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
  private activeConnection: RabbitMqConnection | undefined;
  private connecting: Promise<RabbitMqConnection> | undefined;
  private generation = 0;

  constructor(private readonly config: RabbitMqWorkerTransportConfig) {}

  async connect(): Promise<void> {
    await this.requireConnection();
  }

  async publish<TPayload>(routingKey: string, message: MessageEnvelope<TPayload, string>): Promise<void> {
    const activeConnection = await this.requireConnection();

    try {
      activeConnection.channel.publish(EXECUTIONS_EXCHANGE, routingKey, Buffer.from(JSON.stringify(message)), {
        contentType: "application/json",
        persistent: true,
        type: message.messageType,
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
    const activeConnection = await this.requireConnection();
    const { channel } = activeConnection;
    await channel.assertQueue(subscription.queueName, subscription.queueOptions ?? { durable: true });
    await channel.bindQueue(subscription.queueName, EXECUTIONS_EXCHANGE, subscription.routingKey);
    await channel.prefetch(subscription.prefetch ?? UNLIMITED_PREFETCH);
    const { consumerTag } = await channel.consume(subscription.queueName, (message) => {
      void this.consume(message, subscription, activeConnection);
    });

    return async () => {
      if (this.activeConnection !== activeConnection || activeConnection.failure) {
        return;
      }
      await channel.cancel(consumerTag);
    };
  }

  async close(): Promise<void> {
    this.generation += 1;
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
          closeTransport?.(error);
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
      return activeConnection;
    } catch (error) {
      await connection.close();
      throw error;
    }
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

  private async closeConnection(activeConnection: RabbitMqConnection): Promise<void> {
    if (this.activeConnection === activeConnection) {
      this.activeConnection = undefined;
    }
    await Promise.allSettled([activeConnection.channel.close()]);
    await Promise.allSettled([activeConnection.connection.close()]);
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
    const acknowledgement: MessageAcknowledgement = {
      ack: () => {
        if (settled || activeConnection.failure) {
          return;
        }
        activeConnection.channel.ack(delivery);
        settled = true;
      },
      nack: () => {
        if (settled || activeConnection.failure) {
          return;
        }
        activeConnection.channel.nack(delivery, false, false);
        settled = true;
      },
    };

    try {
      const decodedMessage = unknownMessageEnvelopeSchema.parse(JSON.parse(delivery.content.toString())) as MessageEnvelope<unknown, string>;
      const message: MessageEnvelope<TPayload, string> = {
        ...decodedMessage,
        payload: subscription.parsePayload(decodedMessage.payload),
      };
      await subscription.onMessage(message, acknowledgement);
    } catch {
      acknowledgement.nack();
    }
  }
}
