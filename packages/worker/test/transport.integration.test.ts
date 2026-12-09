import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { connect } from "amqplib";
import { createTestRabbitMq, isDockerAvailable, type TestRabbitMq } from "@jobs-architecture/testing";
import {
  DEAD_LETTER_QUEUE,
  DeadLetterHeader,
  DeadLetterReason,
  ExecutionStartDecision,
  executionStartDecisionRoutingKey,
  executionStartedSchema,
  joinSignatures,
  SIGNATURE_HEADER,
  signMessageBody,
  workerRegisteredSchema,
  workQueueName,
  type ExecutionRequestedMessage,
  type ExecutionStartDecidedMessage,
  type MessageEnvelope,
  type Subscription,
  type WorkerRegisteredMessage,
} from "@jobs-architecture/protocol";
import { createWorker } from "../src/worker.js";
import { EXECUTIONS_EXCHANGE, RabbitMqWorkerTransport, type WorkerTransport } from "../src/transport.js";

const TEST_TIMEOUT_MS = 120_000;
const RECOVERY_TIMEOUT_MS = 15_000;
const RETRY_DELAY_MS = 100;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

const waitForWorkerState = async (
  state: () => string,
  expected: string,
  timeoutMs = 5_000,
): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (state() !== expected && Date.now() < deadline) {
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
  }
  expect(state()).toBe(expected);
};

class RegistrationGateTransport implements WorkerTransport {
  constructor(
    private readonly transport: RabbitMqWorkerTransport,
    private readonly registrationObserved: Promise<void>,
  ) {}

  async connect(): Promise<void> {
    await this.transport.connect();
  }

  async publish<TPayload>(routingKey: string, message: MessageEnvelope<TPayload, string>): Promise<void> {
    await this.transport.publish(routingKey, message);
    if (message.messageType === "worker.registered") {
      await this.registrationObserved;
    }
  }

  async subscribe<TPayload>(subscription: Subscription<TPayload>): Promise<() => Promise<void>> {
    return this.transport.subscribe(subscription);
  }

  async close(): Promise<void> {
    await this.transport.close();
  }
}

const registration: WorkerRegisteredMessage = {
  messageId: "msg_transport_recovery",
  messageType: "worker.registered",
  version: 1,
  occurredAt: "2026-08-20T12:00:00.000Z",
  correlationId: "prj_transport_recovery",
  payload: {
    workerId: "wrk_transport_recovery",
    name: "recovery-worker",
    queues: ["default"],
    capabilities: ["demo.echo"],
    runtimeVersion: process.version,
  },
};

describeDocker("RabbitMqWorkerTransport recovery", () => {
  let rabbitMq: TestRabbitMq;
  let transport: RabbitMqWorkerTransport;

  beforeAll(async () => {
    rabbitMq = await createTestRabbitMq();
    transport = new RabbitMqWorkerTransport({
      url: rabbitMq.connectionString,
      confirmTimeoutMs: 2_000,
    });
    await transport.connect();
  }, TEST_TIMEOUT_MS);

  afterAll(async () => {
    await transport.close();
    await rabbitMq.stop();
  }, TEST_TIMEOUT_MS);

  it("reconnects and confirms a later publish after RabbitMQ returns", async () => {
    await transport.publish("project.prj_transport_recovery.worker.registered", registration);
    await rabbitMq.stopBroker();
    await expect(
      transport.publish("project.prj_transport_recovery.worker.registered", registration),
    ).rejects.toThrow();
    await rabbitMq.startBroker();

    const deadline = Date.now() + RECOVERY_TIMEOUT_MS;
    let recovered = false;
    while (!recovered && Date.now() < deadline) {
      try {
        await transport.publish("project.prj_transport_recovery.worker.registered", registration);
        recovered = true;
      } catch {
        await new Promise<void>((resolve) => setTimeout(resolve, RETRY_DELAY_MS));
      }
    }

    expect(recovered).toBe(true);
  }, TEST_TIMEOUT_MS);

  it("resumes consuming its queues after RabbitMQ returns, without waiting for a publish", async () => {
    const routingKey = "project.prj_transport_recovery.queue.resubscribed";
    const message: MessageEnvelope<null, "test.message"> = {
      messageId: "msg_after_restart",
      messageType: "test.message",
      version: 1,
      occurredAt: "2026-12-08T12:00:00.000Z",
      correlationId: "prj_transport_recovery",
      payload: null,
    };
    const received: string[] = [];
    const unsubscribe = await transport.subscribe<null>({
      queueName: "worker.prj_transport_recovery.resubscribed",
      routingKey,
      parsePayload: () => null,
      onMessage: async (incoming, acknowledgement) => {
        received.push(incoming.messageId);
        acknowledgement.ack();
      },
    });

    try {
      await rabbitMq.stopBroker();
      await rabbitMq.startBroker();

      const deadline = Date.now() + RECOVERY_TIMEOUT_MS;
      let published = false;
      while (!published && Date.now() < deadline) {
        try {
          const observer = await connect(rabbitMq.connectionString);
          const channel = await observer.createConfirmChannel();
          channel.publish(EXECUTIONS_EXCHANGE, routingKey, Buffer.from(JSON.stringify(message)), {
            contentType: "application/json",
            persistent: true,
            type: message.messageType,
          });
          await channel.waitForConfirms();
          await observer.close();
          published = true;
        } catch {
          await new Promise<void>((resolve) => setTimeout(resolve, RETRY_DELAY_MS));
        }
      }
      while (received.length === 0 && Date.now() < deadline) {
        await new Promise<void>((resolve) => setTimeout(resolve, RETRY_DELAY_MS));
      }

      expect(published).toBe(true);
      expect(received).toEqual([message.messageId]);
    } finally {
      await unsubscribe();
    }
  }, TEST_TIMEOUT_MS);

  it("closes without hanging while a publish is still waiting for its confirm", async () => {
    for (let attempt = 0; attempt < 20; attempt += 1) {
      const racingTransport = new RabbitMqWorkerTransport({ url: rabbitMq.connectionString });
      await racingTransport.connect();

      const publishing = racingTransport
        .publish("project.prj_transport_recovery.worker.heartbeat", registration)
        .then(() => "published" as const, () => "rejected" as const);
      const closing = racingTransport.close().then(() => "closed" as const);
      const outcome = await Promise.race([
        Promise.all([publishing, closing]),
        new Promise<"hung">((resolve) => setTimeout(() => resolve("hung"), RECOVERY_TIMEOUT_MS)),
      ]);

      expect(outcome).not.toBe("hung");
    }
  }, TEST_TIMEOUT_MS);

  it("dead-letters a request it cannot parse instead of dropping it", async () => {
    const deadLetterTransport = new RabbitMqWorkerTransport({ url: rabbitMq.connectionString });
    const queueName = "worker.prj_dead_letter.worker.default";
    const routingKey = "project.prj_dead_letter.queue.default";
    const handled: string[] = [];
    const invalidMessage = {
      messageId: "msg_worker_dead_letter",
      messageType: "execution.requested",
      version: 1,
      occurredAt: "2026-12-08T12:00:00.000Z",
      correlationId: "job_dead_letter",
      payload: { unexpected: true },
    } as const;

    await deadLetterTransport.connect();
    await deadLetterTransport.subscribe({
      queueName,
      routingKey,
      parsePayload: () => {
        throw new Error("invalid execution request");
      },
      onMessage: async (message, acknowledgement) => {
        handled.push(message.messageId);
        acknowledgement.ack();
      },
    });

    const observer = await connect(rabbitMq.connectionString);
    try {
      const channel = await observer.createConfirmChannel();
      channel.publish(EXECUTIONS_EXCHANGE, routingKey, Buffer.from(JSON.stringify(invalidMessage)), {
        contentType: "application/json",
        persistent: true,
      });
      await channel.waitForConfirms();

      const deadline = Date.now() + RECOVERY_TIMEOUT_MS;
      const isExpectedDeadLetter = (content: Buffer): boolean =>
        (JSON.parse(content.toString()) as { messageId?: string }).messageId === invalidMessage.messageId;
      let deadLetter = await channel.get(DEAD_LETTER_QUEUE, { noAck: true });
      while ((!deadLetter || !isExpectedDeadLetter(deadLetter.content)) && Date.now() < deadline) {
        if (!deadLetter) {
          await new Promise<void>((resolve) => setTimeout(resolve, RETRY_DELAY_MS));
        }
        deadLetter = await channel.get(DEAD_LETTER_QUEUE, { noAck: true });
      }

      if (!deadLetter) {
        throw new Error("Dead letter was not observed");
      }

      expect(handled).toEqual([]);
      expect(JSON.parse(deadLetter.content.toString())).toEqual(invalidMessage);
      expect(deadLetter.fields.routingKey).toBe(routingKey);
      expect(deadLetter.properties.headers).toMatchObject({
        [DeadLetterHeader.REASON]: DeadLetterReason.INVALID_MESSAGE,
        [DeadLetterHeader.SOURCE_QUEUE]: queueName,
      });
      await expect(channel.checkQueue(queueName)).resolves.toMatchObject({ messageCount: 0 });
    } finally {
      await observer.close();
      await deadLetterTransport.close();
    }
  }, TEST_TIMEOUT_MS);

  it("accepts control plane messages signed for its key and dead-letters the rest", async () => {
    const workerKey = "wk_transport-signed-key";
    const signedTransport = new RabbitMqWorkerTransport({ url: rabbitMq.connectionString, workerKey });
    const queueName = "worker.prj_signed_inbound.worker.default";
    const routingKey = "project.prj_signed_inbound.queue.default";
    const handled: string[] = [];
    const messageWithId = (messageId: string) => Buffer.from(JSON.stringify({
      messageId,
      messageType: "test.message",
      version: 1,
      occurredAt: "2026-12-09T12:00:00.000Z",
      correlationId: "job_signed_inbound",
      payload: null,
    }));
    const unsigned = messageWithId("msg_unsigned_inbound");
    const forged = messageWithId("msg_forged_inbound");
    const signed = messageWithId("msg_signed_inbound");

    await signedTransport.connect();
    await signedTransport.subscribe<null>({
      queueName,
      routingKey,
      parsePayload: () => null,
      onMessage: async (message, acknowledgement) => {
        handled.push(message.messageId);
        acknowledgement.ack();
      },
    });

    const observer = await connect(rabbitMq.connectionString);
    try {
      const channel = await observer.createConfirmChannel();
      const publish = (content: Buffer, signature?: string) => channel.publish(EXECUTIONS_EXCHANGE, routingKey, content, {
        contentType: "application/json",
        persistent: true,
        ...(signature === undefined ? {} : { headers: { [SIGNATURE_HEADER]: signature } }),
      });
      publish(unsigned);
      publish(forged, signMessageBody("wk_someone-else", forged));
      publish(signed, joinSignatures([signMessageBody("wk_rotated-out", signed), signMessageBody(workerKey, signed)]));
      await channel.waitForConfirms();

      const deadline = Date.now() + RECOVERY_TIMEOUT_MS;
      const rejected: string[] = [];
      while ((handled.length < 1 || rejected.length < 2) && Date.now() < deadline) {
        const deadLetter = await channel.get(DEAD_LETTER_QUEUE, { noAck: true });

        if (!deadLetter) {
          await new Promise<void>((resolve) => setTimeout(resolve, RETRY_DELAY_MS));
          continue;
        }

        if (deadLetter.properties.headers?.[DeadLetterHeader.SOURCE_QUEUE] === queueName) {
          expect(deadLetter.properties.headers?.[DeadLetterHeader.REASON]).toBe(DeadLetterReason.UNAUTHENTICATED);
          rejected.push((JSON.parse(deadLetter.content.toString()) as { messageId: string }).messageId);
        }
      }

      expect(handled).toEqual(["msg_signed_inbound"]);
      expect([...rejected].sort()).toEqual(["msg_forged_inbound", "msg_unsigned_inbound"]);
    } finally {
      await observer.close();
      await signedTransport.close();
    }
  }, TEST_TIMEOUT_MS);

  it("removes an ephemeral cancellation queue while preserving a durable execution queue", async () => {
    const queueTransport = new RabbitMqWorkerTransport({ url: rabbitMq.connectionString });
    const executionQueue = "worker.prj_queue_options.worker.default";
    const cancellationQueue = "worker.prj_queue_options.wrk_queue_options.cancellations";

    await queueTransport.connect();
    await queueTransport.subscribe({
      queueName: executionQueue,
      routingKey: "project.prj_queue_options.queue.default",
      parsePayload: (payload) => payload,
      onMessage: async (_, acknowledgement) => acknowledgement.ack(),
    });
    await queueTransport.subscribe({
      queueName: cancellationQueue,
      routingKey: "project.prj_queue_options.worker.wrk_queue_options.execution.cancel.requested",
      queueOptions: { durable: false, exclusive: true, autoDelete: true },
      parsePayload: (payload) => payload,
      onMessage: async (_, acknowledgement) => acknowledgement.ack(),
    });
    await queueTransport.close();

    const observer = await connect(rabbitMq.connectionString);
    try {
      const durableQueueChannel = await observer.createChannel();
      await expect(durableQueueChannel.checkQueue(executionQueue)).resolves.toMatchObject({ queue: executionQueue });
      await durableQueueChannel.close();
      const ephemeralQueueChannel = await observer.createChannel();
      const channelError = new Promise<Error>((resolve) => ephemeralQueueChannel.once("error", resolve));
      await expect(ephemeralQueueChannel.checkQueue(cancellationQueue)).rejects.toThrow();
      await expect(channelError).resolves.toMatchObject({ message: expect.stringContaining("NOT_FOUND") });
    } finally {
      await observer.close();
    }
  }, TEST_TIMEOUT_MS);

  it("receives an immediate drain after registration and finishes active work", async () => {
    const projectId = "prj_drain_readiness";
    const workerName = "drain-readiness-worker";
    const queueName = "default";
    const executionQueueName = workQueueName(projectId, queueName);
    const observer = await connect(rabbitMq.connectionString);
    const channel = await observer.createConfirmChannel();
    await channel.assertExchange(EXECUTIONS_EXCHANGE, "topic", { durable: true });
    await channel.assertQueue(executionQueueName, { durable: true });
    await channel.bindQueue(executionQueueName, EXECUTIONS_EXCHANGE, `project.${projectId}.queue.${queueName}`);
    const registrationQueue = await channel.assertQueue("", { exclusive: true, autoDelete: true });
    await channel.bindQueue(registrationQueue.queue, EXECUTIONS_EXCHANGE, `project.${projectId}.worker.registered`);
    const startedQueue = await channel.assertQueue("", { exclusive: true, autoDelete: true });
    await channel.bindQueue(startedQueue.queue, EXECUTIONS_EXCHANGE, `project.${projectId}.execution.started`);
    await channel.consume(startedQueue.queue, (delivery) => {
      if (!delivery) {
        return;
      }
      const started = executionStartedSchema.parse(JSON.parse(delivery.content.toString()));
      const decided: ExecutionStartDecidedMessage = {
        messageId: `msg_decided_${started.messageId}`,
        messageType: "execution.start.decided",
        version: 1,
        occurredAt: "2026-08-25T12:00:00.500Z",
        correlationId: started.payload.jobId,
        payload: {
          executionId: started.payload.executionId,
          jobId: started.payload.jobId,
          workerId: started.payload.workerId,
          decision: ExecutionStartDecision.ACCEPTED,
        },
      };
      channel.ack(delivery);
      channel.publish(
        EXECUTIONS_EXCHANGE,
        executionStartDecisionRoutingKey(started.payload.projectId, started.payload.workerId),
        Buffer.from(JSON.stringify(decided)),
        { contentType: "application/json", persistent: true, type: decided.messageType },
      );
    });

    let releaseHandler: (() => void) | undefined;
    let resolveHandlerStarted: (() => void) | undefined;
    let resolveDrainPublished: (() => void) | undefined;
    const handlerStarted = new Promise<void>((resolve) => {
      resolveHandlerStarted = resolve;
    });
    const handlerReleased = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    const drainPublished = new Promise<void>((resolve) => {
      resolveDrainPublished = resolve;
    });
    const worker = createWorker({
      projectId,
      name: workerName,
      queues: [queueName],
      transport: new RegistrationGateTransport(
        new RabbitMqWorkerTransport({ url: rabbitMq.connectionString }),
        drainPublished,
      ),
      gracePeriodMs: 5_000,
    });
    worker.handle("demo.wait", async () => {
      resolveHandlerStarted?.();
      await handlerReleased;
      return { drained: true };
    });

    const execution: ExecutionRequestedMessage = {
      messageId: "msg_drain_readiness_execution",
      messageType: "execution.requested",
      version: 1,
      occurredAt: "2026-08-25T12:00:00.000Z",
      correlationId: "job_drain_readiness",
      payload: {
        executionId: "exe_drain_readiness",
        jobId: "job_drain_readiness",
        jobType: "demo.wait",
        queue: queueName,
        attempt: 1,
        timeoutMs: 30_000,
        leaseId: "lease_drain_readiness",
        fencingToken: 1,
        payload: {},
      },
    };

    await channel.consume(registrationQueue.queue, (delivery) => {
      if (!delivery) {
        return;
      }
      const registered = workerRegisteredSchema.parse(JSON.parse(delivery.content.toString()));
      const drain = {
        messageId: "msg_drain_readiness_request",
        messageType: "worker.drain.requested",
        version: 1 as const,
        occurredAt: "2026-08-25T12:00:01.000Z",
        correlationId: registered.payload.workerId,
        payload: {
          workerId: registered.payload.workerId,
          reason: "operator_requested",
        },
      };
      channel.ack(delivery);
      channel.publish(
        EXECUTIONS_EXCHANGE,
        `project.${projectId}.worker.${registered.payload.workerId}.drain`,
        Buffer.from(JSON.stringify(drain)),
        { contentType: "application/json", persistent: true, type: drain.messageType },
      );
      void channel.waitForConfirms().then(() => resolveDrainPublished?.());
    });

    try {
      channel.publish(
        EXECUTIONS_EXCHANGE,
        `project.${projectId}.queue.${queueName}`,
        Buffer.from(JSON.stringify(execution)),
        { contentType: "application/json", persistent: true, type: execution.messageType },
      );
      await channel.waitForConfirms();
      const startup = worker.start();
      await Promise.all([handlerStarted, drainPublished]);
      await waitForWorkerState(worker.state, "DRAINING");
      releaseHandler?.();
      await startup;
      await waitForWorkerState(worker.state, "STOPPED");
    } finally {
      releaseHandler?.();
      await worker.shutdown();
      await channel.close();
      await observer.close();
    }
  }, TEST_TIMEOUT_MS);
});
