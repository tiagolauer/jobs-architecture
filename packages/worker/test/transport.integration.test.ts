import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { connect } from "amqplib";
import { createTestRabbitMq, isDockerAvailable, type TestRabbitMq } from "@jobs-architecture/testing";
import type { WorkerRegisteredMessage } from "@jobs-architecture/protocol";
import { RabbitMqWorkerTransport } from "../src/transport.js";

const TEST_TIMEOUT_MS = 120_000;
const RECOVERY_TIMEOUT_MS = 15_000;
const RETRY_DELAY_MS = 100;
const describeDocker = isDockerAvailable() ? describe : describe.skip;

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
});
