import { afterAll, beforeAll, describe, expect, it } from "vitest";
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
});
