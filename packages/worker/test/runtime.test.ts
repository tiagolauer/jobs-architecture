import { describe, expect, it, vi } from "vitest";
import { PROTOCOL_REVISION, workQueueName } from "@jobs-architecture/protocol";
import type {
  ExecutionCancelRequestedPayload,
  ExecutionRequestedPayload,
  ExecutionStartDecidedPayload,
  ExecutionStartedPayload,
  MessageAcknowledgement,
  MessageEnvelope,
  Subscription,
} from "@jobs-architecture/protocol";
import {
  DEFAULT_EXECUTION_TIMEOUT_MS,
  ExecutionStartDecision,
  workerRegisteredPayloadSchema,
} from "@jobs-architecture/protocol";
import { UNSUPPORTED_JOB_TYPE } from "../src/handler-registry.js";
import { NonRetryableError } from "../src/index.js";
import type { WorkerTransport } from "../src/transport.js";
import { createWorker } from "../src/worker.js";

class InMemoryWorkerTransport implements WorkerTransport {
  connected = false;
  closed = false;
  unsubscribed = false;
  readonly acknowledgements: string[] = [];
  readonly published: Array<Readonly<{ routingKey: string; message: MessageEnvelope<unknown, string> }>> = [];
  readonly publishAttempts: Array<Readonly<{ routingKey: string; message: MessageEnvelope<unknown, string> }>> = [];
  readonly subscribed: Subscription<unknown>[] = [];
  readonly unsubscribedRoutingKeys: string[] = [];
  executionStartedPublishGate: Readonly<{ entered: () => void; release: Promise<void> }> | undefined;
  startDecision: ExecutionStartDecision | undefined = ExecutionStartDecision.ACCEPTED;
  private readonly subscriptions = new Map<string, Subscription<unknown>>();

  constructor(private terminalFailuresRemaining = 0) {}

  async connect(): Promise<void> {
    this.connected = true;
  }

  async publish<TPayload>(routingKey: string, message: MessageEnvelope<TPayload, string>): Promise<void> {
    if (message.messageType === "execution.started" && this.executionStartedPublishGate) {
      this.executionStartedPublishGate.entered();
      await this.executionStartedPublishGate.release;
    }
    this.publishAttempts.push({ routingKey, message });
    if (
      this.terminalFailuresRemaining > 0
      && (
        message.messageType === "execution.succeeded"
        || message.messageType === "execution.failed"
        || message.messageType === "execution.cancelled"
      )
    ) {
      this.terminalFailuresRemaining -= 1;
      throw new Error("RabbitMQ unavailable");
    }
    this.published.push({ routingKey, message });
    if (message.messageType === "execution.started" && this.startDecision) {
      const { executionId, jobId, workerId } = message.payload as ExecutionStartedPayload;
      await this.deliverStartDecision({ executionId, jobId, workerId, decision: this.startDecision });
    }
  }

  async deliverStartDecision(
    payload: unknown,
    messageType = "execution.start.decided",
  ): Promise<readonly string[]> {
    const subscription = [...this.subscriptions.values()]
      .find(({ routingKey }) => routingKey.endsWith(".execution.start.decided"));

    if (!subscription) {
      throw new Error("Worker is not subscribed to start decisions");
    }

    const settlements: string[] = [];
    const acknowledgement: MessageAcknowledgement = {
      ack: () => settlements.push("ack"),
      nack: () => settlements.push("nack"),
    };

    try {
      await subscription.onMessage({
        messageId: "msg_start_decided_001",
        messageType,
        version: 1,
        occurredAt: "2026-08-15T12:00:00.500Z",
        correlationId: "job_001",
        payload: subscription.parsePayload(payload),
      }, acknowledgement);
    } catch {
      acknowledgement.nack();
    }

    return settlements;
  }

  async subscribe<TPayload>(subscription: Subscription<TPayload>): Promise<() => Promise<void>> {
    const storedSubscription = subscription as unknown as Subscription<unknown>;
    this.subscriptions.set(subscription.routingKey, storedSubscription);
    this.subscribed.push(storedSubscription);

    return async () => {
      this.unsubscribed = true;
      this.unsubscribedRoutingKeys.push(subscription.routingKey);
    };
  }

  async close(): Promise<void> {
    this.closed = true;
  }

  async deliver(payload: unknown): Promise<void> {
    const subscription = [...this.subscriptions.values()].find(({ routingKey }) => routingKey.includes(".queue."));

    if (!subscription) {
      throw new Error("Worker is not subscribed");
    }

    const acknowledgement: MessageAcknowledgement = {
      ack: () => this.acknowledgements.push("ack"),
      nack: () => this.acknowledgements.push("nack"),
    };

    try {
      const parsedPayload = subscription.parsePayload(payload);
      await subscription.onMessage({
        messageId: "msg_001",
        messageType: "execution.requested",
        version: 1,
        occurredAt: "2026-08-15T12:00:00.000Z",
        correlationId: "job_001",
        payload: parsedPayload,
      }, acknowledgement);
    } catch {
      acknowledgement.nack();
    }
  }

  async deliverCancellation(
    payload: unknown,
    messageType = "execution.cancel.requested",
  ): Promise<void> {
    const subscription = [...this.subscriptions.values()]
      .find(({ routingKey }) => routingKey.endsWith(".execution.cancel.requested"));

    if (!subscription) {
      throw new Error("Worker is not subscribed to cancellations");
    }

    const acknowledgement: MessageAcknowledgement = {
      ack: () => this.acknowledgements.push("ack"),
      nack: () => this.acknowledgements.push("nack"),
    };

    try {
      const parsedPayload = subscription.parsePayload(payload);
      await subscription.onMessage({
        messageId: "msg_cancel_001",
        messageType,
        version: 1,
        occurredAt: "2026-08-15T12:00:01.000Z",
        correlationId: "job_001",
        payload: parsedPayload,
      }, acknowledgement);
    } catch {
      acknowledgement.nack();
    }
  }

  async deliverDrain(payload: unknown): Promise<void> {
    const subscription = [...this.subscriptions.values()]
      .find(({ routingKey }) => routingKey.endsWith(".drain"));

    if (!subscription) {
      throw new Error("Worker is not subscribed to drain commands");
    }

    const acknowledgement: MessageAcknowledgement = {
      ack: () => this.acknowledgements.push("ack"),
      nack: () => this.acknowledgements.push("nack"),
    };

    try {
      const parsedPayload = subscription.parsePayload(payload);
      await subscription.onMessage({
        messageId: "msg_drain_001",
        messageType: "worker.drain.requested",
        version: 1,
        occurredAt: "2026-08-25T12:00:00.000Z",
        correlationId: "wrk_001",
        payload: parsedPayload,
      }, acknowledgement);
    } catch {
      acknowledgement.nack();
    }
  }
}

class StartupGateTransport extends InMemoryWorkerTransport {
  connectCalls = 0;
  closeCalls = 0;
  readonly activeRoutingKeys = new Set<string>();
  private firstSubscription = true;
  private releaseFirstSubscription: (() => void) | undefined;
  private resolveFirstSubscriptionStarted: (() => void) | undefined;
  readonly firstSubscriptionStarted = new Promise<void>((resolve) => {
    this.resolveFirstSubscriptionStarted = resolve;
  });
  private readonly firstSubscriptionReleased = new Promise<void>((resolve) => {
    this.releaseFirstSubscription = resolve;
  });

  override async connect(): Promise<void> {
    this.connectCalls += 1;
    await super.connect();
  }

  override async subscribe<TPayload>(subscription: Subscription<TPayload>): Promise<() => Promise<void>> {
    if (this.firstSubscription) {
      this.firstSubscription = false;
      this.resolveFirstSubscriptionStarted?.();
      await this.firstSubscriptionReleased;
    }
    const unsubscribe = await super.subscribe(subscription);
    this.activeRoutingKeys.add(subscription.routingKey);
    return async () => {
      this.activeRoutingKeys.delete(subscription.routingKey);
      await unsubscribe();
    };
  }

  override async close(): Promise<void> {
    this.closeCalls += 1;
    this.activeRoutingKeys.clear();
    await super.close();
  }

  releaseStartup(): void {
    this.releaseFirstSubscription?.();
  }
}

const requestedExecution: ExecutionRequestedPayload = {
  executionId: "exe_001",
  jobId: "job_001",
  jobType: "email.send",
  queue: "emails",
  attempt: 2,
  timeoutMs: 30_000,
  leaseId: "lease_002",
  fencingToken: 2,
  payload: { recipient: "ada@example.com" },
};

describe("worker runtime", () => {
  it("emits the exact version 1 registration payload when it starts", async () => {
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", async () => null);
    await worker.start();
    await worker.shutdown();

    const registration = transport.published[0];

    expect(registration?.routingKey).toBe("project.prj_example.worker.registered");
    expect(registration?.message.payload).toEqual({
      workerId: expect.stringMatching(/^wrk_/),
      name: "email-worker",
      queues: ["emails"],
      capabilities: ["email.send"],
      runtimeVersion: process.version,
      protocolRevision: PROTOCOL_REVISION,
    });
  });

  it("consumes the work queue shared by the project, whatever the worker is called", async () => {
    const workQueueOf = async (name: string): Promise<string | undefined> => {
      const transport = new InMemoryWorkerTransport();
      const worker = createWorker({ projectId: "prj_example", name, queues: ["emails"], transport });

      worker.handle("email.send", async () => null);
      await worker.start();
      await worker.shutdown();

      return transport.subscribed
        .find(({ routingKey }) => routingKey === "project.prj_example.queue.emails")
        ?.queueName;
    };

    await expect(workQueueOf("email-worker")).resolves.toBe(workQueueName("prj_example", "emails"));
    await expect(workQueueOf("another-worker")).resolves.toBe("work.prj_example.emails");
  });

  it("finishes startup before a concurrent shutdown without reopening transport or leaving consumers", async () => {
    const transport = new StartupGateTransport();
    const worker = createWorker({
      projectId: "prj_startup_shutdown",
      name: "startup-shutdown-worker",
      queues: ["default"],
      transport,
    });

    const startup = worker.start();
    await transport.firstSubscriptionStarted;
    const shutdown = worker.shutdown();
    const concurrentStartup = worker.start();
    transport.releaseStartup();

    await expect(concurrentStartup).rejects.toThrow("Worker is draining");
    await Promise.all([startup, shutdown]);

    expect(worker.state()).toBe("STOPPED");
    expect(transport.connectCalls).toBe(1);
    expect(transport.closeCalls).toBe(1);
    expect(transport.activeRoutingKeys.size).toBe(0);
  });

  it("uses an ephemeral cancellation queue without changing execution queue defaults", async () => {
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    await worker.start();
    await worker.shutdown();

    const cancellation = transport.subscribed.find(({ routingKey }) =>
      routingKey.endsWith(".execution.cancel.requested")
    );
    const execution = transport.subscribed.find(({ routingKey }) => routingKey.includes(".queue."));
    expect(cancellation?.queueOptions).toEqual({ durable: false, exclusive: true, autoDelete: true });
    expect(execution?.queueOptions).toBeUndefined();
  });

  it("hands the trace context of the request to the handler, and nothing when the request has none", async () => {
    const transport = new InMemoryWorkerTransport();
    const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const seen: Array<string | undefined> = [];
    const worker = createWorker({ projectId: "prj_example", name: "email-worker", queues: ["emails"], transport });

    worker.handle("email.send", async (_payload, context) => {
      seen.push(context.traceparent);

      return null;
    });
    await worker.start();
    await transport.deliver({ ...requestedExecution, executionId: "exe_traced", traceparent });
    await transport.deliver({ ...requestedExecution, executionId: "exe_untraced" });
    await worker.shutdown();

    expect(seen).toEqual([traceparent, undefined]);
  });

  it("registers, executes a handler with its execution context, reports success, and shuts down", async () => {
    const transport = new InMemoryWorkerTransport();
    const publishedBeforeHandler: string[][] = [];
    const received: Array<Readonly<{ payload: ExecutionRequestedPayload["payload"]; executionId: string; jobId: string; attempt: number; fencingToken: number }>> = [];
    const handler = async (payload: ExecutionRequestedPayload["payload"], context: Readonly<{
      executionId: string;
      jobId: string;
      attempt: number;
      fencingToken: number;
      signal: AbortSignal;
      throwIfCancelled(): void;
    }>) => {
      publishedBeforeHandler.push(transport.published.map(({ message }) => message.messageType));
      received.push({
        payload,
        executionId: context.executionId,
        jobId: context.jobId,
        attempt: context.attempt,
        fencingToken: context.fencingToken,
      });

      return { delivered: true };
    };
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", handler);
    await worker.start();
    await transport.deliver(requestedExecution);
    await worker.shutdown();

    expect(transport.connected).toBe(true);
    expect(publishedBeforeHandler).toEqual([["worker.registered", "execution.started"]]);
    expect(received).toEqual([{
      payload: { recipient: "ada@example.com" },
      executionId: "exe_001",
      jobId: "job_001",
      attempt: 2,
      fencingToken: 2,
    }]);
    expect(transport.published.map(({ message }) => message.messageType)).toEqual([
      "worker.registered",
      "execution.started",
      "execution.succeeded",
    ]);
    expect(transport.published[1]?.message).toMatchObject({
      correlationId: "job_001",
      payload: {
        executionId: "exe_001",
        jobId: "job_001",
        workerId: expect.stringMatching(/^wrk_/),
        startedAt: expect.any(String),
      },
    });
    expect(transport.published[1]?.routingKey).toBe("project.prj_example.execution.started");
    expect(transport.published.at(-1)?.message).toMatchObject({
      payload: {
        executionId: "exe_001",
        result: { delivered: true },
      },
    });
    expect(transport.unsubscribed).toBe(true);
    expect(transport.closed).toBe(true);
  });

  it("nacks an invalid request without invoking its handler", async () => {
    const transport = new InMemoryWorkerTransport();
    let handlerCalls = 0;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", async () => {
      handlerCalls += 1;
      return null;
    });
    await worker.start();
    await transport.deliver({ ...requestedExecution, attempt: 0 });
    await worker.shutdown();

    expect(handlerCalls).toBe(0);
    expect(transport.acknowledgements).toEqual(["nack"]);
    expect(transport.published.map(({ message }) => message.messageType)).toEqual(["worker.registered"]);
  });

  it("reports an unsupported job type without invoking a handler", async () => {
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    await worker.start();
    await transport.deliver(requestedExecution);
    await worker.shutdown();

    expect(transport.published.map(({ message }) => message.messageType)).toEqual([
      "worker.registered",
      "execution.started",
      "execution.failed",
    ]);
    expect(transport.published.at(-1)?.message).toMatchObject({
      payload: {
        executionId: "exe_001",
        error: {
          type: "UnsupportedJobTypeError",
          message: `${UNSUPPORTED_JOB_TYPE}: email.send`,
          retryable: true,
        },
      },
    });
    expect(transport.acknowledgements).toEqual(["ack"]);
  });

  it("acks after execution.started is published and before the handler runs", async () => {
    const transport = new InMemoryWorkerTransport();
    const acknowledgementsSeenByHandler: string[][] = [];
    const publishedBeforeHandler: string[][] = [];
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", async () => {
      acknowledgementsSeenByHandler.push([...transport.acknowledgements]);
      publishedBeforeHandler.push(transport.published.map(({ message }) => message.messageType));
      return null;
    });
    await worker.start();
    await transport.deliver(requestedExecution);
    await worker.shutdown();

    expect(acknowledgementsSeenByHandler).toEqual([["ack"]]);
    expect(publishedBeforeHandler).toEqual([["worker.registered", "execution.started"]]);
  });

  it("aborts a cooperative handler without publishing a generic terminal report", async () => {
    const transport = new InMemoryWorkerTransport(1);
    let resolveStarted: (() => void) | undefined;
    const started = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });
    let observedAbort = false;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      reportRetryDelaysMs: [1],
      sleep: async () => undefined,
    });

    worker.handle("email.send", async (_, context) => {
      resolveStarted?.();
      await new Promise<void>((resolve) => context.signal.addEventListener("abort", () => resolve(), { once: true }));
      observedAbort = context.signal.aborted;
      return null;
    });
    await worker.start();
    const delivery = transport.deliver(requestedExecution);
    await started;
    const workerId = workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId;

    await transport.deliverCancellation({
      executionId: requestedExecution.executionId,
      jobId: requestedExecution.jobId,
      workerId,
      reason: "user_requested",
    } satisfies ExecutionCancelRequestedPayload);
    await delivery;
    await worker.shutdown();

    expect(observedAbort).toBe(true);
    expect(transport.acknowledgements).toEqual(["ack", "ack"]);
    expect(transport.published.map(({ message }) => message.messageType)).toEqual([
      "worker.registered",
      "execution.started",
      "execution.cancelled",
    ]);
    const reports = transport.publishAttempts.filter(({ message }) => message.messageType === "execution.cancelled");
    expect(reports).toHaveLength(2);
    expect(reports[0]?.message).toEqual(reports[1]?.message);
    expect(reports[0]?.message).toMatchObject({
      correlationId: requestedExecution.jobId,
      payload: {
        executionId: requestedExecution.executionId,
        completedAt: expect.any(String),
      },
    });
  });

  it("does not invoke the handler when cancellation arrives while execution.started is publishing", async () => {
    const transport = new InMemoryWorkerTransport();
    let resolvePublishEntered: (() => void) | undefined;
    let releaseStartedPublish: (() => void) | undefined;
    const publishEntered = new Promise<void>((resolve) => {
      resolvePublishEntered = resolve;
    });
    const startedPublishReleased = new Promise<void>((resolve) => {
      releaseStartedPublish = resolve;
    });
    transport.executionStartedPublishGate = {
      entered: () => resolvePublishEntered?.(),
      release: startedPublishReleased,
    };
    let handlerCalls = 0;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", async () => {
      handlerCalls += 1;
      return null;
    });
    await worker.start();
    const delivery = transport.deliver(requestedExecution);

    try {
      await publishEntered;
      const workerId = workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId;
      await transport.deliverCancellation({
        executionId: requestedExecution.executionId,
        jobId: requestedExecution.jobId,
        workerId,
        reason: "user_requested",
      } satisfies ExecutionCancelRequestedPayload);
    } finally {
      releaseStartedPublish?.();
      await delivery;
      await worker.shutdown();
    }

    expect(handlerCalls).toBe(0);
    expect(transport.published.some(({ message }) =>
      message.messageType === "execution.failed" || message.messageType === "execution.succeeded"
    )).toBe(false);
  });

  it("drops a duplicate delivery of an execution that is already active", async () => {
    const transport = new InMemoryWorkerTransport();
    let handlerCalls = 0;
    let resolveHandlerStarted: (() => void) | undefined;
    let releaseHandler: (() => void) | undefined;
    const handlerStarted = new Promise<void>((resolve) => {
      resolveHandlerStarted = resolve;
    });
    const handlerReleased = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", async () => {
      handlerCalls += 1;
      resolveHandlerStarted?.();
      await handlerReleased;
      return null;
    });
    await worker.start();
    const firstDelivery = transport.deliver(requestedExecution);

    try {
      await handlerStarted;
      await transport.deliver(requestedExecution);

      expect(transport.acknowledgements).toEqual(["ack", "ack"]);
      expect(transport.published.filter(({ message }) => message.messageType === "execution.started")).toHaveLength(1);
    } finally {
      releaseHandler?.();
      await firstDelivery;
      await worker.shutdown();
    }

    expect(handlerCalls).toBe(1);
    expect(transport.published.filter(({ message }) => message.messageType === "execution.succeeded")).toHaveLength(1);
  });

  it("acknowledges a rejected start without running the handler or reporting an outcome", async () => {
    const transport = new InMemoryWorkerTransport();
    transport.startDecision = ExecutionStartDecision.REJECTED;
    let handlerCalls = 0;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", async () => {
      handlerCalls += 1;
      return null;
    });
    await worker.start();
    await transport.deliver(requestedExecution);
    await worker.shutdown();

    expect(handlerCalls).toBe(0);
    expect(transport.acknowledgements).toEqual(["ack"]);
    expect(transport.published.map(({ message }) => message.messageType)).toEqual([
      "worker.registered",
      "execution.started",
    ]);
  });

  it("repeats the same execution.started until the control plane answers and only then runs the handler", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    transport.startDecision = undefined;
    let handlerCalls = 0;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      startDecisionTimeoutMs: 2_000,
    });

    try {
      worker.handle("email.send", async () => {
        handlerCalls += 1;
        return null;
      });
      await worker.start();
      const delivery = transport.deliver(requestedExecution);
      await vi.advanceTimersByTimeAsync(4_500);
      const startedReports = transport.published
        .filter(({ message }) => message.messageType === "execution.started")
        .map(({ message }) => message);
      const workerId = workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId;

      expect(startedReports).toHaveLength(3);
      expect(new Set(startedReports.map(({ messageId }) => messageId)).size).toBe(3);
      expect(new Set(startedReports.map(({ payload }) => JSON.stringify(payload))).size).toBe(1);
      expect(startedReports[0]?.payload).toMatchObject({ projectId: "prj_example", workerId });
      expect(handlerCalls).toBe(0);
      expect(transport.acknowledgements).toEqual([]);

      const decision = {
        executionId: requestedExecution.executionId,
        jobId: requestedExecution.jobId,
        workerId,
        decision: ExecutionStartDecision.ACCEPTED,
      } satisfies ExecutionStartDecidedPayload;
      await expect(transport.deliverStartDecision({ ...decision, workerId: "wrk_other" })).resolves.toEqual(["ack"]);
      expect(handlerCalls).toBe(0);
      await expect(transport.deliverStartDecision(decision, "execution.start.unknown")).resolves.toEqual(["nack"]);
      await expect(transport.deliverStartDecision({ ...decision, decision: "maybe" })).resolves.toEqual(["nack"]);
      expect(handlerCalls).toBe(0);
      await expect(transport.deliverStartDecision(decision)).resolves.toEqual(["ack"]);
      await delivery;

      expect(handlerCalls).toBe(1);
      expect(transport.acknowledgements).toEqual(["ack"]);
      await worker.shutdown();
    } finally {
      vi.useRealTimers();
    }
  });

  it("leaves an unanswered request unacknowledged when the grace period ends", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    transport.startDecision = undefined;
    let handlerCalls = 0;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      gracePeriodMs: 1_000,
      startDecisionTimeoutMs: 60_000,
    });

    try {
      worker.handle("email.send", async () => {
        handlerCalls += 1;
        return null;
      });
      await worker.start();
      const delivery = transport.deliver(requestedExecution);
      await vi.advanceTimersByTimeAsync(0);
      const shutdown = worker.shutdown();
      await vi.advanceTimersByTimeAsync(1_000);
      await shutdown;
      await delivery;

      expect(handlerCalls).toBe(0);
      expect(transport.acknowledgements).toEqual([]);
      expect(transport.published.map(({ message }) => message.messageType)).toEqual([
        "worker.registered",
        "execution.started",
      ]);
    } finally {
      vi.useRealTimers();
    }
  });

  it("nacks a mismatched cancellation message type without aborting", async () => {
    const transport = new InMemoryWorkerTransport();
    let resolveStarted: (() => void) | undefined;
    let releaseHandler: (() => void) | undefined;
    let signal: AbortSignal | undefined;
    const started = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });
    const released = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });
    let delivery: Promise<void> | undefined;

    try {
      worker.handle("email.send", async (_, context) => {
        signal = context.signal;
        resolveStarted?.();
        await released;
        return null;
      });
      await worker.start();
      delivery = transport.deliver(requestedExecution);
      await started;
      const workerId = workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId;

      await transport.deliverCancellation({
        executionId: requestedExecution.executionId,
        jobId: requestedExecution.jobId,
        workerId,
        reason: "user_requested",
      } satisfies ExecutionCancelRequestedPayload, "execution.started");

      expect(signal?.aborted).toBe(false);
      expect(transport.acknowledgements).toEqual(["ack", "nack"]);
    } finally {
      releaseHandler?.();
      await delivery;
      await worker.shutdown();
    }
  });

  it("exposes throwIfCancelled and suppresses its cancellation error", async () => {
    const transport = new InMemoryWorkerTransport();
    let resolveStarted: (() => void) | undefined;
    const started = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });
    let cancellationThrown = false;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", async (_, context) => {
      resolveStarted?.();
      await new Promise<void>((resolve) => context.signal.addEventListener("abort", () => resolve(), { once: true }));
      try {
        context.throwIfCancelled();
      } catch (error) {
        cancellationThrown = true;
        throw error;
      }
      return null;
    });
    await worker.start();
    const delivery = transport.deliver(requestedExecution);
    await started;
    const workerId = workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId;

    await transport.deliverCancellation({
      executionId: requestedExecution.executionId,
      jobId: requestedExecution.jobId,
      workerId,
      reason: "user_requested",
    } satisfies ExecutionCancelRequestedPayload);
    await delivery;
    await worker.shutdown();

    expect(cancellationThrown).toBe(true);
    expect(transport.published.some(({ message }) => message.messageType === "execution.failed")).toBe(false);
    expect(transport.published.filter(({ message }) => message.messageType === "execution.cancelled")).toHaveLength(1);
  });

  it("nacks an invalid cancellation message", async () => {
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    await worker.start();
    await transport.deliverCancellation({
      executionId: requestedExecution.executionId,
      jobId: requestedExecution.jobId,
      workerId: "wrk_invalid",
    });
    await worker.shutdown();

    expect(transport.acknowledgements).toEqual(["nack"]);
  });

  it("reports only safe fields and marks common errors as retryable", async () => {
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });
    const error = Object.assign(new Error("Delivery failed"), {
      environment: { DATABASE_URL: "postgres://secret" },
      process: { pid: 123 },
    });

    worker.handle("email.send", async () => {
      throw error;
    });
    await worker.start();
    await transport.deliver(requestedExecution);
    await worker.shutdown();

    expect(transport.published.at(-1)?.message).toMatchObject({
      messageType: "execution.failed",
      payload: {
        executionId: "exe_001",
        error: {
          type: "Error",
          message: "Delivery failed",
          retryable: true,
        },
      },
    });
    expect(transport.published.at(-1)?.message.payload).toEqual({
      executionId: "exe_001",
      completedAt: expect.any(String),
      error: {
        type: "Error",
        message: "Delivery failed",
        retryable: true,
      },
    });
  });

  it("marks NonRetryableError as non-retryable", async () => {
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });

    worker.handle("email.send", async () => {
      throw new NonRetryableError("Invalid recipient");
    });
    await worker.start();
    await transport.deliver(requestedExecution);
    await worker.shutdown();

    expect(transport.published.at(-1)?.message.payload).toEqual({
      executionId: "exe_001",
      completedAt: expect.any(String),
      error: {
        type: "NonRetryableError",
        message: "Invalid recipient",
        retryable: false,
      },
    });
  });

  it("heartbeats active leases while ready and stops heartbeats after shutdown", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    let releaseHandler: (() => void) | undefined;
    let resolveStarted: (() => void) | undefined;
    const handlerStarted = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });
    const handlerReleased = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      heartbeatIntervalMs: 10,
    });

    try {
      worker.handle("email.send", async () => {
        resolveStarted?.();
        await handlerReleased;
        return null;
      });
      await worker.start();
      const delivery = transport.deliver(requestedExecution);
      await handlerStarted;
      await vi.advanceTimersByTimeAsync(10);

      expect(transport.published.find(({ message }) => message.messageType === "worker.heartbeat")?.message.payload).toEqual({
        workerId: expect.stringMatching(/^wrk_/),
        timestamp: expect.any(String),
        activeExecutions: [{
          executionId: "exe_001",
          leaseId: "lease_002",
          fencingToken: 2,
        }],
      });

      releaseHandler?.();
      await delivery;
      await vi.advanceTimersByTimeAsync(10);
      const heartbeats = transport.published.filter(({ message }) => message.messageType === "worker.heartbeat");
      expect(heartbeats.at(-1)?.message.payload).toMatchObject({ activeExecutions: [] });

      await worker.shutdown();
      const publishedCount = transport.published.length;
      await vi.advanceTimersByTimeAsync(20);
      expect(transport.published).toHaveLength(publishedCount);
    } finally {
      await worker.shutdown();
      vi.useRealTimers();
    }
  });

  it("retries the same success report without executing the handler again", async () => {
    const transport = new InMemoryWorkerTransport(2);
    const delays: number[] = [];
    let handlerCalls = 0;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      reportRetryDelaysMs: [1, 2],
      sleep: async (delayMs) => {
        delays.push(delayMs);
      },
    });

    worker.handle("email.send", async () => {
      handlerCalls += 1;
      return { delivered: true };
    });
    await worker.start();
    await transport.deliver(requestedExecution);
    await worker.shutdown();

    const reports = transport.publishAttempts.filter(({ message }) => message.messageType === "execution.succeeded");
    expect(handlerCalls).toBe(1);
    expect(reports).toHaveLength(3);
    expect(new Set(reports.map(({ message }) => message.messageId))).toHaveLength(1);
    expect(reports.map(({ message }) => message.payload)).toEqual([
      reports[0]?.message.payload,
      reports[0]?.message.payload,
      reports[0]?.message.payload,
    ]);
    expect(delays).toEqual([1, 2]);
  });

  it("retries the same failure report without executing the handler again", async () => {
    const transport = new InMemoryWorkerTransport(1);
    let handlerCalls = 0;
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      reportRetryDelaysMs: [1],
      sleep: async () => undefined,
    });

    worker.handle("email.send", async () => {
      handlerCalls += 1;
      throw new Error("SMTP unavailable");
    });
    await worker.start();
    await transport.deliver(requestedExecution);
    await worker.shutdown();

    const reports = transport.publishAttempts.filter(({ message }) => message.messageType === "execution.failed");
    expect(handlerCalls).toBe(1);
    expect(reports).toHaveLength(2);
    expect(reports[0]?.message).toEqual(reports[1]?.message);
  });

  it("drains active work, keeps heartbeats running, and refuses new executions", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    let releaseHandler: (() => void) | undefined;
    let resolveStarted: (() => void) | undefined;
    let handlerCalls = 0;
    const handlerStarted = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });
    const handlerReleased = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    const listenerCount = process.listenerCount("SIGTERM");
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      heartbeatIntervalMs: 10,
      gracePeriodMs: 100,
    });

    try {
      worker.handle("email.send", async () => {
        handlerCalls += 1;
        resolveStarted?.();
        await handlerReleased;
        return { delivered: true };
      });
      await worker.start();
      expect(worker.state()).toBe("READY");
      expect(process.listenerCount("SIGTERM")).toBe(listenerCount + 1);

      const activeDelivery = transport.deliver(requestedExecution);
      await handlerStarted;
      const shutdown = worker.shutdown();
      expect(worker.state()).toBe("DRAINING");
      await transport.deliver({ ...requestedExecution, executionId: "exe_002", jobId: "job_002" });
      await vi.advanceTimersByTimeAsync(10);

      expect(handlerCalls).toBe(1);
      expect(transport.unsubscribed).toBe(true);
      expect(transport.published.some(({ message }) => message.messageType === "worker.heartbeat")).toBe(true);
      expect(transport.closed).toBe(false);

      releaseHandler?.();
      await activeDelivery;
      await shutdown;

      expect(worker.state()).toBe("STOPPED");
      expect(transport.closed).toBe(true);
      expect(process.listenerCount("SIGTERM")).toBe(listenerCount);
      expect(transport.published.at(-1)?.message.messageType).toBe("execution.succeeded");
    } finally {
      releaseHandler?.();
      await worker.shutdown();
      vi.useRealTimers();
    }
  });

  it("runs at most the configured number of handlers and holds extra deliveries unacknowledged", async () => {
    const transport = new InMemoryWorkerTransport();
    const releases: Array<() => void> = [];
    const started: string[] = [];
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      concurrency: 2,
    });

    try {
      worker.handle("email.send", async (_payload, context) => {
        started.push(context.executionId);
        await new Promise<void>((resolve) => {
          releases.push(resolve);
        });
        return { delivered: true };
      });
      await worker.start();
      const executionSubscription = transport.subscribed.find(({ routingKey }) => routingKey.includes(".queue."));
      expect(executionSubscription?.prefetch).toBe(2);

      const deliveries = ["exe_001", "exe_002", "exe_003"].map((executionId) =>
        transport.deliver({ ...requestedExecution, executionId, jobId: executionId.replace("exe", "job") }));
      await vi.waitFor(() => expect(started).toEqual(["exe_001", "exe_002"]));
      expect(transport.acknowledgements).toEqual(["ack", "ack"]);
      expect(transport.published.filter(({ message }) => message.messageType === "execution.started")).toHaveLength(2);

      releases[0]?.();
      await vi.waitFor(() => expect(started).toEqual(["exe_001", "exe_002", "exe_003"]));
      expect(transport.acknowledgements).toEqual(["ack", "ack", "ack"]);

      await vi.waitFor(() => expect(releases).toHaveLength(3));
      releases.forEach((release) => release());
      await Promise.all(deliveries);
      expect(transport.published.filter(({ message }) => message.messageType === "execution.succeeded")).toHaveLength(3);
    } finally {
      releases.forEach((release) => release());
      await worker.shutdown();
    }
  });

  it("releases deliveries waiting for a slot without running them when the worker drains", async () => {
    const transport = new InMemoryWorkerTransport();
    let releaseActive: (() => void) | undefined;
    const started: string[] = [];
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      concurrency: 1,
      gracePeriodMs: 1_000,
    });

    try {
      worker.handle("email.send", async (_payload, context) => {
        started.push(context.executionId);
        await new Promise<void>((resolve) => {
          releaseActive = resolve;
        });
        return { delivered: true };
      });
      await worker.start();
      const active = transport.deliver(requestedExecution);
      const waiting = transport.deliver({ ...requestedExecution, executionId: "exe_002", jobId: "job_002" });
      await vi.waitFor(() => expect(started).toEqual(["exe_001"]));

      const shutdown = worker.shutdown();
      await waiting;
      releaseActive?.();
      await active;
      await shutdown;

      expect(started).toEqual(["exe_001"]);
      expect(transport.acknowledgements).toEqual(["ack"]);
    } finally {
      releaseActive?.();
      await worker.shutdown();
    }
  });

  it("drains remotely without interrupting active work or accepting new executions", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    let releaseHandler: (() => void) | undefined;
    let resolveStarted: (() => void) | undefined;
    let handlerCalls = 0;
    const handlerStarted = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });
    const handlerReleased = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      heartbeatIntervalMs: 10,
      gracePeriodMs: 100,
    });

    try {
      worker.handle("email.send", async () => {
        handlerCalls += 1;
        resolveStarted?.();
        await handlerReleased;
        return { delivered: true };
      });
      await worker.start();
      const workerId = workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId;
      const activeDelivery = transport.deliver(requestedExecution);
      await handlerStarted;

      const firstDrain = transport.deliverDrain({ workerId, reason: "operator_requested" });
      const secondDrain = transport.deliverDrain({ workerId, reason: "operator_requested" });
      expect(worker.state()).toBe("DRAINING");

      const acknowledgementsBeforeNewExecution = transport.acknowledgements.length;
      await transport.deliver({ ...requestedExecution, executionId: "exe_002", jobId: "job_002" });
      await vi.advanceTimersByTimeAsync(10);

      expect(handlerCalls).toBe(1);
      expect(transport.acknowledgements).toHaveLength(acknowledgementsBeforeNewExecution);
      expect(transport.published.some(({ message }) => message.messageType === "worker.heartbeat")).toBe(true);
      expect(transport.closed).toBe(false);

      releaseHandler?.();
      await activeDelivery;
      await Promise.all([firstDrain, secondDrain]);

      expect(worker.state()).toBe("STOPPED");
      expect(transport.closed).toBe(true);
      expect(transport.published.at(-1)?.message.messageType).toBe("execution.succeeded");
    } finally {
      releaseHandler?.();
      await worker.shutdown();
      vi.useRealTimers();
    }
  });

  it("aborts and reports a retryable timeout exactly once", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });
    let handlerCalls = 0;

    try {
      worker.handle("email.send", async (_payload, context) => {
        handlerCalls += 1;
        await new Promise<void>((_resolve, reject) => {
          context.signal.addEventListener("abort", () => reject(context.signal.reason), { once: true });
        });
        return null;
      });
      await worker.start();
      const delivery = transport.deliver({ ...requestedExecution, timeoutMs: 30 });

      await vi.advanceTimersByTimeAsync(30);
      await delivery;

      expect(handlerCalls).toBe(1);
      expect(transport.published.filter(({ message }) => message.messageType === "execution.failed")).toHaveLength(1);
      expect(transport.published.at(-1)?.message).toMatchObject({
        messageType: "execution.failed",
        payload: {
          executionId: "exe_001",
          error: {
            type: "ExecutionTimeoutError",
            message: "Execution exceeded timeout of 30ms",
            retryable: true,
          },
        },
      });
      expect(transport.published.some(({ message }) => message.messageType === "execution.cancelled")).toBe(false);
      expect(transport.published.some(({ message }) => message.messageType === "execution.succeeded")).toBe(false);
      await worker.shutdown();
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      await worker.shutdown();
      vi.useRealTimers();
    }
  });

  it("consumes a legacy execution request using the v1 timeout fallback", async () => {
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });
    let handlerCalls = 0;
    const { timeoutMs: _timeoutMs, ...legacyRequest } = requestedExecution;

    worker.handle("email.send", async () => {
      handlerCalls += 1;
      return { timeoutMs: DEFAULT_EXECUTION_TIMEOUT_MS };
    });
    await worker.start();
    await transport.deliver(legacyRequest);
    await worker.shutdown();

    expect(handlerCalls).toBe(1);
    expect(transport.published.at(-1)?.message).toMatchObject({
      messageType: "execution.succeeded",
      payload: { result: { timeoutMs: DEFAULT_EXECUTION_TIMEOUT_MS } },
    });
  });

  it("reports one timeout when timeout wins before a later operator cancellation", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });
    let handlerCalls = 0;

    try {
      worker.handle("email.send", async (_payload, context) => {
        handlerCalls += 1;
        await new Promise<void>((_resolve, reject) => {
          context.signal.addEventListener("abort", () => reject(context.signal.reason), { once: true });
        });
        return null;
      });
      await worker.start();
      const workerId = workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId;
      const delivery = transport.deliver({ ...requestedExecution, timeoutMs: 30 });

      await vi.advanceTimersByTimeAsync(30);
      await transport.deliverCancellation({
        executionId: requestedExecution.executionId,
        jobId: requestedExecution.jobId,
        workerId,
        reason: "user_requested",
      });
      await delivery;

      expect(handlerCalls).toBe(1);
      expect(transport.published.filter(({ message }) => message.messageType === "execution.failed")).toHaveLength(1);
      expect(transport.published.some(({ message }) => message.messageType === "execution.cancelled")).toBe(false);
    } finally {
      await worker.shutdown();
      vi.useRealTimers();
    }
  });

  it("reports one success when the handler completes just before its deadline", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });
    let handlerCalls = 0;

    try {
      worker.handle("email.send", async () => {
        handlerCalls += 1;
        await new Promise<void>((resolve) => setTimeout(resolve, 29));
        return { delivered: true };
      });
      await worker.start();
      const delivery = transport.deliver({ ...requestedExecution, timeoutMs: 30 });

      await vi.advanceTimersByTimeAsync(29);
      await delivery;
      await vi.advanceTimersByTimeAsync(1);

      expect(handlerCalls).toBe(1);
      expect(transport.published.filter(({ message }) => message.messageType === "execution.succeeded")).toHaveLength(1);
      expect(transport.published.some(({ message }) => message.messageType === "execution.failed")).toBe(false);
    } finally {
      await worker.shutdown();
      vi.useRealTimers();
    }
  });

  it("retries the same timeout report without reexecuting the handler", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport(1);
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      reportRetryDelaysMs: [10],
    });
    let handlerCalls = 0;

    try {
      worker.handle("email.send", async (_payload, context) => {
        handlerCalls += 1;
        await new Promise<void>((_resolve, reject) => {
          context.signal.addEventListener("abort", () => reject(context.signal.reason), { once: true });
        });
        return null;
      });
      await worker.start();
      const delivery = transport.deliver({ ...requestedExecution, timeoutMs: 30 });

      await vi.advanceTimersByTimeAsync(30);
      await vi.advanceTimersByTimeAsync(10);
      await delivery;

      const reports = transport.publishAttempts.filter(({ message }) => message.messageType === "execution.failed");
      expect(handlerCalls).toBe(1);
      expect(reports).toHaveLength(2);
      expect(reports[0]?.message).toEqual(reports[1]?.message);
    } finally {
      await worker.shutdown();
      vi.useRealTimers();
    }
  });

  it("keeps operator cancellation distinct when its abort happens before timeout", async () => {
    vi.useFakeTimers();
    const transport = new InMemoryWorkerTransport();
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
    });
    let resolveStarted: (() => void) | undefined;
    const started = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });

    try {
      worker.handle("email.send", async () => {
        resolveStarted?.();
        await new Promise<void>(() => undefined);
        return null;
      });
      await worker.start();
      const delivery = transport.deliver({ ...requestedExecution, timeoutMs: 30 });
      await started;
      await transport.deliverCancellation({
        executionId: requestedExecution.executionId,
        jobId: requestedExecution.jobId,
        workerId: workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId,
        reason: "user_requested",
      });

      await vi.advanceTimersByTimeAsync(30);
      await delivery;

      expect(transport.published.filter(({ message }) => message.messageType === "execution.cancelled")).toHaveLength(1);
      expect(transport.published.some(({ message }) => message.messageType === "execution.failed")).toBe(false);
    } finally {
      await worker.shutdown();
      vi.useRealTimers();
    }
  });

  it("keeps cancellation consumption active while draining", async () => {
    const transport = new InMemoryWorkerTransport();
    let resolveStarted: (() => void) | undefined;
    const started = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      gracePeriodMs: 100,
    });

    worker.handle("email.send", async (_, context) => {
      resolveStarted?.();
      await new Promise<void>((resolve) => context.signal.addEventListener("abort", () => resolve(), { once: true }));
      return null;
    });
    await worker.start();
    const delivery = transport.deliver(requestedExecution);
    await started;
    const workerId = workerRegisteredPayloadSchema.parse(transport.published[0]?.message.payload).workerId;
    const cancellationRoutingKey = `project.prj_example.worker.${workerId}.execution.cancel.requested`;
    const shutdown = worker.shutdown();
    const earlyUnsubscriptions = [...transport.unsubscribedRoutingKeys];

    await transport.deliverCancellation({
      executionId: requestedExecution.executionId,
      jobId: requestedExecution.jobId,
      workerId,
      reason: "user_requested",
    } satisfies ExecutionCancelRequestedPayload);
    await delivery;
    await shutdown;

    expect(earlyUnsubscriptions).toContain("project.prj_example.queue.emails");
    expect(earlyUnsubscriptions).not.toContain(cancellationRoutingKey);
    expect(transport.unsubscribedRoutingKeys).toContain(cancellationRoutingKey);
  });

  it("forces shutdown after the grace period without terminating the host process", async () => {
    const transport = new InMemoryWorkerTransport();
    let releaseHandler: (() => void) | undefined;
    let resolveStarted: (() => void) | undefined;
    const handlerStarted = new Promise<void>((resolve) => {
      resolveStarted = resolve;
    });
    const handlerReleased = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });
    const worker = createWorker({
      projectId: "prj_example",
      name: "email-worker",
      queues: ["emails"],
      transport,
      gracePeriodMs: 5,
    });

    worker.handle("email.send", async () => {
      resolveStarted?.();
      await handlerReleased;
      return null;
    });
    await worker.start();
    const delivery = transport.deliver(requestedExecution);
    await handlerStarted;
    await worker.shutdown();

    expect(worker.state()).toBe("STOPPED");
    expect(transport.closed).toBe(true);
    expect(transport.published.some(({ message }) => message.messageType === "execution.succeeded")).toBe(false);

    releaseHandler?.();
    await delivery;
  });
});
