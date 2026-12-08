import { randomUUID } from "node:crypto";
import {
  executionCancelRequestedPayloadSchema,
  executionRequestedPayloadSchema,
  executionStartDecidedPayloadSchema,
  executionStartDecisionRoutingKey,
  ExecutionStartDecision,
  PROTOCOL_REVISION,
  workQueueName,
  type ExecutionCancelRequestedPayload,
  type ExecutionCancelledMessage,
  type ExecutionFailedMessage,
  type ExecutionFailedPayload,
  type ExecutionRequestedPayload,
  type ExecutionStartDecidedPayload,
  type ExecutionStartedMessage,
  type ExecutionSucceededMessage,
  type JsonValue,
  type MessageAcknowledgement,
  type MessageEnvelope,
  type WorkerHeartbeatMessage,
  type WorkerRegisteredMessage,
} from "@jobs-architecture/protocol";
import { HandlerRegistry, type ExecutionContext, type JobHandler } from "./handler-registry.js";
import { ExecutionTimeoutError, NonRetryableError } from "./errors.js";
import { ExecutionSlots } from "./execution-slots.js";
import {
  executionCancellationRoutingKey,
  executionEventRoutingKey,
  executionRoutingKey,
  type WorkerTransport,
  workerDrainRoutingKey,
  workerHeartbeatRoutingKey,
  workerRegistrationRoutingKey,
} from "./transport.js";

export type WorkerState = "READY" | "DRAINING" | "STOPPED";

export type WorkerRuntimeOptions = Readonly<{
  workerId: string;
  projectId: string;
  name: string;
  queues: readonly string[];
  registry: HandlerRegistry;
  transport: WorkerTransport;
  concurrency?: number;
  heartbeatIntervalMs?: number;
  gracePeriodMs?: number;
  reportRetryDelaysMs?: readonly number[];
  startDecisionTimeoutMs?: number;
  sleep?: (delayMs: number) => Promise<void>;
  now?: () => Date;
}>;

const workerCancellationQueueName = (projectId: string, workerId: string): string =>
  `worker.${projectId}.${workerId}.cancellations`;

const workerDrainQueueName = (projectId: string, workerId: string): string =>
  `worker.${projectId}.${workerId}.drain`;

const workerStartDecisionQueueName = (projectId: string, workerId: string): string =>
  `worker.${projectId}.${workerId}.start-decisions`;

const UNKNOWN_ERROR_TYPE = "UnknownError";
const UNKNOWN_ERROR_MESSAGE = "Unknown error";
const DEFAULT_HEARTBEAT_INTERVAL_MS = 10_000;
const DEFAULT_GRACE_PERIOD_MS = 30_000;
const DEFAULT_REPORT_RETRY_DELAYS_MS = [1_000, 2_000, 4_000, 8_000, 10_000] as const;
const DEFAULT_START_DECISION_TIMEOUT_MS = 5_000;

type ActiveExecution = Readonly<{
  executionId: string;
  leaseId: string;
  fencingToken: number;
}>;

type WorkerDrainRequestedPayload = Readonly<{
  workerId: string;
  reason: "operator_requested";
}>;

const parseWorkerDrainRequestedPayload = (payload: unknown): WorkerDrainRequestedPayload => {
  if (
    typeof payload !== "object"
    || payload === null
    || !("workerId" in payload)
    || typeof payload.workerId !== "string"
    || !("reason" in payload)
    || payload.reason !== "operator_requested"
    || Object.keys(payload).length !== 2
  ) {
    throw new Error("Invalid worker drain request");
  }

  return { workerId: payload.workerId, reason: payload.reason };
};

const serializeError = (error: unknown): ExecutionFailedPayload["error"] => {
  if (!(error instanceof Error)) {
    return { type: UNKNOWN_ERROR_TYPE, message: UNKNOWN_ERROR_MESSAGE, retryable: true };
  }

  return {
    type: error.name || "Error",
    message: error.message || UNKNOWN_ERROR_MESSAGE,
    retryable: !(error instanceof NonRetryableError),
  };
};

const defaultSleep = async (delayMs: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, delayMs));

export class WorkerRuntime {
  private readonly executionUnsubscribeHandlers: Array<() => Promise<void>> = [];
  private readonly activeExecutions = new Map<string, ActiveExecution>();
  private readonly executionControllers = new Map<string, AbortController>();
  private readonly pendingStartDecisions = new Map<string, (decision: ExecutionStartDecision) => void>();
  private readonly activeTasks = new Set<Promise<void>>();
  private readonly heartbeatIntervalMs: number;
  private readonly gracePeriodMs: number;
  private readonly reportRetryDelaysMs: readonly number[];
  private readonly startDecisionTimeoutMs: number;
  private readonly sleep: (delayMs: number) => Promise<void>;
  private readonly now: () => Date;
  private readonly executionSlots: ExecutionSlots;
  private stateValue: WorkerState = "STOPPED";
  private connected = false;
  private heartbeatInterval: ReturnType<typeof setInterval> | undefined;
  private activeHeartbeat: Promise<void> | undefined;
  private shutdownController = new AbortController();
  private startupPromise: Promise<void> | undefined;
  private shutdownPromise: Promise<void> | undefined;
  private shutdownRequested = false;
  private cancellationUnsubscribeHandler: (() => Promise<void>) | undefined;
  private drainUnsubscribeHandler: (() => Promise<void>) | undefined;
  private startDecisionUnsubscribeHandler: (() => Promise<void>) | undefined;
  private signalHandlerInstalled = false;

  constructor(private readonly options: WorkerRuntimeOptions) {
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS;
    this.gracePeriodMs = options.gracePeriodMs ?? DEFAULT_GRACE_PERIOD_MS;
    this.reportRetryDelaysMs = options.reportRetryDelaysMs?.length
      ? options.reportRetryDelaysMs
      : DEFAULT_REPORT_RETRY_DELAYS_MS;
    this.startDecisionTimeoutMs = options.startDecisionTimeoutMs ?? DEFAULT_START_DECISION_TIMEOUT_MS;
    this.sleep = options.sleep ?? defaultSleep;
    this.now = options.now ?? (() => new Date());
    this.executionSlots = new ExecutionSlots(options.concurrency ?? Number.POSITIVE_INFINITY);
  }

  get state(): WorkerState {
    return this.stateValue;
  }

  async start(): Promise<void> {
    if (this.stateValue === "DRAINING" || this.shutdownRequested) {
      throw new Error("Worker is draining");
    }

    if (this.startupPromise) {
      return this.startupPromise;
    }

    if (this.stateValue === "READY") {
      return;
    }

    this.shutdownController = new AbortController();
    const startup = this.startRuntime();
    this.startupPromise = startup;

    try {
      await startup;
    } finally {
      if (this.startupPromise === startup) {
        this.startupPromise = undefined;
      }
    }
  }

  private async startRuntime(): Promise<void> {
    await this.options.transport.connect();
    this.connected = true;

    try {
      this.stateValue = "READY";

      const unsubscribeCancellation = await this.options.transport.subscribe<ExecutionCancelRequestedPayload>({
        queueName: workerCancellationQueueName(this.options.projectId, this.options.workerId),
        routingKey: executionCancellationRoutingKey(this.options.projectId, this.options.workerId),
        queueOptions: { durable: false, exclusive: true, autoDelete: true },
        parsePayload: (payload) => executionCancelRequestedPayloadSchema.parse(payload),
        onMessage: async (message, acknowledgement) => {
          if (message.messageType !== "execution.cancel.requested") {
            acknowledgement.nack();
            return;
          }
          await this.cancel(message.payload, acknowledgement);
        },
      });
      this.cancellationUnsubscribeHandler = unsubscribeCancellation;

      const unsubscribeDrain = await this.options.transport.subscribe<WorkerDrainRequestedPayload>({
        queueName: workerDrainQueueName(this.options.projectId, this.options.workerId),
        routingKey: workerDrainRoutingKey(this.options.projectId, this.options.workerId),
        queueOptions: { durable: false, exclusive: true, autoDelete: true },
        parsePayload: parseWorkerDrainRequestedPayload,
        onMessage: async (message, acknowledgement) => {
          if (message.messageType !== "worker.drain.requested" || message.payload.workerId !== this.options.workerId) {
            acknowledgement.nack();
            return;
          }
          acknowledgement.ack();
          await this.shutdown();
        },
      });
      this.drainUnsubscribeHandler = unsubscribeDrain;

      const unsubscribeStartDecisions = await this.options.transport.subscribe<ExecutionStartDecidedPayload>({
        queueName: workerStartDecisionQueueName(this.options.projectId, this.options.workerId),
        routingKey: executionStartDecisionRoutingKey(this.options.projectId, this.options.workerId),
        queueOptions: { durable: false, exclusive: true, autoDelete: true },
        parsePayload: (payload) => executionStartDecidedPayloadSchema.parse(payload),
        onMessage: async (message, acknowledgement) => {
          if (message.messageType !== "execution.start.decided") {
            acknowledgement.nack();
            return;
          }
          if (message.payload.workerId === this.options.workerId) {
            this.pendingStartDecisions.get(message.payload.executionId)?.(message.payload.decision);
          }
          acknowledgement.ack();
        },
      });
      this.startDecisionUnsubscribeHandler = unsubscribeStartDecisions;

      for (const queue of this.options.queues) {
        const unsubscribe = await this.options.transport.subscribe<ExecutionRequestedPayload>({
          queueName: workQueueName(this.options.projectId, queue),
          routingKey: executionRoutingKey(this.options.projectId, queue),
          prefetch: this.options.concurrency,
          parsePayload: (payload) => executionRequestedPayloadSchema.parse(payload),
          onMessage: async (message, acknowledgement) => this.accept(message.payload, acknowledgement),
        });
        this.executionUnsubscribeHandlers.push(unsubscribe);
      }

      this.installSignalHandler();
      this.heartbeatInterval = setInterval(() => this.scheduleHeartbeat(), this.heartbeatIntervalMs);
      await this.register();
    } catch (error) {
      try {
        await this.drain();
      } catch (shutdownError) {
        throw new AggregateError([error, shutdownError], "Worker startup and cleanup failed");
      }
      throw error;
    }
  }

  async shutdown(): Promise<void> {
    if (this.shutdownPromise) {
      return this.shutdownPromise;
    }

    if (this.stateValue === "STOPPED" && !this.connected && !this.startupPromise) {
      return;
    }

    this.shutdownRequested = true;
    if (!this.startupPromise) {
      this.stateValue = "DRAINING";
    }
    this.shutdownPromise = this.finishShutdown();

    try {
      await this.shutdownPromise;
    } finally {
      this.shutdownPromise = undefined;
      this.shutdownRequested = false;
    }
  }

  private async finishShutdown(): Promise<void> {
    const startup = this.startupPromise;
    if (startup) {
      await startup;
    }
    await this.drain();
  }

  private async drain(): Promise<void> {
    this.stateValue = "DRAINING";
    this.removeSignalHandler();
    const executionUnsubscribeHandlers = this.executionUnsubscribeHandlers.splice(0);
    const executionUnsubscribeResults = await Promise.allSettled(
      executionUnsubscribeHandlers.map(async (unsubscribe) => unsubscribe()),
    );
    this.executionSlots.rejectWaiters();
    const drained = await this.waitForActiveTasks();

    if (!drained) {
      this.shutdownController.abort();
    }

    const cancellationUnsubscribeHandler = this.cancellationUnsubscribeHandler;
    this.cancellationUnsubscribeHandler = undefined;
    const cancellationUnsubscribeResults = cancellationUnsubscribeHandler
      ? await Promise.allSettled([cancellationUnsubscribeHandler()])
      : [];

    const drainUnsubscribeHandler = this.drainUnsubscribeHandler;
    this.drainUnsubscribeHandler = undefined;
    const drainUnsubscribeResults = drainUnsubscribeHandler
      ? await Promise.allSettled([drainUnsubscribeHandler()])
      : [];

    const startDecisionUnsubscribeHandler = this.startDecisionUnsubscribeHandler;
    this.startDecisionUnsubscribeHandler = undefined;
    const startDecisionUnsubscribeResults = startDecisionUnsubscribeHandler
      ? await Promise.allSettled([startDecisionUnsubscribeHandler()])
      : [];

    this.stopHeartbeat();
    this.stateValue = "STOPPED";
    this.shutdownController.abort();

    let closeResult: PromiseSettledResult<void> = { status: "fulfilled", value: undefined };
    if (this.connected) {
      try {
        await this.options.transport.close();
      } catch (reason) {
        closeResult = { status: "rejected", reason };
      }
      this.connected = false;
    }
    await this.activeHeartbeat;

    const failures = [
      ...executionUnsubscribeResults,
      ...cancellationUnsubscribeResults,
      ...drainUnsubscribeResults,
      ...startDecisionUnsubscribeResults,
      closeResult,
    ]
      .filter((result): result is PromiseRejectedResult => result.status === "rejected")
      .map((result) => result.reason);
    if (failures.length > 0) {
      throw new AggregateError(failures, "Worker shutdown failed");
    }
  }

  private accept(request: ExecutionRequestedPayload, acknowledgement: MessageAcknowledgement): Promise<void> {
    if (this.stateValue !== "READY") {
      return Promise.resolve();
    }

    const task = this.executeWithinSlot(request, acknowledgement);
    this.activeTasks.add(task);
    void task.then(
      () => this.activeTasks.delete(task),
      () => this.activeTasks.delete(task),
    );
    return task;
  }

  private async executeWithinSlot(
    request: ExecutionRequestedPayload,
    acknowledgement: MessageAcknowledgement,
  ): Promise<void> {
    if (!await this.executionSlots.acquire()) {
      return;
    }

    try {
      if (this.stateValue === "READY") {
        await this.execute(request, acknowledgement);
      }
    } finally {
      this.executionSlots.release();
    }
  }

  private cancel(request: ExecutionCancelRequestedPayload, acknowledgement: MessageAcknowledgement): Promise<void> {
    if (request.workerId === this.options.workerId) {
      this.executionControllers.get(request.executionId)?.abort();
    }
    acknowledgement.ack();
    return Promise.resolve();
  }

  private async waitForActiveTasks(): Promise<boolean> {
    if (this.activeTasks.size === 0) {
      return true;
    }

    let timeout: ReturnType<typeof setTimeout> | undefined;
    const graceExpired = new Promise<false>((resolve) => {
      timeout = setTimeout(() => resolve(false), this.gracePeriodMs);
    });
    const tasksSettled = Promise.allSettled([...this.activeTasks]).then(() => true as const);
    const drained = await Promise.race([tasksSettled, graceExpired]);

    if (timeout) {
      clearTimeout(timeout);
    }
    return drained;
  }

  private installSignalHandler(): void {
    if (this.signalHandlerInstalled) {
      return;
    }

    process.on("SIGTERM", this.handleSigterm);
    this.signalHandlerInstalled = true;
  }

  private removeSignalHandler(): void {
    if (!this.signalHandlerInstalled) {
      return;
    }

    process.off("SIGTERM", this.handleSigterm);
    this.signalHandlerInstalled = false;
  }

  private readonly handleSigterm = (): void => {
    void this.shutdown().catch((error: unknown) => {
      process.emitWarning(error instanceof Error ? error : new Error(String(error)));
    });
  };

  private stopHeartbeat(): void {
    if (!this.heartbeatInterval) {
      return;
    }

    clearInterval(this.heartbeatInterval);
    this.heartbeatInterval = undefined;
  }

  private async register(): Promise<void> {
    const registeredAt = this.now().toISOString();
    const message: WorkerRegisteredMessage = {
      messageId: randomUUID(),
      messageType: "worker.registered",
      version: 1,
      occurredAt: registeredAt,
      correlationId: this.options.projectId,
      payload: {
        workerId: this.options.workerId,
        name: this.options.name,
        queues: this.options.queues,
        capabilities: this.options.registry.capabilities,
        runtimeVersion: process.version,
        protocolRevision: PROTOCOL_REVISION,
      },
    };
    await this.options.transport.publish(workerRegistrationRoutingKey(this.options.projectId), message);
  }

  private async execute(request: ExecutionRequestedPayload, acknowledgement: MessageAcknowledgement): Promise<void> {
    if (this.executionControllers.has(request.executionId)) {
      acknowledgement.ack();
      return;
    }

    const controller = new AbortController();
    const context: ExecutionContext = {
      executionId: request.executionId,
      jobId: request.jobId,
      attempt: request.attempt,
      fencingToken: request.fencingToken,
      ...(request.traceparent === undefined ? {} : { traceparent: request.traceparent }),
      signal: controller.signal,
      throwIfCancelled: () => controller.signal.throwIfAborted(),
    };
    this.executionControllers.set(request.executionId, controller);
    try {
      const decision = await this.requestStart(request);
      if (!decision) {
        return;
      }

      acknowledgement.ack();
      if (decision === ExecutionStartDecision.REJECTED) {
        return;
      }

      this.activeExecutions.set(request.executionId, {
        executionId: request.executionId,
        leaseId: request.leaseId,
        fencingToken: request.fencingToken,
      });

      let handler: JobHandler;
      try {
        handler = this.options.registry.get(request.jobType);
      } catch (error) {
        if (await this.reportCancellationIfAborted(request, controller.signal)) {
          return;
        }
        await this.reportFailure(request, error);
        return;
      }

      if (await this.reportCancellationIfAborted(request, controller.signal)) {
        return;
      }

      let result: JsonValue;
      let timeout: ReturnType<typeof setTimeout> | undefined;
      try {
        const timedOut = new Promise<never>((_resolve, reject) => {
          timeout = setTimeout(() => {
            const error = new ExecutionTimeoutError(request.timeoutMs);
            controller.abort(error);
            reject(error);
          }, request.timeoutMs);
        });
        result = await Promise.race([handler(request.payload, context), timedOut]);
      } catch (error) {
        const timeoutError = controller.signal.reason instanceof ExecutionTimeoutError
          ? controller.signal.reason
          : undefined;
        if (timeoutError) {
          await this.reportFailure(request, timeoutError);
          return;
        }
        if (await this.reportCancellationIfAborted(request, controller.signal)) {
          return;
        }
        await this.reportFailure(request, error);
        return;
      } finally {
        if (timeout) {
          clearTimeout(timeout);
        }
      }

      if (await this.reportCancellationIfAborted(request, controller.signal)) {
        return;
      }

      await this.reportSuccess(request.executionId, request.jobId, result);
    } finally {
      this.executionControllers.delete(request.executionId);
      this.activeExecutions.delete(request.executionId);
    }
  }

  private async requestStart(request: ExecutionRequestedPayload): Promise<ExecutionStartDecision | undefined> {
    const startedAt = this.now().toISOString();
    const decided = new Promise<ExecutionStartDecision>((resolve) => {
      this.pendingStartDecisions.set(request.executionId, resolve);
    });

    try {
      while (!this.shutdownController.signal.aborted) {
        await this.reportStarted(request.executionId, request.jobId, startedAt);
        const decision = await this.waitForStartDecision(decided);
        if (decision) {
          return decision;
        }
      }

      return undefined;
    } finally {
      this.pendingStartDecisions.delete(request.executionId);
    }
  }

  private async waitForStartDecision(
    decided: Promise<ExecutionStartDecision>,
  ): Promise<ExecutionStartDecision | undefined> {
    const signal = this.shutdownController.signal;
    let timeout: ReturnType<typeof setTimeout> | undefined;
    let stopWaiting: (() => void) | undefined;
    const unanswered = new Promise<undefined>((resolve) => {
      stopWaiting = () => resolve(undefined);
      timeout = setTimeout(stopWaiting, this.startDecisionTimeoutMs);
      signal.addEventListener("abort", stopWaiting, { once: true });
    });

    try {
      return await Promise.race([decided, unanswered]);
    } finally {
      if (timeout) {
        clearTimeout(timeout);
      }
      if (stopWaiting) {
        signal.removeEventListener("abort", stopWaiting);
      }
    }
  }

  private scheduleHeartbeat(): void {
    if (this.stateValue === "STOPPED" || this.activeHeartbeat) {
      return;
    }

    const heartbeat = this.reportHeartbeat().catch((error: unknown) => {
      process.emitWarning(error instanceof Error ? error : new Error(String(error)));
    });
    this.activeHeartbeat = heartbeat;
    void heartbeat.finally(() => {
      if (this.activeHeartbeat === heartbeat) {
        this.activeHeartbeat = undefined;
      }
    });
  }

  private async reportHeartbeat(): Promise<void> {
    const timestamp = this.now().toISOString();
    const message: WorkerHeartbeatMessage = {
      messageId: randomUUID(),
      messageType: "worker.heartbeat",
      version: 1,
      occurredAt: timestamp,
      correlationId: this.options.projectId,
      payload: {
        workerId: this.options.workerId,
        timestamp,
        activeExecutions: [...this.activeExecutions.values()],
      },
    };
    await this.options.transport.publish(workerHeartbeatRoutingKey(this.options.projectId), message);
  }

  private async reportStarted(executionId: string, jobId: string, startedAt: string): Promise<void> {
    const message: ExecutionStartedMessage = {
      messageId: randomUUID(),
      messageType: "execution.started",
      version: 1,
      occurredAt: startedAt,
      correlationId: jobId,
      payload: {
        executionId,
        jobId,
        projectId: this.options.projectId,
        workerId: this.options.workerId,
        startedAt,
      },
    };
    await this.options.transport.publish(executionEventRoutingKey(this.options.projectId, message.messageType), message);
  }

  private async reportSuccess(executionId: string, jobId: string, result: JsonValue): Promise<void> {
    const completedAt = this.now().toISOString();
    const message: ExecutionSucceededMessage = {
      messageId: randomUUID(),
      messageType: "execution.succeeded",
      version: 1,
      occurredAt: completedAt,
      correlationId: jobId,
      payload: {
        executionId,
        completedAt,
        result,
      },
    };
    await this.publishTerminalReport(message);
  }

  private async reportCancellationIfAborted(
    request: ExecutionRequestedPayload,
    signal: AbortSignal,
  ): Promise<boolean> {
    if (!signal.aborted) {
      return false;
    }

    const completedAt = this.now().toISOString();
    const message: ExecutionCancelledMessage = {
      messageId: randomUUID(),
      messageType: "execution.cancelled",
      version: 1,
      occurredAt: completedAt,
      correlationId: request.jobId,
      payload: {
        executionId: request.executionId,
        completedAt,
      },
    };
    await this.publishTerminalReport(message);
    return true;
  }

  private async reportFailure(request: ExecutionRequestedPayload, error: unknown): Promise<void> {
    const completedAt = this.now().toISOString();
    const message: ExecutionFailedMessage = {
      messageId: randomUUID(),
      messageType: "execution.failed",
      version: 1,
      occurredAt: completedAt,
      correlationId: request.jobId,
      payload: {
        executionId: request.executionId,
        completedAt,
        error: serializeError(error),
      },
    };
    await this.publishTerminalReport(message);
  }

  private async publishTerminalReport(message: MessageEnvelope<unknown, string>): Promise<void> {
    const routingKey = executionEventRoutingKey(this.options.projectId, message.messageType);
    let failureCount = 0;

    while (!this.shutdownController.signal.aborted) {
      try {
        await this.options.transport.publish(routingKey, message);
        return;
      } catch {
        const delayIndex = Math.min(failureCount, this.reportRetryDelaysMs.length - 1);
        failureCount += 1;
        await this.waitForRetry(this.reportRetryDelaysMs[delayIndex] ?? 10_000);
      }
    }
  }

  private async waitForRetry(delayMs: number): Promise<void> {
    const signal = this.shutdownController.signal;
    if (signal.aborted) {
      return;
    }

    let abortRetry: (() => void) | undefined;
    const aborted = new Promise<void>((resolve) => {
      abortRetry = () => resolve();
      signal.addEventListener("abort", abortRetry, { once: true });
    });
    await Promise.race([this.sleep(delayMs), aborted]);
    if (abortRetry) {
      signal.removeEventListener("abort", abortRetry);
    }
  }
}
