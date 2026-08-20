import { afterEach, describe, expect, it, vi } from "vitest";
import type { SchedulerCoordinatorInput } from "../../src/scheduling/application/scheduler-coordinator.js";
import { SchedulerCoordinator } from "../../src/scheduling/application/scheduler-coordinator.js";

const createDeferred = <T>() => {
  let resolve: (value: T) => void = () => undefined;
  let reject: (reason: unknown) => void = () => undefined;
  const promise = new Promise<T>((promiseResolve, promiseReject) => {
    resolve = promiseResolve;
    reject = promiseReject;
  });

  return { promise, reject, resolve };
};

const createCoordinator = (
  options: Partial<Pick<SchedulerCoordinatorInput, "pollIntervalMs" | "batchSize" | "onCycle">> = {},
): SchedulerCoordinator => new SchedulerCoordinator({
  jobRepository: {} as SchedulerCoordinatorInput["jobRepository"],
  queueLookup: {} as SchedulerCoordinatorInput["queueLookup"],
  executionRepository: {} as SchedulerCoordinatorInput["executionRepository"],
  jobEventRepository: {} as SchedulerCoordinatorInput["jobEventRepository"],
  outboxRepository: {} as SchedulerCoordinatorInput["outboxRepository"],
  outboxService: {} as SchedulerCoordinatorInput["outboxService"],
  ...options,
});

describe("SchedulerCoordinator lifecycle", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("polls an empty scheduler once per default interval", async () => {
    vi.useFakeTimers();
    const onCycle = vi.fn();
    const coordinator = createCoordinator({ onCycle });
    const runOnce = vi.spyOn(coordinator, "runOnce").mockResolvedValue(0);

    coordinator.start();
    await vi.advanceTimersByTimeAsync(0);

    expect(runOnce).toHaveBeenCalledTimes(1);
    expect(onCycle).toHaveBeenLastCalledWith(0);

    await vi.advanceTimersByTimeAsync(999);
    expect(runOnce).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(1);
    expect(runOnce).toHaveBeenCalledTimes(2);

    await coordinator.stop();
  });

  it("processes and reports at most the configured batch size per cycle", async () => {
    vi.useFakeTimers();
    const onCycle = vi.fn();
    const coordinator = createCoordinator({ pollIntervalMs: 50, batchSize: 2, onCycle });
    const runOnce = vi.spyOn(coordinator, "runOnce")
      .mockResolvedValueOnce(1)
      .mockResolvedValueOnce(1)
      .mockResolvedValueOnce(1)
      .mockResolvedValue(0);

    coordinator.start();
    await vi.advanceTimersByTimeAsync(0);

    expect(runOnce).toHaveBeenCalledTimes(2);
    expect(onCycle).toHaveBeenNthCalledWith(1, 2);

    await vi.advanceTimersByTimeAsync(50);

    expect(runOnce).toHaveBeenCalledTimes(4);
    expect(onCycle).toHaveBeenNthCalledWith(2, 1);

    await coordinator.stop();
  });

  it("defaults to one hundred jobs per cycle", async () => {
    vi.useFakeTimers();
    const onCycle = vi.fn();
    const coordinator = createCoordinator({ onCycle });
    const runOnce = vi.spyOn(coordinator, "runOnce").mockResolvedValue(1);

    coordinator.start();
    await vi.advanceTimersByTimeAsync(0);

    expect(runOnce).toHaveBeenCalledTimes(100);
    expect(onCycle).toHaveBeenCalledWith(100);

    await coordinator.stop();
  });

  it("does not overlap cycles and waits for the active cycle during shutdown", async () => {
    vi.useFakeTimers();
    const deferred = createDeferred<number>();
    const onCycle = vi.fn();
    const coordinator = createCoordinator({ pollIntervalMs: 10, onCycle });
    const runOnce = vi.spyOn(coordinator, "runOnce")
      .mockReturnValueOnce(deferred.promise)
      .mockResolvedValue(0);

    coordinator.start();
    await vi.advanceTimersByTimeAsync(0);
    await vi.advanceTimersByTimeAsync(100);

    expect(runOnce).toHaveBeenCalledTimes(1);

    let stopped = false;
    const stopping = coordinator.stop().then(() => {
      stopped = true;
    });
    await Promise.resolve();

    expect(stopped).toBe(false);

    deferred.resolve(1);
    await stopping;

    expect(runOnce).toHaveBeenCalledTimes(2);
    expect(onCycle).toHaveBeenCalledWith(1);

    await vi.advanceTimersByTimeAsync(100);
    expect(runOnce).toHaveBeenCalledTimes(2);
  });

  it("reports an active cycle failure and stops without scheduling another cycle", async () => {
    vi.useFakeTimers();
    const deferred = createDeferred<number>();
    const error = new Error("Scheduler cycle failed");
    const warning = vi.spyOn(process, "emitWarning").mockImplementation(() => undefined);
    const coordinator = createCoordinator({ pollIntervalMs: 10 });
    const runOnce = vi.spyOn(coordinator, "runOnce").mockReturnValueOnce(deferred.promise);

    coordinator.start();
    await vi.advanceTimersByTimeAsync(0);
    const stopping = coordinator.stop();

    deferred.reject(error);

    await expect(stopping).resolves.toBeUndefined();
    expect(warning).toHaveBeenCalledWith(error);

    await vi.advanceTimersByTimeAsync(100);
    expect(runOnce).toHaveBeenCalledTimes(1);
  });
});
