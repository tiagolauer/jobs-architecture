import { EventEmitter } from "node:events";
import { afterEach, describe, expect, it, vi } from "vitest";
import { installGracefulShutdown } from "../src/shared/lifecycle/graceful-shutdown.js";

const createLogger = () => ({ info: vi.fn(), error: vi.fn() });

describe("graceful shutdown", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it.each(["SIGTERM", "SIGINT"] as const)("closes the application once and exits cleanly on %s", async (signal) => {
    const signalSource = new EventEmitter();
    const close = vi.fn(async () => undefined);
    const exit = vi.fn();
    const logger = createLogger();
    installGracefulShutdown({ close, exit, logger, signalSource });

    signalSource.emit(signal);
    signalSource.emit(signal);
    await vi.waitFor(() => expect(exit).toHaveBeenCalledWith(0));

    expect(close).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledTimes(1);
    expect(logger.info).toHaveBeenCalledWith(`Received ${signal}, shutting down`);
    expect(logger.error).not.toHaveBeenCalled();
  });

  it("exits with a failure code when closing fails", async () => {
    const signalSource = new EventEmitter();
    const failure = new Error("close failed");
    const exit = vi.fn();
    const logger = createLogger();
    installGracefulShutdown({ close: async () => Promise.reject(failure), exit, logger, signalSource });

    signalSource.emit("SIGTERM");
    await vi.waitFor(() => expect(exit).toHaveBeenCalledWith(1));

    expect(logger.error).toHaveBeenCalledWith(failure, "Shutdown failed");
  });

  it("forces a failure exit when closing exceeds the timeout", async () => {
    vi.useFakeTimers();
    const signalSource = new EventEmitter();
    const exit = vi.fn();
    const logger = createLogger();
    installGracefulShutdown({
      close: () => new Promise<void>(() => undefined),
      exit,
      logger,
      signalSource,
      timeoutMs: 5_000,
    });

    signalSource.emit("SIGTERM");
    await vi.advanceTimersByTimeAsync(4_999);
    expect(exit).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1);
    expect(exit).toHaveBeenCalledWith(1);
    expect(logger.error).toHaveBeenCalledWith(expect.any(Error), "Forcing exit after shutdown timeout");
  });
});
