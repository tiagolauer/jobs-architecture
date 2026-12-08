export type ShutdownSignal = "SIGTERM" | "SIGINT";

export type ShutdownLogger = Readonly<{
  info: (message: string) => void;
  error: (error: unknown, message: string) => void;
}>;

export type SignalSource = Readonly<{
  on: (signal: ShutdownSignal, listener: () => void) => unknown;
}>;

export type GracefulShutdownInput = Readonly<{
  close: () => Promise<void>;
  exit: (code: number) => void;
  logger: ShutdownLogger;
  timeoutMs?: number;
  signalSource?: SignalSource;
  signals?: readonly ShutdownSignal[];
}>;

export const DEFAULT_SHUTDOWN_TIMEOUT_MS = 30_000;

const DEFAULT_SIGNALS: readonly ShutdownSignal[] = ["SIGTERM", "SIGINT"];
const SUCCESS_EXIT_CODE = 0;
const FAILURE_EXIT_CODE = 1;

export const installGracefulShutdown = ({
  close,
  exit,
  logger,
  timeoutMs = DEFAULT_SHUTDOWN_TIMEOUT_MS,
  signalSource = process,
  signals = DEFAULT_SIGNALS,
}: GracefulShutdownInput): void => {
  let shuttingDown = false;

  const shutdown = (signal: ShutdownSignal): void => {
    if (shuttingDown) {
      return;
    }

    shuttingDown = true;
    logger.info(`Received ${signal}, shutting down`);
    const forcedExit = setTimeout(() => {
      logger.error(new Error(`Shutdown exceeded ${timeoutMs}ms`), "Forcing exit after shutdown timeout");
      exit(FAILURE_EXIT_CODE);
    }, timeoutMs);
    forcedExit.unref();

    close().then(
      () => {
        clearTimeout(forcedExit);
        exit(SUCCESS_EXIT_CODE);
      },
      (error: unknown) => {
        clearTimeout(forcedExit);
        logger.error(error, "Shutdown failed");
        exit(FAILURE_EXIT_CODE);
      },
    );
  };

  for (const signal of signals) {
    signalSource.on(signal, () => shutdown(signal));
  }
};
