import { createControlPlane } from "./composition/control-plane.js";
import { loadEnvironment } from "./shared/config/environment.js";
import { installGracefulShutdown } from "./shared/lifecycle/graceful-shutdown.js";

const loadedEnvironment = loadEnvironment(process.env);

if (!loadedEnvironment.ok) {
  throw new Error(`Invalid environment: ${loadedEnvironment.errors.join("; ")}`);
}

const { environment } = loadedEnvironment;
const controlPlane = await createControlPlane(environment);
const { app } = controlPlane;

process.on("warning", (warning) => {
  app.log.warn({ err: warning }, "Background task reported a warning");
});

installGracefulShutdown({
  close: () => controlPlane.close(),
  exit: (code) => process.exit(code),
  logger: {
    info: (message) => app.log.info(message),
    error: (error, message) => app.log.error(error, message),
  },
  timeoutMs: environment.shutdownTimeoutMs,
});

await app.listen({ host: "0.0.0.0", port: environment.port });
controlPlane.start();
