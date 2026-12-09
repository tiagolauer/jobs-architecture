import { buildApp } from "../app.js";
import { createExecutionCoordinator } from "../executions/application/execution-coordinator.js";
import { controlPlaneMigrations } from "../migrations.js";
import { PostgresPlatformStateReader } from "../observability/infrastructure/postgres-platform-state-reader.js";
import { PrometheusMetrics } from "../observability/infrastructure/prometheus-metrics.js";
import { createProjectApiKeyLookup } from "../projects/application/find-project-by-api-key.js";
import { createDatabase } from "../shared/database/factory.js";
import { migrate } from "../shared/database/migrate.js";
import { NotificationChannel } from "../shared/database/notification-channels.js";
import { PostgresNotificationListener } from "../shared/database/postgres-notification-listener.js";
import type { Database } from "../shared/database/types.js";
import { RabbitMqMessageBus } from "../shared/messaging/rabbitmq-message-bus.js";
import { createControlPlaneMessageSigner } from "../workers/application/sign-control-plane-message.js";
import { createBackgroundProcesses, inStartOrder, type ControlPlaneProcesses } from "./background-processes.js";
import { subscribeConsumers } from "./consumers.js";
import {
  ALL_BACKGROUND_PROCESSES,
  type ControlPlaneSettings,
  type ControlPlaneTuning,
} from "./control-plane-settings.js";
import { createRepositories, type ControlPlaneRepositories } from "./repositories.js";

export type ControlPlane = Readonly<{
  app: ReturnType<typeof buildApp>;
  database: Database;
  messageBus: RabbitMqMessageBus;
  repositories: ControlPlaneRepositories;
  processes: ControlPlaneProcesses;
  start: () => void;
  close: () => Promise<void>;
}>;

type AssemblyInput = Readonly<{
  database: Database;
  messageBus: RabbitMqMessageBus;
  repositories: ControlPlaneRepositories;
  settings: ControlPlaneSettings;
  tuning: ControlPlaneTuning;
}>;

const assemble = async ({ database, messageBus, repositories, settings, tuning }: AssemblyInput): Promise<ControlPlane> => {
  const metrics = new PrometheusMetrics({ stateReader: new PostgresPlatformStateReader(database) });
  const unsubscribers = await subscribeConsumers({
    database,
    messageBus,
    repositories,
    metrics,
    workerKeySecret: settings.workerKeySecret,
    previousWorkerKeySecret: settings.previousWorkerKeySecret,
    leaseDurationMs: tuning.leaseDurationMs,
  });
  const processes = createBackgroundProcesses({
    database,
    messageBus,
    repositories,
    settings,
    pollIntervalMs: tuning.pollIntervalMs,
    onExecutionFinished: (outcome) => metrics.observeExecutionFinished(outcome),
  });
  const enabledProcesses = new Set(tuning.backgroundProcesses ?? ALL_BACKGROUND_PROCESSES);
  const notifications = new PostgresNotificationListener({
    connectionString: settings.databaseUrl,
    handlers: {
      [NotificationChannel.OUTBOX_PENDING]: () => processes.outboxPublisher.wake(),
      [NotificationChannel.DISPATCH_CAPACITY]: () => processes.dispatchScheduler.wake(),
    },
  });
  const app = buildApp({
    ...repositories,
    messageBus,
    republishDeadLetter: (publication) => messageBus.republish(publication),
    workerKeys: { signingSecret: settings.workerKeySecret, workerKeyRepository: repositories.workerKeyRepository },
    auth: {
      adminToken: settings.adminToken,
      findProjectIdByApiKey: createProjectApiKeyLookup(repositories.projectApiKeyRepository),
    },
    observability: {
      metrics,
      metricsToken: settings.metricsToken,
      readinessChecks: [
        {
          name: "postgres",
          check: async () => {
            await database.query("SELECT 1");
          },
        },
        {
          name: "rabbitmq",
          check: async () => {
            if (!messageBus.isConnected()) {
              throw new Error("RabbitMQ connection is not established");
            }
          },
        },
      ],
    },
    logger: { level: settings.logLevel },
    executionCoordinator: createExecutionCoordinator(repositories),
  });

  app.addHook("onClose", async () => {
    await notifications.close();

    for (const [, process] of [...inStartOrder(processes)].reverse()) {
      await process?.stop();
    }

    for (const unsubscribe of [...unsubscribers].reverse()) {
      await unsubscribe();
    }

    await messageBus.close();
    await database.end();
  });

  return {
    app,
    database,
    messageBus,
    repositories,
    processes,
    start: () => {
      for (const [name, process] of inStartOrder(processes)) {
        if (enabledProcesses.has(name)) {
          process?.start();
        }
      }

      notifications.start();
    },
    close: () => app.close(),
  };
};

export const createControlPlane = async (
  settings: ControlPlaneSettings,
  tuning: ControlPlaneTuning = {},
): Promise<ControlPlane> => {
  const database = createDatabase({ connectionString: settings.databaseUrl });
  let messageBus: RabbitMqMessageBus | undefined;

  try {
    await migrate(database, controlPlaneMigrations);
    const repositories = createRepositories(database);
    messageBus = await RabbitMqMessageBus.connect({
      ...tuning.messageBus,
      url: settings.rabbitMqUrl,
      signBody: createControlPlaneMessageSigner({
        signingSecret: settings.workerKeySecret,
        previousSigningSecret: settings.previousWorkerKeySecret,
        workerKeyRepository: repositories.workerKeyRepository,
      }),
    });

    return await assemble({ database, messageBus, repositories, settings, tuning });
  } catch (error) {
    await Promise.allSettled([messageBus?.close(), database.end()]);
    throw error;
  }
};
