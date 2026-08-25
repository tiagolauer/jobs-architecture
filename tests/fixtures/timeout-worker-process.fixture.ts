import { it } from "vitest";
import {
  createWorker,
  RabbitMqWorkerTransport,
} from "../../packages/worker/src/index.js";

it("runs a worker until its process is terminated", async () => {
  const projectId = process.env.PROJECT_ID;
  const rabbitMqUrl = process.env.RABBITMQ_URL;

  if (!projectId || !rabbitMqUrl) {
    throw new Error("PROJECT_ID and RABBITMQ_URL are required");
  }

  const worker = createWorker({
    projectId,
    name: "recovery-worker",
    queues: ["default"],
    transport: new RabbitMqWorkerTransport({
      url: rabbitMqUrl,
      confirmTimeoutMs: 1_000,
    }),
    heartbeatIntervalMs: 50,
  });

  worker.handle("failure.run", async () => new Promise(() => undefined));
  await worker.start();
  process.stdout.write("READY\n");
  await new Promise(() => undefined);
}, 120_000);
