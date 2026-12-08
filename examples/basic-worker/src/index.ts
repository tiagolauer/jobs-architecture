import { fileURLToPath } from "node:url";
import type { JsonValue } from "@jobs-architecture/protocol";
import { createWorker } from "@jobs-architecture/worker";

const WAIT_MS = 25;
const projectId = process.env.PROJECT_ID ?? "prj_example";
const queueName = process.env.QUEUE_NAME ?? "default";
const concurrency = process.env.WORKER_CONCURRENCY === undefined
  ? undefined
  : Number(process.env.WORKER_CONCURRENCY);

export const handlers = {
  echo: (payload: JsonValue): JsonValue => payload,
  wait: async (payload: JsonValue): Promise<JsonValue> => {
    await new Promise<void>((resolve) => setTimeout(resolve, WAIT_MS));
    return payload;
  },
  fail: async (): Promise<JsonValue> => {
    throw new Error("demo.fail failed intentionally");
  },
};

const worker = createWorker({
  projectId,
  name: "basic-worker",
  queues: [queueName],
  concurrency,
  transport: undefined,
});

worker
  .handle("demo.echo", handlers.echo)
  .handle("demo.wait", handlers.wait)
  .handle("demo.fail", handlers.fail);

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  await worker.start();
}
