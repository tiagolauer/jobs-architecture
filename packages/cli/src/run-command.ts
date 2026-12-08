import type { Command } from "./command.ts";
import type { ControlPlaneClient } from "./control-plane-client.ts";
import { formatJobOutput } from "./job-output.ts";
import { formatFields, formatTable } from "./output.ts";

const EMPTY_VALUE = "-";

type CommandKind = Command["kind"];
type CommandOf<Kind extends CommandKind> = Extract<Command, Readonly<{ kind: Kind }>>;
type CommandHandler<Handled extends Command> = (
  client: ControlPlaneClient,
  command: Handled,
  now: Date,
) => Promise<string>;
type CommandHandlers = Readonly<{
  [Kind in CommandKind]: CommandHandler<CommandOf<Kind>>;
}>;

const handlers: CommandHandlers = {
  "create-project": async (client, command) => {
    const project = await client.createProject(command.name);

    return formatFields("Project created", [
      ["ID", project.id],
      ["Name", project.slug],
      ...(project.apiKey === undefined ? [] : [["API key", project.apiKey] as const]),
    ]);
  },
  "list-projects": async (client) => {
    const projects = await client.listProjects();

    return formatTable(["ID", "NAME"], projects.map((project) => [project.id, project.slug]));
  },
  "rotate-project-key": async (client, command) => {
    const rotated = await client.rotateProjectKey(command.projectId);

    return formatFields("Project key rotated", [
      ["Project", command.projectId],
      ["API key", rotated.apiKey],
    ]);
  },
  "create-queue": async (client, command) => {
    const queue = await client.createQueue(command.projectId, command.name, {
      concurrency: command.concurrency,
      maxAttempts: command.maxAttempts,
      timeoutMs: command.timeoutMs,
    });

    return formatFields("Queue created", [
      ["ID", queue.id],
      ["Name", queue.name],
      ["Project", queue.projectId],
    ]);
  },
  "list-queues": async (client, command) => {
    const queues = await client.listQueues(command.projectId);

    return formatTable(
      ["ID", "NAME", "STATUS", "CONCURRENCY", "MAX ATTEMPTS", "TIMEOUT MS"],
      queues.map((queue) => [
        queue.id,
        queue.name,
        queue.status,
        String(queue.concurrency),
        String(queue.maxAttempts),
        String(queue.timeoutMs),
      ]),
    );
  },
  "pause-queue": async (client, command) => {
    const queue = await client.pauseQueue(command.projectId, command.queueId);

    return formatFields("Queue paused", [["ID", queue.id], ["Name", queue.name], ["Status", queue.status]]);
  },
  "resume-queue": async (client, command) => {
    const queue = await client.resumeQueue(command.projectId, command.queueId);

    return formatFields("Queue resumed", [["ID", queue.id], ["Name", queue.name], ["Status", queue.status]]);
  },
  "submit-job": async (client, command) => {
    const job = await client.submitJob(command.projectId, {
      type: command.type,
      queue: command.queue,
      data: command.data,
      scheduledAt: command.scheduledAt,
      idempotencyKey: command.idempotencyKey,
    });

    return formatFields("Job submitted", [
      ["ID", job.id],
      ["Type", job.type],
      ["Queue", job.queue],
      ["Status", job.status],
      ...(job.scheduledAt === null ? [] : [["Scheduled", job.scheduledAt] as const]),
    ]);
  },
  "get-job": async (client, command, now) => {
    const [job, executions] = await Promise.all([
      client.getJob(command.projectId, command.jobId),
      client.listJobExecutions(command.projectId, command.jobId),
    ]);

    return formatJobOutput(job, executions, now);
  },
  "list-jobs": async (client, command) => {
    const page = await client.listJobs(command.projectId, {
      status: command.status,
      queue: command.queue,
      limit: command.limit,
      cursor: command.cursor,
    });
    const table = formatTable(
      ["ID", "TYPE", "QUEUE", "STATUS", "CREATED"],
      page.items.map((job) => [job.id, job.type, job.queue, job.status.toUpperCase(), job.createdAt]),
    );

    return page.nextCursor === null ? table : `${table}\nNext cursor: ${page.nextCursor}`;
  },
  "cancel-job": async (client, command) => {
    const job = await client.cancelJob(command.projectId, command.jobId);

    return formatFields("Job cancellation requested", [["ID", job.id], ["Status", job.status]]);
  },
  "list-workers": async (client, command) => {
    const workers = await client.listWorkers(command.projectId, command.status);

    return formatTable(
      ["ID", "NAME", "STATUS", "QUEUES", "LAST HEARTBEAT"],
      workers.map((worker) => [
        worker.id,
        worker.name,
        worker.status.toUpperCase(),
        worker.queues.join(","),
        worker.lastHeartbeat ?? EMPTY_VALUE,
      ]),
    );
  },
  "drain-worker": async (client, command) => {
    const worker = await client.drainWorker(command.projectId, command.workerId);

    return formatFields("Worker drain requested", [["ID", worker.id]]);
  },
};

export const runCommand = (client: ControlPlaneClient, command: Command, now: Date): Promise<string> => {
  const handler = handlers[command.kind] as CommandHandler<Command>;

  return handler(client, command, now);
};
