import type { Command } from "./command.ts";
import type { ControlPlaneClient, DeadLetter, Queue, Schedule } from "./control-plane-client.ts";
import { formatJobOutput } from "./job-output.ts";
import { formatFields, formatTable } from "./output.ts";

const EMPTY_VALUE = "-";
const ENABLED_LABEL = "ENABLED";
const PAUSED_LABEL = "PAUSED";

const valueOrEmpty = (value: string | null): string => value ?? EMPTY_VALUE;

const formatSchedule = (title: string, schedule: Schedule): string =>
  formatFields(title, [
    ["ID", schedule.id],
    ["Name", schedule.name],
    ["Queue", schedule.queue],
    ["Cron", schedule.cron],
    ["Time zone", schedule.timeZone],
    ["Overlap", schedule.overlapPolicy],
    ["Type", schedule.type],
    ["Status", schedule.enabled ? ENABLED_LABEL : PAUSED_LABEL],
    ["Next run", valueOrEmpty(schedule.nextRunAt)],
    ["Last run", valueOrEmpty(schedule.lastRunAt)],
    ["Last job", valueOrEmpty(schedule.lastJobId)],
    ["Last skipped", valueOrEmpty(schedule.lastSkippedAt)],
  ]);

const formatQueue = (title: string, queue: Queue): string =>
  formatFields(title, [
    ["ID", queue.id],
    ["Name", queue.name],
    ["Status", queue.status],
    ["Concurrency", String(queue.concurrency)],
    ["Max attempts", String(queue.maxAttempts)],
    ["Timeout ms", String(queue.timeoutMs)],
  ]);

const formatDeadLetter = (title: string, deadLetter: DeadLetter): string =>
  formatFields(title, [
    ["ID", deadLetter.id],
    ["Routing key", deadLetter.routingKey],
    ["Type", valueOrEmpty(deadLetter.messageType)],
    ["Reason", valueOrEmpty(deadLetter.reason)],
    ["Replayed", valueOrEmpty(deadLetter.replayedAt)],
  ]);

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
  "create-api-key": async (client, command) => {
    const issued = await client.createApiKey(command.projectId, command.name);

    return formatFields("API key created", [["ID", issued.id], ["Name", issued.name], ["API key", issued.apiKey]]);
  },
  "list-api-keys": async (client, command) => {
    const keys = await client.listApiKeys(command.projectId);

    return formatTable(["ID", "NAME", "CREATED"], keys.map((key) => [key.id, key.name, key.createdAt]));
  },
  "revoke-api-key": async (client, command) => {
    await client.revokeApiKey(command.projectId, command.keyId);

    return formatFields("API key revoked", [["ID", command.keyId]]);
  },
  "issue-worker-key": async (client, command) => {
    const issued = await client.issueWorkerKey(command.projectId);

    return formatFields("Worker key issued", [
      ["Project", command.projectId],
      ["Version", String(issued.version)],
      ["Worker key", issued.workerKey],
    ]);
  },
  "worker-key-status": async (client, command) => {
    const status = await client.getWorkerKeyStatus(command.projectId);

    return formatFields("Worker key", [
      ["Project", command.projectId],
      ["Configured", String(status.configured)],
      ["Required", String(status.required)],
      ["Version", String(status.version)],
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
  "update-queue": async (client, command) =>
    formatQueue("Queue updated", await client.updateQueue(command.projectId, command.queueId, command.changes)),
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
      priority: command.priority,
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
  "create-schedule": async (client, command) =>
    formatSchedule("Schedule created", await client.createSchedule(command.projectId, {
      name: command.name,
      queue: command.queue,
      cron: command.cron,
      type: command.type,
      data: command.data,
      timeZone: command.timeZone,
      overlapPolicy: command.overlapPolicy,
      options: command.options,
    })),
  "list-schedules": async (client, command) => {
    const schedules = await client.listSchedules(command.projectId);

    return formatTable(
      ["ID", "NAME", "QUEUE", "CRON", "TIME ZONE", "STATUS", "NEXT RUN"],
      schedules.map((schedule) => [
        schedule.id,
        schedule.name,
        schedule.queue,
        schedule.cron,
        schedule.timeZone,
        schedule.enabled ? ENABLED_LABEL : PAUSED_LABEL,
        valueOrEmpty(schedule.nextRunAt),
      ]),
    );
  },
  "get-schedule": async (client, command) =>
    formatSchedule("Schedule", await client.getSchedule(command.projectId, command.scheduleId)),
  "update-schedule": async (client, command) =>
    formatSchedule("Schedule updated", await client.updateSchedule(command.projectId, command.scheduleId, command.changes)),
  "pause-schedule": async (client, command) =>
    formatSchedule("Schedule paused", await client.setScheduleEnabled(command.projectId, command.scheduleId, false)),
  "resume-schedule": async (client, command) =>
    formatSchedule("Schedule resumed", await client.setScheduleEnabled(command.projectId, command.scheduleId, true)),
  "delete-schedule": async (client, command) => {
    await client.deleteSchedule(command.projectId, command.scheduleId);

    return formatFields("Schedule deleted", [["ID", command.scheduleId]]);
  },
  "list-dead-letters": async (client, command) => {
    const deadLetters = await client.listDeadLetters({
      reason: command.reason,
      messageType: command.messageType,
      projectId: command.projectId,
      since: command.since,
      limit: command.limit,
    });

    return formatTable(
      ["ID", "RECEIVED", "REASON", "TYPE", "ROUTING KEY", "REPLAYED"],
      deadLetters.map((deadLetter) => [
        deadLetter.id,
        deadLetter.receivedAt,
        valueOrEmpty(deadLetter.reason),
        valueOrEmpty(deadLetter.messageType),
        deadLetter.routingKey,
        valueOrEmpty(deadLetter.replayedAt),
      ]),
    );
  },
  "replay-dead-letter": async (client, command) =>
    formatDeadLetter("Dead letter replayed", await client.replayDeadLetter(command.deadLetterId)),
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
