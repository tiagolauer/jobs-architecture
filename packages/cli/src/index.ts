import { parseCommand } from "./command.js";
import { ControlPlaneClient } from "./control-plane-client.js";
import { formatJobOutput } from "./job-output.js";

type OutputField = readonly [label: string, value: string];

const formatOutput = (title: string, fields: readonly OutputField[]): string =>
  [title, ...fields.map(([label, value]) => `${label.length >= 8 ? `${label} ` : label.padEnd(8)}${value}`)].join("\n");

const run = async (): Promise<string> => {
  const command = parseCommand(process.argv.slice(2));
  const client = new ControlPlaneClient();

  if (command.kind === "create-project") {
    const project = await client.createProject(command.name);

    return formatOutput("Project created", [
      ["ID", project.id],
      ["Name", project.slug],
    ]);
  }

  if (command.kind === "create-queue") {
    const queue = await client.createQueue(command.projectId, command.name);

    return formatOutput("Queue created", [
      ["ID", queue.id],
      ["Name", queue.name],
      ["Project", queue.projectId],
    ]);
  }

  if (command.kind === "submit-job") {
    const job = await client.submitJob(command.projectId, command.type, command.queue, command.data);

    return formatOutput("Job submitted", [
      ["ID", job.id],
      ["Type", job.type],
      ["Queue", job.queue],
      ["Status", job.status],
    ]);
  }

  const [job, executions] = await Promise.all([
    client.getJob(command.projectId, command.jobId),
    client.listJobExecutions(command.projectId, command.jobId),
  ]);

  return formatJobOutput(job, executions, new Date());
};

const main = async (): Promise<void> => {
  try {
    process.stdout.write(`${await run()}\n`);
  } catch (error: unknown) {
    process.stderr.write(`${error instanceof Error ? error.message : "Unknown error"}\n`);
    process.exitCode = 1;
  }
};

void main();
