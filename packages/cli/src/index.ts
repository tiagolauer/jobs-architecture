import { parseCommand } from "./command.ts";
import { ControlPlaneClient } from "./control-plane-client.ts";
import { runCommand } from "./run-command.ts";

const main = async (): Promise<void> => {
  try {
    const output = await runCommand(new ControlPlaneClient(), parseCommand(process.argv.slice(2)), new Date());
    process.stdout.write(`${output}\n`);
  } catch (error: unknown) {
    process.stderr.write(`${error instanceof Error ? error.message : "Unknown error"}\n`);
    process.exitCode = 1;
  }
};

void main();
