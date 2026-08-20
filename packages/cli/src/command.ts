import { parseArgs } from "node:util";

export interface JsonObject {
  readonly [key: string]: JsonValue;
}

export type JsonValue = boolean | null | number | string | readonly JsonValue[] | JsonObject;

export type Command =
  | Readonly<{ kind: "create-project"; name: string }>
  | Readonly<{ kind: "create-queue"; name: string; projectId: string }>
  | Readonly<{ kind: "submit-job"; type: string; projectId: string; queue: string; data: JsonValue }>
  | Readonly<{ kind: "get-job"; jobId: string; projectId: string }>;

type OptionName = "project" | "queue" | "data";

const options = {
  project: { type: "string" },
  queue: { type: "string" },
  data: { type: "string" },
} as const;

const commandUsage = "Usage: runner projects create <name> | runner queues create <name> --project <projectId> | runner jobs submit <type> --project <projectId> --queue <name> --data '<json>' | runner jobs get <jobId> --project <projectId>";

const fail = (message: string): never => {
  throw new Error(`${message}\n${commandUsage}`);
};

const isJsonValue = (value: unknown): value is JsonValue => {
  if (value === null || typeof value === "boolean" || typeof value === "number" || typeof value === "string") {
    return true;
  }

  if (Array.isArray(value)) {
    return value.every(isJsonValue);
  }

  if (typeof value !== "object") {
    return false;
  }

  return Object.values(value).every(isJsonValue);
};

const parseOptions = (args: readonly string[]) => parseArgs({ args: [...args], options, strict: true, allowPositionals: true });

const requiredOption = (value: string | boolean | undefined, name: OptionName): string =>
  typeof value === "string" && value.length > 0 ? value : fail(`Missing --${name}`);

const requiredPositional = (positionals: readonly string[], name: string): string =>
  positionals.length === 1 && positionals[0].length > 0 ? positionals[0] : fail(`Expected ${name}`);

const parseData = (value: string): JsonValue => {
  let data: unknown;

  try {
    data = JSON.parse(value);
  } catch (error: unknown) {
    throw new Error(error instanceof Error ? `Invalid --data JSON: ${error.message}` : "Invalid --data JSON");
  }

  return isJsonValue(data) ? data : fail("Invalid --data JSON");
};

export const parseCommand = (args: readonly string[]): Command => {
  const [resource, action, ...commandArgs] = args;
  const { values, positionals } = parseOptions(commandArgs);

  if (resource === "projects" && action === "create") {
    return { kind: "create-project", name: requiredPositional(positionals, "a project name") };
  }

  if (resource === "queues" && action === "create") {
    return {
      kind: "create-queue",
      name: requiredPositional(positionals, "a queue name"),
      projectId: requiredOption(values.project, "project"),
    };
  }

  if (resource === "jobs" && action === "submit") {
    return {
      kind: "submit-job",
      type: requiredPositional(positionals, "a job type"),
      projectId: requiredOption(values.project, "project"),
      queue: requiredOption(values.queue, "queue"),
      data: parseData(requiredOption(values.data, "data")),
    };
  }

  if (resource === "jobs" && action === "get") {
    return {
      kind: "get-job",
      jobId: requiredPositional(positionals, "a job ID"),
      projectId: requiredOption(values.project, "project"),
    };
  }

  return fail("Unsupported command");
};
