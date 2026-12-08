import { createHash } from "node:crypto";
import type { JobOptions, JsonObject, JsonValue } from "../domain/job.js";

type JobRequestHashInput = Readonly<{
  type: string;
  queue: string;
  payload: JsonValue;
  options?: JobOptions;
  scheduledAt?: Date | null;
}>;

const isJsonObject = (value: JsonValue): value is JsonObject =>
  value !== null && !Array.isArray(value) && typeof value === "object";

const canonicalizeJson = (value: JsonValue): string => {
  if (Array.isArray(value)) {
    return `[${value.map(canonicalizeJson).join(",")}]`;
  }

  if (isJsonObject(value)) {
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalizeJson(value[key])}`)
      .join(",")}}`;
  }

  return JSON.stringify(value);
};

export const hashJobRequest = ({ type, queue, payload, options, scheduledAt }: JobRequestHashInput): string => {
  const normalizedOptions = {
    ...(options?.maxAttempts === undefined ? {} : { maxAttempts: options.maxAttempts }),
    ...(options?.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
    ...(options?.priority === undefined ? {} : { priority: options.priority }),
  };
  const scheduledAtUtc = scheduledAt?.toISOString();

  return createHash("sha256")
    .update(
      canonicalizeJson({
        type,
        queue,
        payload,
        options: normalizedOptions,
        ...(scheduledAtUtc === undefined ? {} : { scheduledAt: scheduledAtUtc }),
      }),
    )
    .digest("hex");
};
