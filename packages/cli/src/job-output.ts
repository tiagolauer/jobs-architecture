import type { Execution, JobDetails } from "./control-plane-client.js";

const EMPTY_VALUE = "-";

const formatDuration = (milliseconds: number): string => {
  const duration = Math.max(0, milliseconds);

  if (duration < 1_000) {
    return `${Math.round(duration)}ms`;
  }

  if (duration < 60_000) {
    const seconds = duration / 1_000;
    return `${Number(seconds.toFixed(seconds < 10 ? 1 : 0))}s`;
  }

  const minutes = Math.floor(duration / 60_000);
  const seconds = Math.round((duration % 60_000) / 1_000);
  return seconds === 0 ? `${minutes}m` : `${minutes}m ${seconds}s`;
};

const executionDuration = (execution: Execution, now: Date): string => {
  if (execution.startedAt === null) {
    return EMPTY_VALUE;
  }

  const end = execution.finishedAt
    ?? (execution.status.toUpperCase() === "ABANDONED" ? execution.leaseExpiresAt : null)
    ?? (execution.status.toUpperCase() === "RUNNING" ? now.toISOString() : null);

  if (end === null) {
    return EMPTY_VALUE;
  }

  const startedAt = Date.parse(execution.startedAt);
  const endedAt = Date.parse(end);
  return Number.isNaN(startedAt) || Number.isNaN(endedAt) ? EMPTY_VALUE : formatDuration(endedAt - startedAt);
};

const formatExecution = (execution: Execution, now: Date): string =>
  `#${execution.attempt}  ${execution.workerId ?? EMPTY_VALUE}  ${execution.status.toUpperCase()}  ${executionDuration(execution, now)}`;

export const formatJobOutput = (job: JobDetails, executions: readonly Execution[], now: Date): string => {
  const fields = [
    `Status      ${job.status.toUpperCase()}`,
    `Type        ${job.type}`,
    `Queue       ${job.queue}`,
    `Attempts    ${executions.length} / ${job.maxAttempts}`,
  ];

  if (job.nextAttemptAt !== null) {
    const nextAttemptAt = Date.parse(job.nextAttemptAt);
    fields.push(`Next retry  ${Number.isNaN(nextAttemptAt) ? EMPTY_VALUE : formatDuration(nextAttemptAt - now.getTime())}`);
  }

  fields.push("Executions", ...(executions.length === 0 ? ["None"] : executions.map((execution) => formatExecution(execution, now))));

  return [`Job ${job.id}`, ...fields].join("\n");
};
