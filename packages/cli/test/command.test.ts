import assert from "node:assert/strict";
import { parseCommand } from "../src/command.ts";
import { ControlPlaneClient } from "../src/control-plane-client.ts";
import { formatJobOutput } from "../src/job-output.ts";

assert.deepEqual(parseCommand(["projects", "create", "Example"]), { kind: "create-project", name: "Example" });
assert.deepEqual(parseCommand(["queues", "create", "default", "--project", "prj_example"]), {
  kind: "create-queue",
  name: "default",
  projectId: "prj_example",
});
assert.deepEqual(
  parseCommand(["jobs", "submit", "email.send", "--project", "prj_example", "--queue", "default", "--data", '{"userId":"123"}']),
  {
    kind: "submit-job",
    type: "email.send",
    projectId: "prj_example",
    queue: "default",
    data: { userId: "123" },
  },
);
assert.deepEqual(parseCommand(["jobs", "get", "job_example", "--project", "prj_example"]), {
  kind: "get-job",
  jobId: "job_example",
  projectId: "prj_example",
});

const originalFetch = globalThis.fetch;
let requestedUrl = "";
globalThis.fetch = async (input) => {
  requestedUrl = String(input);

  return new Response(JSON.stringify([
    { id: "exe_example", jobId: "job_example", workerId: null, attempt: 1, status: "succeeded", startedAt: null, finishedAt: null, result: null },
  ]));
};

try {
  await assert.doesNotReject(new ControlPlaneClient("http://runner.test").listJobExecutions("prj_example", "job_example"));
  assert.equal(requestedUrl, "http://runner.test/api/v1/projects/prj_example/jobs/job_example/executions");
} finally {
  globalThis.fetch = originalFetch;
}

const now = new Date("2026-08-15T12:00:35.200Z");
const retryingOutput = formatJobOutput(
  {
    id: "job_retrying",
    type: "demo.wait",
    queue: "default",
    status: "retrying",
    scheduledAt: null,
    nextAttemptAt: "2026-08-15T12:00:40.000Z",
    maxAttempts: 3,
    createdAt: "2026-08-15T12:00:00.000Z",
  },
  [
    {
      id: "exe_abandoned",
      jobId: "job_retrying",
      workerId: "wrk_01",
      attempt: 1,
      status: "abandoned",
      startedAt: "2026-08-15T12:00:00.000Z",
      finishedAt: null,
      leaseExpiresAt: "2026-08-15T12:00:30.000Z",
      result: null,
    },
    {
      id: "exe_failed",
      jobId: "job_retrying",
      workerId: null,
      attempt: 2,
      status: "failed",
      startedAt: null,
      finishedAt: null,
      leaseExpiresAt: null,
      result: null,
    },
  ],
  now,
);

assert.match(retryingOutput, /^Job job_retrying/m);
assert.match(retryingOutput, /^Status      RETRYING$/m);
assert.match(retryingOutput, /^Attempts    2 \/ 3$/m);
assert.match(retryingOutput, /^Next retry  4\.8s$/m);
assert.match(retryingOutput, /^#1  wrk_01  ABANDONED  30s$/m);
assert.match(retryingOutput, /^#2  -  FAILED  -$/m);

const deadOutput = formatJobOutput(
  {
    id: "job_dead",
    type: "demo.fail",
    queue: "default",
    status: "dead",
    scheduledAt: null,
    nextAttemptAt: null,
    maxAttempts: 3,
    createdAt: "2026-08-15T12:00:00.000Z",
  },
  [],
  now,
);

assert.match(deadOutput, /^Status      DEAD$/m);
assert.match(deadOutput, /^Attempts    0 \/ 3$/m);
assert.match(deadOutput, /^Executions\nNone$/m);
assert.doesNotMatch(deadOutput, /Next retry/);

const succeededOutput = formatJobOutput(
  {
    id: "job_succeeded",
    type: "demo.echo",
    queue: "default",
    status: "succeeded",
    scheduledAt: null,
    nextAttemptAt: null,
    maxAttempts: 3,
    createdAt: "2026-08-15T12:00:00.000Z",
  },
  [
    {
      id: "exe_succeeded",
      jobId: "job_succeeded",
      workerId: "wrk_03",
      attempt: 1,
      status: "succeeded",
      startedAt: "2026-08-15T12:00:00.000Z",
      finishedAt: "2026-08-15T12:00:00.421Z",
      leaseExpiresAt: null,
      result: { hello: "world" },
    },
  ],
  now,
);

assert.match(succeededOutput, /^Status      SUCCEEDED$/m);
assert.match(succeededOutput, /^#1  wrk_03  SUCCEEDED  421ms$/m);
