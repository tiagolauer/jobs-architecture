import assert from "node:assert/strict";
import { parseCommand } from "../src/command.ts";
import { ControlPlaneClient, credentialsFromEnvironment } from "../src/control-plane-client.ts";
import { formatJobOutput } from "../src/job-output.ts";
import { formatFields, formatTable } from "../src/output.ts";
import { runCommand } from "../src/run-command.ts";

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

assert.deepEqual(parseCommand(["projects", "list"]), { kind: "list-projects" });
assert.deepEqual(parseCommand(["projects", "rotate-key", "prj_example"]), {
  kind: "rotate-project-key",
  projectId: "prj_example",
});
assert.deepEqual(
  parseCommand([
    "queues", "create", "reports", "--project", "prj_example",
    "--concurrency", "4", "--max-attempts", "5", "--timeout-ms", "60000",
  ]),
  { kind: "create-queue", name: "reports", projectId: "prj_example", concurrency: 4, maxAttempts: 5, timeoutMs: 60_000 },
);
assert.deepEqual(parseCommand(["queues", "list", "--project", "prj_example"]), {
  kind: "list-queues",
  projectId: "prj_example",
});
assert.deepEqual(parseCommand(["queues", "pause", "que_example", "--project", "prj_example"]), {
  kind: "pause-queue",
  queueId: "que_example",
  projectId: "prj_example",
});
assert.deepEqual(parseCommand(["queues", "resume", "que_example", "--project", "prj_example"]), {
  kind: "resume-queue",
  queueId: "que_example",
  projectId: "prj_example",
});
assert.deepEqual(
  parseCommand([
    "jobs", "submit", "report.build", "--project", "prj_example", "--queue", "reports", "--data", "{}",
    "--at", "2027-01-01T09:00:00-03:00", "--idempotency-key", "report-2027",
  ]),
  {
    kind: "submit-job",
    type: "report.build",
    projectId: "prj_example",
    queue: "reports",
    data: {},
    scheduledAt: "2027-01-01T12:00:00.000Z",
    idempotencyKey: "report-2027",
  },
);
assert.deepEqual(
  parseCommand(["jobs", "list", "--project", "prj_example", "--status", "dead", "--queue", "reports", "--limit", "20", "--cursor", "abc"]),
  { kind: "list-jobs", projectId: "prj_example", status: "dead", queue: "reports", limit: 20, cursor: "abc" },
);
assert.deepEqual(parseCommand(["jobs", "cancel", "job_example", "--project", "prj_example"]), {
  kind: "cancel-job",
  jobId: "job_example",
  projectId: "prj_example",
});
assert.deepEqual(parseCommand(["workers", "list", "--project", "prj_example", "--status", "online"]), {
  kind: "list-workers",
  projectId: "prj_example",
  status: "online",
});
assert.deepEqual(parseCommand(["workers", "drain", "wrk_example", "--project", "prj_example"]), {
  kind: "drain-worker",
  workerId: "wrk_example",
  projectId: "prj_example",
});

assert.throws(() => parseCommand(["jobs", "list"]), /Missing --project/);
assert.throws(() => parseCommand(["jobs", "list", "--project", "prj_example", "--limit", "0"]), /--limit must be a positive integer/);
assert.throws(
  () => parseCommand(["jobs", "submit", "demo.echo", "--project", "prj_example", "--queue", "default", "--data", "{}", "--at", "tomorrow"]),
  /--at must be an ISO 8601 date/,
);
assert.throws(() => parseCommand(["queues", "list", "extra", "--project", "prj_example"]), /Unexpected argument extra/);
assert.throws(() => parseCommand(["queues", "delete", "que_example"]), /Unsupported command/);
assert.throws(() => parseCommand([]), /Usage:/);

type RecordedRequest = Readonly<{
  method: string;
  url: string;
  headers: Readonly<Record<string, string>>;
  body: unknown;
}>;

const originalFetch = globalThis.fetch;
const requests: RecordedRequest[] = [];
let nextResponse: unknown = {};
let nextStatus = 200;
globalThis.fetch = async (input, init) => {
  requests.push({
    method: init?.method ?? "GET",
    url: String(input),
    headers: (init?.headers ?? {}) as Record<string, string>,
    body: typeof init?.body === "string" ? JSON.parse(init.body) : undefined,
  });

  return new Response(JSON.stringify(nextResponse), { status: nextStatus });
};

const lastRequest = (): RecordedRequest => {
  const request = requests.at(-1);

  if (!request) {
    throw new Error("No request was recorded");
  }

  return request;
};

try {
  const anonymous = new ControlPlaneClient("http://runner.test/", {});
  nextResponse = [];
  await assert.doesNotReject(anonymous.listJobExecutions("prj_example", "job_example"));
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/jobs/job_example/executions");
  assert.equal(lastRequest().headers.authorization, undefined);

  const client = new ControlPlaneClient("http://runner.test", { adminToken: "admin-token", apiKey: "rk_project" });
  nextResponse = { id: "prj_example", slug: "example", apiKey: "rk_new" };
  const createdProject = await runCommand(client, { kind: "create-project", name: "example" }, new Date());
  assert.equal(lastRequest().headers.authorization, "Bearer admin-token");
  assert.deepEqual(lastRequest().body, { slug: "example" });
  assert.match(createdProject, /^API key rk_new$/m);

  nextResponse = { id: "job_example", type: "report.build", queue: "reports", status: "scheduled", scheduledAt: "2027-01-01T12:00:00.000Z", createdAt: "2026-12-08T12:00:00.000Z" };
  const submitted = await runCommand(client, {
    kind: "submit-job",
    type: "report.build",
    projectId: "prj_example",
    queue: "reports",
    data: { month: 12 },
    scheduledAt: "2027-01-01T12:00:00.000Z",
    idempotencyKey: "report-2027",
  }, new Date());
  assert.equal(lastRequest().headers.authorization, "Bearer rk_project");
  assert.equal(lastRequest().headers["idempotency-key"], "report-2027");
  assert.deepEqual(lastRequest().body, {
    type: "report.build",
    queue: "reports",
    payload: { month: 12 },
    scheduledAt: "2027-01-01T12:00:00.000Z",
  });
  assert.match(submitted, /^Scheduled 2027-01-01T12:00:00\.000Z$/m);

  nextResponse = { id: "que_example", name: "reports", projectId: "prj_example", concurrency: 4, maxAttempts: 3, timeoutMs: 30_000, status: "ACTIVE" };
  await runCommand(client, { kind: "create-queue", name: "reports", projectId: "prj_example", concurrency: 4 }, new Date());
  assert.deepEqual(lastRequest().body, {
    name: "reports",
    concurrency: 4,
    maxAttempts: 3,
    timeoutMs: 30_000,
    retryPolicy: { strategy: "fixed", baseDelayMs: 0 },
    enabled: true,
  });

  nextResponse = {
    items: [{ id: "job_1", type: "demo.echo", queue: "reports", status: "dead", scheduledAt: null, createdAt: "2026-12-08T12:00:00.000Z" }],
    nextCursor: "next-page",
  };
  const listedJobs = await runCommand(client, {
    kind: "list-jobs",
    projectId: "prj_example",
    status: "dead",
    queue: "reports",
    limit: 20,
  }, new Date());
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/jobs?status=dead&queue=reports&limit=20");
  assert.match(listedJobs, /^job_1  demo\.echo  reports  DEAD    2026-12-08T12:00:00\.000Z$/m);
  assert.match(listedJobs, /^Next cursor: next-page$/m);

  nextResponse = { items: [] };
  assert.equal(await runCommand(client, { kind: "list-workers", projectId: "prj_example", status: "online" }, new Date()), "None");
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/workers?status=online");

  nextResponse = { id: "que_example", name: "reports", projectId: "prj_example", concurrency: 4, maxAttempts: 3, timeoutMs: 30_000, status: "PAUSED" };
  assert.match(await runCommand(client, { kind: "pause-queue", queueId: "que_example", projectId: "prj_example" }, new Date()), /^Status  PAUSED$/m);
  assert.equal(lastRequest().method, "POST");
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/queues/que_example/pause");

  nextResponse = { id: "job_example", status: "cancelling" };
  assert.match(await runCommand(client, { kind: "cancel-job", jobId: "job_example", projectId: "prj_example" }, new Date()), /^Status  cancelling$/m);
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/jobs/job_example/cancel");

  nextResponse = { id: "wrk_example" };
  await runCommand(client, { kind: "drain-worker", workerId: "wrk_example", projectId: "prj_example" }, new Date());
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/workers/wrk_example/drain");

  const adminOnly = new ControlPlaneClient("http://runner.test", { adminToken: "admin-token" });
  nextResponse = { items: [] };
  await adminOnly.listQueues("prj_example");
  assert.equal(lastRequest().headers.authorization, "Bearer admin-token");

  nextStatus = 403;
  nextResponse = { error: { code: "FORBIDDEN", message: "Credentials do not grant access to this resource" } };
  await assert.rejects(client.listProjects(), /FORBIDDEN: Credentials do not grant access to this resource/);
} finally {
  globalThis.fetch = originalFetch;
}

assert.deepEqual(credentialsFromEnvironment({ RUNNER_ADMIN_TOKEN: "admin", RUNNER_API_KEY: "" }), {
  adminToken: "admin",
  apiKey: undefined,
});
assert.equal(formatFields("Title", [["ID", "1"], ["Long label", "2"]]), "Title\nID      1\nLong label 2");
assert.equal(formatTable(["ID", "NAME"], [["1", "alpha"], ["22", "b"]]), "ID  NAME\n1   alpha\n22  b");
assert.equal(formatTable(["ID"], []), "None");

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
