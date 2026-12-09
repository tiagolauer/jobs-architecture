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

assert.deepEqual(parseCommand(["api-keys", "create", "ci", "--project", "prj_example"]), {
  kind: "create-api-key",
  name: "ci",
  projectId: "prj_example",
});
assert.deepEqual(parseCommand(["api-keys", "list", "--project", "prj_example"]), {
  kind: "list-api-keys",
  projectId: "prj_example",
});
assert.deepEqual(parseCommand(["api-keys", "revoke", "key_example", "--project", "prj_example"]), {
  kind: "revoke-api-key",
  keyId: "key_example",
  projectId: "prj_example",
});
assert.deepEqual(parseCommand(["worker-key", "issue", "--project", "prj_example"]), {
  kind: "issue-worker-key",
  projectId: "prj_example",
});
assert.deepEqual(parseCommand(["worker-key", "status", "--project", "prj_example"]), {
  kind: "worker-key-status",
  projectId: "prj_example",
});
assert.deepEqual(
  parseCommand([
    "queues", "update", "que_example", "--project", "prj_example", "--concurrency", "8",
    "--retry-strategy", "exponential", "--retry-base-delay-ms", "0",
  ]),
  {
    kind: "update-queue",
    queueId: "que_example",
    projectId: "prj_example",
    changes: { concurrency: 8, retryPolicy: { strategy: "exponential", baseDelayMs: 0 } },
  },
);
assert.deepEqual(
  parseCommand([
    "jobs", "submit", "demo.echo", "--project", "prj_example", "--queue", "default", "--data", "{}", "--priority=-20",
  ]),
  { kind: "submit-job", type: "demo.echo", projectId: "prj_example", queue: "default", data: {}, priority: -20 },
);
assert.deepEqual(
  parseCommand([
    "schedules", "create", "nightly", "--project", "prj_example", "--queue", "reports", "--cron", "0 3 * * *",
    "--type", "report.build", "--data", '{"scope":"all"}', "--time-zone", "America/Sao_Paulo", "--overlap", "skip",
    "--max-attempts", "2", "--priority", "10",
  ]),
  {
    kind: "create-schedule",
    name: "nightly",
    projectId: "prj_example",
    queue: "reports",
    cron: "0 3 * * *",
    type: "report.build",
    data: { scope: "all" },
    timeZone: "America/Sao_Paulo",
    overlapPolicy: "skip",
    options: { maxAttempts: 2, priority: 10 },
  },
);
assert.deepEqual(parseCommand(["schedules", "list", "--project", "prj_example"]), {
  kind: "list-schedules",
  projectId: "prj_example",
});
for (const action of ["get", "pause", "resume", "delete"]) {
  assert.deepEqual(parseCommand(["schedules", action, "sch_example", "--project", "prj_example"]), {
    kind: `${action}-schedule`,
    scheduleId: "sch_example",
    projectId: "prj_example",
  });
}
assert.deepEqual(
  parseCommand(["schedules", "update", "sch_example", "--project", "prj_example", "--cron", "*/5 * * * *", "--data", "[1]"]),
  {
    kind: "update-schedule",
    scheduleId: "sch_example",
    projectId: "prj_example",
    changes: { cron: "*/5 * * * *", payload: [1] },
  },
);
assert.deepEqual(
  parseCommand([
    "dead-letters", "list", "--project", "prj_example", "--reason", "unauthenticated", "--type", "execution.started",
    "--since", "2026-12-09T00:00:00-03:00", "--limit", "5",
  ]),
  {
    kind: "list-dead-letters",
    projectId: "prj_example",
    reason: "unauthenticated",
    messageType: "execution.started",
    since: "2026-12-09T03:00:00.000Z",
    limit: 5,
  },
);
assert.deepEqual(parseCommand(["dead-letters", "list"]), { kind: "list-dead-letters" });
assert.deepEqual(parseCommand(["dead-letters", "replay", "dlq_example"]), {
  kind: "replay-dead-letter",
  deadLetterId: "dlq_example",
});

assert.throws(() => parseCommand(["schedules", "update", "sch_example", "--project", "prj_example"]), /Expected at least one change/);
assert.throws(() => parseCommand(["queues", "update", "que_example", "--project", "prj_example"]), /Expected at least one change/);
assert.throws(
  () => parseCommand(["queues", "update", "que_example", "--project", "prj_example", "--retry-strategy", "fixed"]),
  /--retry-strategy and --retry-base-delay-ms go together/,
);
assert.throws(
  () => parseCommand(["queues", "update", "que_example", "--project", "prj_example", "--retry-strategy", "linear", "--retry-base-delay-ms", "1"]),
  /--retry-strategy must be one of fixed, exponential/,
);
assert.throws(
  () => parseCommand(["jobs", "submit", "demo.echo", "--project", "prj_example", "--queue", "default", "--data", "{}", "--priority", "101"]),
  /--priority must be an integer from -100 to 100/,
);
assert.throws(
  () => parseCommand(["schedules", "update", "sch_example", "--project", "prj_example", "--overlap", "queue"]),
  /--overlap must be one of allow, skip/,
);
assert.throws(() => parseCommand(["dead-letters", "replay"]), /Expected a dead letter ID/);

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

  nextResponse = { id: "job_priority", type: "demo.echo", queue: "default", status: "queued", scheduledAt: null, createdAt: "2026-12-09T12:00:00.000Z" };
  await runCommand(client, { kind: "submit-job", type: "demo.echo", projectId: "prj_example", queue: "default", data: {}, priority: 5 }, new Date());
  assert.deepEqual(lastRequest().body, { type: "demo.echo", queue: "default", payload: {}, options: { priority: 5 } });

  nextResponse = { id: "key_example", name: "ci", createdAt: "2026-12-09T12:00:00.000Z", apiKey: "rk_ci" };
  assert.match(await runCommand(client, { kind: "create-api-key", projectId: "prj_example", name: "ci" }, new Date()), /^API key rk_ci$/m);
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/api-keys");
  assert.deepEqual(lastRequest().body, { name: "ci" });

  nextStatus = 204;
  nextResponse = undefined;
  assert.match(await runCommand(client, { kind: "revoke-api-key", projectId: "prj_example", keyId: "key_example" }, new Date()), /^API key revoked$/m);
  assert.equal(lastRequest().method, "DELETE");
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/api-keys/key_example");
  nextStatus = 200;

  nextResponse = { configured: true, required: true, version: 2 };
  assert.match(await runCommand(client, { kind: "worker-key-status", projectId: "prj_example" }, new Date()), /^Version 2$/m);
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/worker-key");

  nextResponse = { id: "que_example", name: "reports", projectId: "prj_example", concurrency: 8, maxAttempts: 3, timeoutMs: 30_000, status: "ACTIVE" };
  assert.match(
    await runCommand(client, { kind: "update-queue", projectId: "prj_example", queueId: "que_example", changes: { concurrency: 8 } }, new Date()),
    /^Concurrency 8$/m,
  );
  assert.equal(lastRequest().method, "PATCH");
  assert.deepEqual(lastRequest().body, { concurrency: 8 });

  const schedule = {
    id: "sch_example",
    name: "nightly",
    queue: "reports",
    cron: "0 3 * * *",
    timeZone: "America/Sao_Paulo",
    overlapPolicy: "skip",
    type: "report.build",
    payload: {},
    options: {},
    enabled: true,
    nextRunAt: "2026-12-10T06:00:00.000Z",
    lastRunAt: null,
    lastJobId: null,
    lastSkippedAt: null,
    createdAt: "2026-12-09T12:00:00.000Z",
  };
  nextResponse = schedule;
  const createdSchedule = await runCommand(client, {
    kind: "create-schedule",
    projectId: "prj_example",
    name: "nightly",
    queue: "reports",
    cron: "0 3 * * *",
    type: "report.build",
    data: {},
    timeZone: "America/Sao_Paulo",
    overlapPolicy: "skip",
  }, new Date());
  assert.deepEqual(lastRequest().body, {
    name: "nightly",
    queue: "reports",
    cron: "0 3 * * *",
    type: "report.build",
    payload: {},
    timeZone: "America/Sao_Paulo",
    overlapPolicy: "skip",
  });
  assert.match(createdSchedule, /^Time zone America\/Sao_Paulo$/m);
  assert.match(createdSchedule, /^Last job -$/m);

  nextResponse = { ...schedule, enabled: false, nextRunAt: null };
  assert.match(
    await runCommand(client, { kind: "pause-schedule", projectId: "prj_example", scheduleId: "sch_example" }, new Date()),
    /^Status  PAUSED$/m,
  );
  assert.equal(lastRequest().url, "http://runner.test/api/v1/projects/prj_example/schedules/sch_example/pause");

  nextResponse = schedule;
  await runCommand(client, { kind: "update-schedule", projectId: "prj_example", scheduleId: "sch_example", changes: { overlapPolicy: "allow" } }, new Date());
  assert.equal(lastRequest().method, "PATCH");
  assert.deepEqual(lastRequest().body, { overlapPolicy: "allow" });

  nextResponse = {
    deadLetters: [{
      id: "dlq_example",
      routingKey: "project.prj_example.execution.started",
      messageType: "execution.started",
      messageId: null,
      reason: "unauthenticated",
      sourceQueue: "runner.control-plane",
      deadLetteredAt: null,
      receivedAt: "2026-12-09T12:00:00.000Z",
      body: "{}",
      bodyTruncated: false,
      signed: false,
      replayedAt: null,
    }],
  };
  const listedDeadLetters = await runCommand(client, { kind: "list-dead-letters", projectId: "prj_example", reason: "unauthenticated" }, new Date());
  assert.equal(lastRequest().url, "http://runner.test/api/v1/dead-letters?reason=unauthenticated&projectId=prj_example");
  assert.equal(lastRequest().headers.authorization, "Bearer admin-token");
  assert.match(listedDeadLetters, /^dlq_example/m);

  nextResponse = { ...(nextResponse as { deadLetters: readonly Record<string, unknown>[] }).deadLetters[0], replayedAt: "2026-12-09T12:01:00.000Z" };
  assert.match(
    await runCommand(client, { kind: "replay-dead-letter", deadLetterId: "dlq_example" }, new Date()),
    /^Replayed 2026-12-09T12:01:00\.000Z$/m,
  );
  assert.equal(lastRequest().url, "http://runner.test/api/v1/dead-letters/dlq_example/replay");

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
