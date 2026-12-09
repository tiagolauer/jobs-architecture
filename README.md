# Jobs Architecture

A distributed job platform built to make its reliability trade-offs explicit. A control plane accepts jobs over HTTP and keeps all state in PostgreSQL, RabbitMQ carries execution requests, and workers run handlers in their own processes.

Delivery is **at least once**. The platform keeps its own state consistent under duplicates, crashes and broker outages, but a handler can run more than once. [Execution semantics](docs/architecture/execution-semantics.md) lists every guarantee and every remaining failure window.

## Status

This is a personal engineering lab, not a product. It is built and tested end to end, but it has never run in production and has a single maintainer. There is no compatibility promise: the HTTP API, the message protocol and the database schema can change between commits, and the packages are not published to npm.

Issues and pull requests are welcome. There is no support commitment. To report a vulnerability, see [SECURITY.md](SECURITY.md).

## What it does

- Submits immediate, delayed or recurring jobs, with idempotency keys and a per-job priority.
- Retries with fixed or exponential backoff and jitter, up to a per-queue or per-job attempt limit.
- Detects crashed workers through heartbeat-renewed leases and retries their work with a higher fencing token.
- Enforces a per-queue concurrency limit, execution timeouts and cooperative cancellation.
- Lets operators pause and resume queues and drain workers.
- Authenticates every API call with an admin token or a per-project API key, and can require workers to sign what they publish with a per-project key.
- Exposes health probes and Prometheus metrics, dead-letters rejected messages and trims operational tables.

## Repository layout

| Path | Contents |
| --- | --- |
| `apps/control-plane` | Fastify API, dispatch, scheduler, retry coordinator, lease reaper, outbox publisher, retention sweeper. |
| `packages/protocol` | Message envelopes, schemas and routing contracts shared by both sides. |
| `packages/worker` | Worker SDK: handler registration, heartbeats, timeouts, cancellation, drain. |
| `packages/cli` | `runner`, a command line client for the API. |
| `packages/testing` | Testcontainers helpers for PostgreSQL and RabbitMQ. |
| `examples/basic-worker` | A runnable worker with three demo handlers. |
| `tests/e2e`, `tests/failures` | End-to-end and failure-injection suites. |
| `docs` | [Architecture overview](docs/architecture/overview.md), [execution semantics](docs/architecture/execution-semantics.md) and [decision records](docs/adr). |

## Quick start

Requirements: Node.js 24, pnpm 10 and Docker. Commands use PowerShell syntax.

```powershell
pnpm install
pnpm build
docker compose -f infra/docker/compose.yaml up -d
```

Start the control plane. `ADMIN_TOKEN` must have at least 32 characters:

```powershell
$env:DATABASE_URL = "postgres://postgres:postgres@localhost:5432/control_plane"
$env:RABBITMQ_URL = "amqp://guest:guest@localhost:5672"
$env:ADMIN_TOKEN = node -e "console.log(require('node:crypto').randomBytes(32).toString('base64url'))"
node apps/control-plane/dist/server.js
```

In a second terminal, create a project and a queue. Creating a project prints its API key once; the server stores only a hash of it.

```powershell
$env:RUNNER_ADMIN_TOKEN = "<the ADMIN_TOKEN value>"
node packages/cli/dist/index.js projects create demo
$env:RUNNER_API_KEY = "<the printed API key>"
$env:PROJECT_ID = "<the printed project ID>"
node packages/cli/dist/index.js queues create default --project $env:PROJECT_ID --concurrency 2
```

Start the example worker in a third terminal:

```powershell
$env:PROJECT_ID = "<the project ID>"
$env:QUEUE_NAME = "default"
$env:RABBITMQ_URL = "amqp://guest:guest@localhost:5672"
pnpm --filter @jobs-architecture/basic-worker build
pnpm --filter @jobs-architecture/basic-worker start
```

Submit and inspect a job:

```powershell
node packages/cli/dist/index.js jobs submit demo.echo --project $env:PROJECT_ID --queue default --data '{"message":"hello"}'
node packages/cli/dist/index.js jobs get <jobId> --project $env:PROJECT_ID
node packages/cli/dist/index.js jobs list --project $env:PROJECT_ID --status succeeded
```

To run the control plane in a container instead, set `ADMIN_TOKEN` and use the `app` profile:

```powershell
docker compose -f infra/docker/compose.yaml --profile app up -d --build
```

## Configuration

### Control plane

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | required | PostgreSQL connection string. Migrations run at startup. |
| `RABBITMQ_URL` | required | RabbitMQ connection string. |
| `ADMIN_TOKEN` | required | Bearer token for administrative access. At least 32 characters. |
| `METRICS_TOKEN` | unset | When set, `GET /metrics` requires it as a bearer token. At least 32 characters. |
| `WORKER_KEY_SECRET` | unset | Master secret from which per-project worker keys are derived. At least 32 characters. Without it workers cannot be required to sign their messages. |
| `PORT` | `3000` | HTTP port. |
| `LOG_LEVEL` | `info` | `fatal`, `error`, `warn`, `info`, `debug`, `trace` or `silent`. |
| `RETENTION_DAYS` | `7` | Age after which published outbox rows, processed inbox rows, stored dead letters and events of finished jobs are deleted. `0` disables the sweeper. |
| `JOB_RETENTION_DAYS` | `0` | Age after which finished jobs are deleted with their executions, events and idempotency keys. `0` keeps them forever. |
| `DISPATCH_REDELIVERY_SECONDS` | `60` | Interval after which a dispatched execution that no worker started is requested again. Requests expire in the broker after the same interval. `0` disables both. |
| `SHUTDOWN_TIMEOUT_MS` | `30000` | Time allowed for a graceful shutdown before the process exits with an error. |

Invalid configuration stops the process at startup with every problem listed.

### CLI

| Variable | Purpose |
| --- | --- |
| `RUNNER_API_URL` | Control plane URL. Defaults to `http://localhost:3000`. |
| `RUNNER_ADMIN_TOKEN` | Used for `projects create` and `projects list`, and for project commands when no API key is set. |
| `RUNNER_API_KEY` | Project API key used for every project-scoped command. |

Run `runner` without arguments for the full command list.

### Worker

`createWorker` reads `RABBITMQ_URL` unless a transport is injected, and signs every message it publishes when given `workerKey` or `RUNNER_WORKER_KEY`. `concurrency` bounds the handlers one process runs at a time; without it the process runs every delivery it receives and relies on the queue limit. The example worker reads it from `WORKER_CONCURRENCY`.

A handler receives the payload and a context with the execution and job ids, the attempt, the fencing token, an `AbortSignal` and, when the job was submitted with one, the caller's `traceparent`.

A worker runs a handler only after the control plane accepts the start. `startDecisionTimeoutMs`, five seconds by default, is how long it waits before asking again.

## HTTP API

All `/api` routes require `Authorization: Bearer <token>`. The admin token can call everything. A project API key can call only routes under its own project.

| Method and path | Purpose |
| --- | --- |
| `POST /api/v1/projects` | Create a project and return its API key. Admin only. |
| `GET /api/v1/projects` | List projects. Admin only. |
| `GET /api/v1/projects/:projectId` | Get a project. |
| `POST /api/v1/projects/:projectId/api-key` | Replace every API key of the project with a new one. All previous keys stop working. |
| `GET /api/v1/projects/:projectId/api-keys` | List the project's API keys: id, name and creation time. Key values are never returned again. |
| `POST /api/v1/projects/:projectId/api-keys` | Issue an additional named key and return its value once. Existing keys keep working. |
| `DELETE /api/v1/projects/:projectId/api-keys/:keyId` | Revoke one key. |
| `POST`, `GET /api/v1/projects/:projectId/queues` | Create or list queues. |
| `GET /api/v1/projects/:projectId/queues/:queueId` | Get a queue. |
| `PATCH /api/v1/projects/:projectId/queues/:queueId` | Change `concurrency`, `maxAttempts`, `timeoutMs` or `retryPolicy`. Takes effect on the next dispatch or retry decision; attempts already dispatched keep what they were sent with. |
| `POST /api/v1/projects/:projectId/queues/:queueId/pause`, `/resume` | Stop or restart dispatch for a queue. |
| `POST /api/v1/projects/:projectId/jobs` | Submit a job. Accepts `scheduledAt`, `options.maxAttempts`, `options.timeoutMs`, `options.priority` (-100 to 100, higher first inside its queue), an `Idempotency-Key` header and a W3C `traceparent` header that is handed to the handler. |
| `GET /api/v1/projects/:projectId/jobs` | List jobs, newest first. Filters: `status`, `queue`. Pagination: `limit` (1 to 200, default 50) and `cursor`. |
| `GET /api/v1/projects/:projectId/jobs/:jobId` | Get a job. |
| `POST /api/v1/projects/:projectId/jobs/:jobId/cancel` | Cancel a pending, scheduled, retrying or queued job, or request cancellation of a running one. |
| `GET /api/v1/projects/:projectId/jobs/:jobId/executions` | List the attempts of a job. |
| `GET /api/v1/projects/:projectId/executions/:executionId` | Get one attempt. |
| `POST`, `GET /api/v1/projects/:projectId/schedules` | Create or list recurring schedules. A schedule takes `name`, `queue`, `cron` (five fields, UTC), `type`, `payload` and the same `options` as a job. |
| `GET`, `DELETE /api/v1/projects/:projectId/schedules/:scheduleId` | Get or delete a schedule. |
| `POST /api/v1/projects/:projectId/schedules/:scheduleId/pause`, `/resume` | Stop or restart a schedule. Resuming continues from the present; missed runs are not replayed. |
| `POST /api/v1/projects/:projectId/worker-key` | Issue a new worker key and return it. From then on the project's workers must sign their messages. The previous key stays valid until the next rotation. |
| `GET /api/v1/projects/:projectId/worker-key` | Report whether worker signatures are required and the current key version. |
| `GET /api/v1/projects/:projectId/workers` | List workers. Filter: `status` (`online`, `offline`). |
| `GET /api/v1/projects/:projectId/workers/:workerId` | Get a worker, including the protocol revision it announced and whether it matches the control plane. |
| `POST /api/v1/projects/:projectId/workers/:workerId/drain` | Ask a worker to finish its active work and stop. |
| `GET /api/v1/dead-letters` | List the newest dead-lettered messages. Admin only. `limit` from 1 to 200, default 50. |

Errors share one shape: `{ "error": { "code", "message", "requestId" } }`.

## Operations

| Endpoint | Purpose |
| --- | --- |
| `GET /health/live` | The process is up. |
| `GET /health/ready` | PostgreSQL and RabbitMQ are reachable. Answers `503` with a per-dependency report otherwise. |
| `GET /metrics` | Prometheus metrics. |

The probes are not authenticated, and `/metrics` is open unless `METRICS_TOKEN` is set. Keep the port on a private network either way.

Metrics worth alerting on:

- `runner_jobs{project_id,queue,status}`: unfinished jobs. A growing `pending` series means a queue is paused, saturated or has no workers.
- `runner_outbox_pending_events` and `runner_outbox_oldest_pending_age_seconds`: dispatch is not reaching the broker.
- `runner_workers_online`: workers with a heartbeat in the last 30 seconds.
- `runner_dead_letters{reason}`: rejected messages kept by the control plane. Any growth deserves a look.
- `runner_http_request_duration_seconds`: API latency by route and status.
- `runner_executions_finished_total{status}`, `runner_execution_duration_seconds{status}` and `runner_execution_start_delay_seconds`: throughput, run time and the wait between dispatch and start. They count executions a worker reported; abandoned leases are not included.
- `runner_start_decision_duration_seconds{decision}`: time the control plane takes to answer a start request.

The last two groups are kept in the process: they reset on restart and each control plane instance reports its own.

Messages a consumer rejects are copied to the RabbitMQ queue `runner.dead-letter` with their reason and source queue. The control plane drains that queue into PostgreSQL, where `GET /api/v1/dead-letters` lists them. If a worker could not read an execution request, the job behind it is marked dead instead of being redelivered forever. A `runner.dead-letter` depth that keeps growing means the control plane is not draining it.

By default jobs and executions are never deleted: the retention sweeper only trims the outbox, the inbox, stored dead letters and events of finished jobs. Set `JOB_RETENTION_DAYS` to also delete finished jobs.

All workers of a project consume a queue from one RabbitMQ queue, `work.{projectId}.{queue}`. Versions before this used `worker.{projectId}.{name}.{queue}`; delete those queues after upgrading, or they keep receiving copies nobody reads.

## Development

```powershell
pnpm typecheck
pnpm test            # unit, architecture and integration tests
pnpm test:e2e        # builds, then runs tests/e2e, including the real server process
pnpm test:failures   # worker crash, broker and database outages, control plane restart, two control planes, duplicates
pnpm test:load       # 300 jobs through two workers; prints throughput and start latency
```

Integration, end-to-end, failure and load suites start PostgreSQL and RabbitMQ through Testcontainers and are skipped when Docker is not running.

### Measured

One run of `pnpm test:load` on a GitHub-hosted runner, December 2026: 300 no-op jobs, two workers, queue concurrency 20, everything in one process next to its containers.

| | p50 | p95 | p99 | max |
| --- | --- | --- | --- | --- |
| Start handshake, as the worker sees it | 33 ms | 68 ms | 85 ms | 88 ms |
| Dispatch to start | 1057 ms | 1154 ms | 1170 ms | 1193 ms |

Throughput was 10 jobs per second, with the control plane on its production poll intervals. The handshake is not what bounds it. When a slot frees up, the next job waits for a pass of the dispatch scheduler and then for a pass of the outbox publisher, and both poll once a second. A slot therefore turns over about every two seconds. An earlier run reported 19.8 jobs per second because its harness shortened the scheduler interval to 25 ms. This is one sample on shared hardware, useful for proportions and not as a benchmark.

## Known limits

- Worker signatures are opt-in per project and cover only what workers publish. Messages from the control plane to workers are not signed, and payloads are not encrypted, so a shared broker still needs its own permissions.
- While no worker serves a queue, its dispatched jobs keep their concurrency slots. Requests are delivered again automatically, but only cancelling the jobs frees the slots.
- Handlers do not start while the control plane is down: a worker waits for its start to be accepted.
- Cancellation and timeouts are cooperative: a handler that ignores its `AbortSignal` keeps running.
- Schedules run in UTC, are not edited in place and do not prevent overlap: a job that outlives its period does not stop the next one from being created.
- Priority orders the pending jobs of one queue. It does not preempt running work, and a steady stream of high-priority jobs starves the rest.

## License

[MIT](LICENSE).
