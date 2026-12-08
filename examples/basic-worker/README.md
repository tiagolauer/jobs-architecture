# Basic worker

An executable example for the `@jobs-architecture/worker` API. It consumes one queue and registers three job types:

- `demo.echo` returns the submitted payload.
- `demo.wait` waits 25 ms and returns the submitted payload.
- `demo.fail` throws `Error("demo.fail failed intentionally")`.

## Run locally

Start PostgreSQL and RabbitMQ from the repository root:

```powershell
docker compose -f infra/docker/compose.yaml up -d
```

Build and start the Control Plane in one terminal. `ADMIN_TOKEN` must have at least 32 characters:

```powershell
pnpm --filter @jobs-architecture/protocol build
pnpm --filter @jobs-architecture/control-plane build
$env:DATABASE_URL = "postgres://postgres:postgres@localhost:5432/control_plane"
$env:RABBITMQ_URL = "amqp://guest:guest@localhost:5672"
$env:ADMIN_TOKEN = "replace-with-a-secret-of-32-characters-or-more"
node apps/control-plane/dist/server.js
```

Build the CLI, create a project and its `default` queue, then retain the printed project ID and API key:

```powershell
pnpm --filter @jobs-architecture/cli build
$env:RUNNER_ADMIN_TOKEN = "replace-with-a-secret-of-32-characters-or-more"
node packages/cli/dist/index.js projects create demo
$env:RUNNER_API_KEY = "rk_your_project_api_key"
node packages/cli/dist/index.js queues create default --project prj_your_project_id
```

In a second terminal, start this worker with the same project, queue, and RabbitMQ URL. `WORKER_CONCURRENCY` is optional and bounds the handlers this process runs at once:

```powershell
$env:PROJECT_ID = "prj_your_project_id"
$env:QUEUE_NAME = "default"
$env:RABBITMQ_URL = "amqp://guest:guest@localhost:5672"
$env:WORKER_CONCURRENCY = "2"
pnpm --filter @jobs-architecture/basic-worker build
pnpm --filter @jobs-architecture/basic-worker start
```

Submit a job, then query it with the job ID printed by the CLI:

```powershell
node packages/cli/dist/index.js jobs submit demo.echo --project $env:PROJECT_ID --queue $env:QUEUE_NAME --data '{"message":"hello"}'
node packages/cli/dist/index.js jobs get job_your_job_id --project $env:PROJECT_ID
```

Use `demo.wait` the same way. Both `demo.echo` and `demo.wait` publish `execution.succeeded`; the Control Plane records the execution and job as `succeeded` with the original payload as the result. `demo.fail` publishes `execution.failed` on every attempt; the Control Plane records each execution as `failed`, retries according to the queue policy, and leaves the job `dead` after the third attempt.

## Local handler smoke check

```powershell
pnpm --filter @jobs-architecture/basic-worker smoke
```

This directly checks the three handlers and does not connect to RabbitMQ.
