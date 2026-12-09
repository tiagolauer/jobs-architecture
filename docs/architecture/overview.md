# Distributed Job Platform Architecture Overview

This document describes the system as implemented through Milestone 4 and the operations hardening that followed it. The control plane is a modular Fastify application, PostgreSQL is the system of record, RabbitMQ transports execution messages, and workers run handlers outside the control plane.

## Components

| Component | Responsibility |
| --- | --- |
| Projects | Defines the tenant boundary and owns the project API key. |
| Queues | Stores concurrency, timeout, retry strategy, delay, maximum attempts and the active or paused status. |
| Jobs | Records submitted intent, schedule, lifecycle, retry time, and reliability history. |
| Executions | Records each concrete attempt, worker, lease, fencing token, result, or error. |
| Workers | Registers capabilities and records the last heartbeat. |
| Auth | Authenticates the admin token and project API keys and scopes each request to a project. |
| Scheduler Coordinator | Dispatches due scheduled Jobs and the pending backlog of active queues with free slots. |
| Retry Coordinator | Creates the next attempt when a retry becomes due and its queue has a free slot. |
| Lease Reaper | Marks Executions with expired leases as abandoned and applies the retry policy. |
| Dispatch Redelivery | Requests a dispatched Execution again when no worker started it within the configured interval. |
| Schedule Coordinator | Creates the Job of each due recurring schedule through the idempotent path and advances the schedule. |
| Dead-letter intake | Moves rejected messages from RabbitMQ into PostgreSQL and fails Executions whose request a worker could not read. |
| Outbox | Commits outgoing execution and cancellation requests with domain state and publishes them later. |
| Inbox | Deduplicates consumed integration messages in the state-change transaction. |
| Retention Sweeper | Deletes old published Outbox rows, processed Inbox rows, stored dead letters and events of finished Jobs, and finished Jobs when job retention is set. |
| Observability | Serves readiness, Prometheus metrics read from PostgreSQL, and structured logs. |
| RabbitMQ adapters | Route persistent protocol messages, reconnect subscriptions and dead-letter rejected deliveries. |
| Worker runtime | Registers handlers, asks the control plane to accept each start before running it, heartbeats, enforces timeouts, honours cancellation and drain, and reports results. |

## Execution flow

```text
API / CLI  --(Bearer token)-->  Auth
    |
    v
PostgreSQL: Job (+ Execution + Outbox when the queue is active and has a free slot)
    |                                   ^
    |                                   |  Scheduler / Retry Coordinator
    v                                   |  (pending, scheduled and retrying Jobs)
Outbox Publisher -> RabbitMQ -> Worker Runtime -> User Handler
                                             |
                                             v
RabbitMQ -> Inbox -> PostgreSQL lifecycle and history
```

A Job is dispatched immediately when its queue is active, below its concurrency limit and has no older pending Jobs. Otherwise it waits in PostgreSQL as `pending`, `scheduled` or `retrying` until a coordinator dispatches it. Retries create new Executions after the configured backoff. Heartbeats renew running leases. Expired leases become `ABANDONED` and enter the same retry decision used by failed Executions.

A worker that receives a request reports `execution.started` and waits for the control plane to accept it before the handler runs. A request for a cancelled, finished or foreign Execution is rejected and dropped. A dispatched Execution that no worker starts is requested again until one does.

## Job lifecycle

```text
scheduled --> pending --> queued --> running --> succeeded
    |            |           |         |  |
    |            |           |         |  +--> retrying --> queued (next attempt)
    |            |           |         |  +--> dead
    +------------+-----------+--> cancelled <--- cancelling <--+
```

A `retrying` Job can also be cancelled directly while it waits for its next attempt.

`queued`, `running` and `cancelling` Jobs hold one slot of their queue's concurrency. An Execution ends as `succeeded`, `failed`, `timed_out`, `abandoned` or `cancelled`.

## Module boundaries

Feature modules are organized into `domain`, `application`, `http`, and `infrastructure` directories. Domain policy does not import RabbitMQ or PostgreSQL implementations. `src/composition/` is the single composition root: it creates the adapters, applies migrations, registers consumers, builds the background processes and the HTTP app, and closes them in order. `server.ts` validates the environment, calls it and handles `SIGTERM` and `SIGINT`. The integration-level tests call the same function; see [ADR 034](../adr/034-single-composition-root.md).

```text
HTTP and messaging adapters
          |
          v
Application services ----> repository and transport contracts
          |                              |
          v                              v
Domain policy                PostgreSQL and RabbitMQ adapters
```

## Persistence and delivery

PostgreSQL stores Projects, API key hashes, Queues, Jobs, Executions, Workers, Outbox rows, Inbox rows, idempotency keys, and Job reliability events. Job dispatch writes domain state and its outgoing request atomically. RabbitMQ publication and handler side effects remain outside that database transaction.

Delivery is at least once. Duplicate messages are tolerated without corrupting platform state, but a handler can execute more than once. External side effects require handler-level idempotency or enforcement of the supplied fencing token.

See [Execution semantics](execution-semantics.md) for the exact guarantees and remaining failure windows.

## Operations

| Concern | Mechanism |
| --- | --- |
| Authentication | Admin token from the environment; several hashed API keys per project; optional signed worker messages per project. |
| Backpressure | Per-queue concurrency enforced at dispatch; optional per-worker concurrency. |
| Incident controls | Queue pause and resume, Job cancellation, remote worker drain. |
| Health | `/health/live`, `/health/ready` (PostgreSQL and RabbitMQ). |
| Metrics | `/metrics`, optionally behind a token: unfinished Jobs per queue and status, pending Outbox events and age, online workers, stored dead letters, HTTP latency, finished Executions, run time and start latency. |
| Rejected messages | Copied to the `runner.dead-letter` queue with reason and source, then moved by the control plane into the `dead_letters` table. |
| Table growth | Retention Sweeper for Outbox, Inbox, dead letters and Job events. Finished Jobs are deleted only when `JOB_RETENTION_DAYS` is set. |

## Decisions

- [ADR 001: Modular Monolith Control Plane](../adr/001-modular-monolith-control-plane.md)
- [ADR 002: Job Versus Execution](../adr/002-job-vs-execution.md)
- [ADR 003: RabbitMQ Execution Broker](../adr/003-rabbitmq-execution-broker.md)
- [ADR 004: Worker Runtime Abstraction](../adr/004-worker-runtime-abstraction.md)
- [ADR 010: PostgreSQL System of Record](../adr/010-postgresql-system-of-record.md)
- [ADR 012: At-Least-Once Delivery](../adr/012-at-least-once-delivery.md)
- [ADR 013: Transactional Outbox](../adr/013-transactional-outbox.md)
- [ADR 014: Execution Leases](../adr/014-execution-leases.md)
- [ADR 015: Retry Policy Owned by the Domain](../adr/015-retry-policy-owned-by-domain.md)
- [ADR 016: Fencing Tokens](../adr/016-fencing-tokens.md)
- [ADR 017: Scheduled Jobs and Scheduler Polling](../adr/017-scheduled-jobs-and-scheduler-polling.md)
- [ADR 018: Cooperative Cancellation](../adr/018-cooperative-cancellation.md)
- [ADR 019: Worker-Enforced Execution Timeouts](../adr/019-worker-enforced-execution-timeouts.md)
- [ADR 020: Queue Pause and Remote Worker Drain](../adr/020-queue-pause-and-worker-drain.md)
- [ADR 021: Queue Concurrency Limit](../adr/021-queue-concurrency-limit.md)
- [ADR 022: Project API Keys](../adr/022-project-api-keys.md)
- [ADR 023: Application-Level Dead-Lettering](../adr/023-application-level-dead-lettering.md)
- [ADR 028: Dead-Letter Intake](../adr/028-dead-letter-intake.md)
- [ADR 029: One Work Queue per Project Queue](../adr/029-shared-work-queues.md)
- [ADR 024: Operational Data Retention](../adr/024-operational-data-retention.md)
- [ADR 025: State-Derived Observability](../adr/025-state-derived-observability.md)
