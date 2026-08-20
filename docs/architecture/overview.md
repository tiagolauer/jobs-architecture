# Distributed Job Platform Architecture Overview

This document describes the system implemented through Milestone 3. The control plane remains a modular Fastify application, PostgreSQL is the system of record, RabbitMQ transports execution messages, and workers run handlers outside the control plane.

## Components

| Component | Responsibility |
| --- | --- |
| Projects | Defines the tenant boundary. |
| Queues | Stores concurrency, timeout, retry strategy, delay, and maximum attempts. |
| Jobs | Records submitted intent, lifecycle, retry time, and reliability history. |
| Executions | Records each concrete attempt, worker, lease, fencing token, result, or error. |
| Workers | Registers capabilities and records the last heartbeat. |
| Outbox | Commits outgoing execution requests with domain state and publishes them later. |
| Inbox | Deduplicates consumed integration messages in the state-change transaction. |
| RabbitMQ adapters | Route persistent protocol messages and reconnect subscriptions. |
| Worker runtime | Registers handlers, acknowledges accepted work, heartbeats, drains, and reports results. |

## Execution flow

```text
API / CLI
    |
    v
PostgreSQL: Job + Execution + Outbox
    |
    v
Outbox Publisher -> RabbitMQ -> Worker Runtime -> User Handler
                                             |
                                             v
RabbitMQ -> Inbox -> PostgreSQL lifecycle and history
```

Retries create new Executions after the configured backoff. Heartbeats renew running leases. Expired leases become `ABANDONED` and enter the same retry decision used by failed Executions.

## Module boundaries

Feature modules are organized into `domain`, `application`, `http`, and `infrastructure` directories. Domain policy does not import RabbitMQ or PostgreSQL implementations. The composition root creates adapters, applies migrations, registers consumers, and starts the Outbox Publisher, Retry Coordinator, and Lease Reaper.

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

PostgreSQL stores Projects, Queues, Jobs, Executions, Workers, Outbox rows, Inbox rows, idempotency keys, and Job reliability events. Job dispatch writes domain state and its outgoing request atomically. RabbitMQ publication and handler side effects remain outside that database transaction.

Delivery is at least once. Duplicate messages are tolerated without corrupting platform state, but a handler can execute more than once. External side effects require handler-level idempotency or enforcement of the supplied fencing token.

See [Execution semantics](execution-semantics.md) for the exact guarantees and remaining failure windows.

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
