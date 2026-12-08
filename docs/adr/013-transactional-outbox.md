# ADR 013: Transactional Outbox

## Status

Accepted

## Context

Writing a Job and Execution to PostgreSQL and then publishing directly to RabbitMQ leaves a loss window: the database commit can succeed before the process publishes the execution request.

## Decision

Persist the Job transition, Execution, Job event, and `execution.requested` Outbox row in one PostgreSQL transaction. A separate publisher claims pending rows with `FOR UPDATE SKIP LOCKED`, publishes persistent messages with RabbitMQ publisher confirms, and sets `published_at` only after confirmation. Failed publications remain pending and increment `publish_attempts`.

PostgreSQL remains the system of record. RabbitMQ transports the persisted intent.

## Alternatives

### Direct database-and-broker dual write

Rejected because the two systems cannot commit atomically and a process crash can permanently lose dispatch.

### Distributed transaction

Rejected because it would add coordination and operational complexity that RabbitMQ and the current PostgreSQL adapter do not need to share.

### Poll Jobs directly

Rejected because it would mix execution delivery with the Job model and duplicate the explicit event payload already required by the worker protocol.

## Consequences and trade-offs

- Broker outages delay dispatch without losing the persisted request.
- Multiple publishers can claim different rows concurrently.
- Dispatch is asynchronous and depends on the publisher loop.
- A broker confirm followed by failure before the database marks the row can publish the same request again. Consumers and handlers must tolerate this at-least-once window.
- Published rows are removed after the retention window defined in [ADR 024](024-operational-data-retention.md).

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 010: PostgreSQL System of Record](010-postgresql-system-of-record.md)
- [ADR 012: At-Least-Once Delivery](012-at-least-once-delivery.md)
