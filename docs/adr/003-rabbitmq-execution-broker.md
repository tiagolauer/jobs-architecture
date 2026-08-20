# ADR 003: RabbitMQ Execution Broker

## Status

Accepted

## Context

Milestone 2 needs to deliver `execution.requested` messages to workers and return worker registration plus execution events to the control plane. The implemented transport uses RabbitMQ with a durable topic exchange, durable worker queues, routing keys scoped by project and queue, persistent messages, and publisher confirms.

The broker is a transport for execution commands and events. PostgreSQL remains the system of record for jobs and executions; RabbitMQ does not replace that state.

## Decision

Use RabbitMQ as the execution broker for Milestone 2.

The control plane publishes execution requests and consumes execution events through the message-bus contract. Workers subscribe to the queues they declare and publish registration, started, succeeded, and failed messages through the same broker.

## Alternatives

### NATS JetStream

JetStream provides durable streams and consumer state, but would add a different server, delivery model, and client protocol without an implemented need for stream replay or retention.

### Kafka

Kafka is suited to partitioned event logs and high-throughput replay. Its cluster and topic-partition operational model is heavier than the current queue-oriented worker routing needs.

### PostgreSQL polling

Polling a database table avoids a separate broker, but pushes worker wake-up, polling cadence, and concurrent-claim behavior into the database path. The current implementation already has broker-based routing and acknowledgement semantics.

## Trade-offs

RabbitMQ adds a service dependency and requires operating exchanges, queues, connections, and credentials. In return, it provides the routing and consumer acknowledgement primitives used by the current worker runtime without moving execution delivery into the database.

Publisher confirms and durable messages do not make job/execution persistence and publication atomic. Milestone 2 has no transactional outbox, retry policy, lease, heartbeat, or DLQ recovery flow. Broker delivery must therefore not be described as an end-to-end completion guarantee.

## Related

- [ADR 002: Job versus Execution](002-job-vs-execution.md)
- [ADR 004: Worker runtime abstraction](004-worker-runtime-abstraction.md)
- [ADR 010: PostgreSQL system of record](010-postgresql-system-of-record.md)
