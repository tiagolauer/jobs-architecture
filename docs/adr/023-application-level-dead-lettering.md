# ADR 023: Application-Level Dead-Lettering

## Status

Accepted

## Context

Consumers reject messages they can never process: an invalid envelope or payload, a protocol mismatch, or an error classified as permanent. They were rejected with `nack` and no requeue. No queue declared a dead-letter exchange, so RabbitMQ discarded them without a trace.

## Decision

Dead-letter in the application. Before settling a rejected delivery, the consumer republishes the original bytes to the durable fanout exchange `runner.dead-letter`, waits for the publisher confirm, and then acknowledges the original. The copy keeps the original routing key and carries three headers: `x-dead-letter-reason` (`invalid_message` or `rejected_by_consumer`), `x-dead-letter-source-queue` and `x-dead-lettered-at`. If the copy cannot be confirmed, the original is requeued.

The control plane bus and the worker transport both do this and both declare the exchange and the durable queue `runner.dead-letter` bound to it.

In the control plane, a consumer error that a retry cannot fix is dead-lettered as `rejected_by_consumer`: a report for an Execution that does not exist, or a state transition the domain forbids. Every other error is treated as transient and requeued after a one-second pause, so a database outage does not turn into a redelivery loop at full speed.

## Alternatives

### `x-dead-letter-exchange` queue arguments

Rejected because queue arguments are immutable. Every existing durable queue would have to be deleted and recreated, and a mismatch closes the channel on declare. Broker dead-lettering also cannot say why the consumer rejected the message.

### A broker policy

Viable and compatible with this decision, but it is configuration outside the repository and still carries no application reason.

### Store rejected messages in PostgreSQL

Rejected because rejection happens when the database or the payload may be the problem, and the broker already offers durable storage.

## Consequences and trade-offs

- Rejected messages are kept with their reason and origin and can be inspected or republished with standard RabbitMQ tooling.
- Copy and acknowledge are not atomic. A crash between them leaves one copy in the dead-letter queue and redelivers the original; this matches the at-least-once model.
- Nothing consumes or expires `runner.dead-letter`. It needs monitoring and, in production, a length or TTL policy.
- A dead-lettered `execution.requested` leaves its Execution `dispatched`. The Job keeps its concurrency slot and needs operator action.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 003: RabbitMQ Execution Broker](003-rabbitmq-execution-broker.md)
- [ADR 012: At-Least-Once Delivery](012-at-least-once-delivery.md)
