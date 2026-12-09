# ADR 028: Dead-Letter Intake

## Status

Accepted

Extended by [ADR 038](038-dead-letter-filters-and-replay.md) (filters and replay) and [ADR 040](040-finished-execution-metrics-by-cause.md) (undeliverable executions are counted).

## Context

Rejected messages were copied to the RabbitMQ queue `runner.dead-letter` and stayed there. Nothing consumed the queue, so it grew without bound, and reading it meant broker tooling that not every operator has at hand.

One kind of dead letter also hid a stuck Job. A worker that cannot parse an `execution.requested` dead-letters it, the Execution stays `dispatched`, and dispatch redelivery sends the same request again every interval. The Job held its concurrency slot until someone cancelled it.

## Decision

The control plane consumes `runner.dead-letter` and moves each message into the PostgreSQL table `dead_letters`: routing key, message type, message id when the body is a readable envelope, reason, source queue, both timestamps and the first 16 KiB of the body. A message is acknowledged only after its row is committed. If the insert fails, the message is requeued after the usual pause and stays in the broker.

`GET /api/v1/dead-letters` lists the newest rows and is admin-only, because a dead letter is not reliably tied to a project. The gauge `runner_dead_letters{reason}` counts the stored rows. The retention sweeper deletes rows older than `RETENTION_DAYS`.

When the dead letter is an `execution.requested` rejected as `invalid_message`, the same transaction fails the Execution it names, if that Execution is still `dispatched` on the same attempt and its Job is still `queued`. The Execution becomes `FAILED` with the non-retryable error `UndeliverableExecutionError` and the Job becomes `DEAD`, which frees the slot and stops redelivery. This adds two transitions: Execution `DISPATCHED -> FAILED` and Job `QUEUED -> DEAD`.

## Alternatives

### Leave the queue alone and document a broker policy

A length or TTL policy bounds the queue but throws messages away unseen, and it does nothing for the stuck Job.

### Write rejected messages to PostgreSQL at the moment of rejection

Still rejected, for the reason given in ADR 023: the rejecting consumer may be failing because of the database, and workers have no database at all. The broker stays the first durable stop; the intake drains it when the database is healthy.

### Cap redeliveries per Execution

A counter would end the loop without looking at dead letters, but it cannot tell "no worker is running" from "no worker can read this". The first should wait; only the second should fail.

### Fail the Execution on any dead-lettered request

Rejected. `rejected_by_consumer` also covers a worker that lost the broker while reporting. Killing the Job for a transient fault on one worker is worse than redelivering.

## Consequences and trade-offs

- `runner.dead-letter` stays near empty while the control plane is up. A depth that keeps growing now means the intake is failing.
- Dead letters can be read through the API and are bounded by retention instead of by broker policy.
- Insert and acknowledge are not atomic. A crash between them stores the same message twice.
- Bodies are truncated at 16 KiB and can contain Job payloads. Access is limited to the admin token.
- A request one outdated worker cannot read kills the Job even if a newer worker could have run it. Mixed worker versions on one queue are the operator's risk; the worker list shows each worker's protocol revision.
- The control plane now depends on reading its own dead-letter queue. A second system consuming that queue would compete with it.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 023: Application-Level Dead-Lettering](023-application-level-dead-lettering.md)
- [ADR 024: Operational Data Retention](024-operational-data-retention.md)
- [ADR 027: Dispatch Redelivery](027-dispatch-redelivery.md)
