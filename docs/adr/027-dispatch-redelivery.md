# ADR 027: Redelivery of Dispatched Executions

## Status

Accepted

## Context

An `execution.requested` message can be lost after the Outbox publishes it. The topic exchange drops it when no worker has ever bound the queue, which happens to any Job submitted before the first worker of a queue starts. A worker dead-letters a request it cannot parse. A broker can lose a queue.

In all of these the Execution stays `dispatched`. No lease exists yet, so the reaper ignores it, the Job stays `queued` and its concurrency slot stays taken. Nothing noticed.

## Decision

Request a `dispatched` Execution again until a worker starts it.

- Executions record `dispatch_requested_at`. A sweeper in the control plane looks every second for `dispatched` Executions whose last request is older than `DISPATCH_REDELIVERY_SECONDS`, 60 by default, and `0` turns it off.
- For each one it writes a new `execution.requested` to the Outbox, with the same payload and a new message ID, and records an `EXECUTION_REDELIVERED` Job event.
- Requests are published with a per-message expiration equal to the interval, so the broker discards the copy that the new one replaces.

Nothing else changes: the Job stays `queued`, the attempt is not consumed and the slot is kept. The [start handshake](026-start-handshake.md) makes a surplus copy harmless, because only one start is accepted per Execution.

## Alternatives

### Time out the Execution and apply the retry policy

Rejected because it burns attempts while no worker is at fault. A worker outage longer than the retry budget would turn every waiting Job `dead`. Waiting for a worker is what a queue is for.

### Free the slot and return the Job to `pending`

Rejected because a free slot does not help when nobody consumes the queue, and each cycle would create another Execution row.

### Detect unroutable messages with the `mandatory` flag

Rejected because it covers only the unbound queue and needs return handling in the publisher. Dead-lettered and lost requests would stay stuck.

### A TTL on the worker queues

Rejected because changing the arguments of a durable queue that already exists fails its declaration.

## Consequences and trade-offs

- A lost request is recovered within one interval. A Job submitted before any worker bound its queue starts within one interval after a worker appears.
- A request that waits in a worker queue longer than the interval expires and re-enters at the tail. Order among waiting requests is approximate when workers are slower than the queue's concurrency.
- A request that a worker cannot parse is dead-lettered, and the control plane then fails its Execution and marks the Job dead. See [ADR 028](028-dead-letter-intake.md).
- The slot is still not released automatically. While no worker serves the queue, its Jobs wait; cancelling them is the way out.
- Each redelivery adds one Outbox row and one Job event. The number of stuck Executions per queue is bounded by its concurrency.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 013: Transactional Outbox](013-transactional-outbox.md)
- [ADR 021: Queue Concurrency Limit](021-queue-concurrency-limit.md)
- [ADR 023: Application-Level Dead-Lettering](023-application-level-dead-lettering.md)
- [ADR 026: Start Handshake Before the Handler Runs](026-start-handshake.md)
