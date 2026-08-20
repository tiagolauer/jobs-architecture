# ADR 014: Execution Leases

## Status

Accepted

## Context

RabbitMQ acknowledgement records that a worker accepted a delivery, not that the handler completed. Without an expiry mechanism, a worker crash after acknowledgement can leave an Execution in `RUNNING` indefinitely.

## Decision

Give every Execution attempt a unique `leaseId`, an expiry timestamp, and a fencing token. `execution.started` opens a 30-second lease. While ready or draining, the worker sends heartbeats every 10 seconds with its active Executions. The control plane renews a lease only when the Execution is `RUNNING` and the worker ID, lease ID, and fencing token all match.

A reaper claims expired leases, transitions their Executions from `RUNNING` to `ABANDONED`, and applies the domain retry policy. Worker online status is separately derived from its last heartbeat with a 30-second timeout.

## Alternatives

### Worker registration as liveness

Rejected because registration proves only that a worker started at some point.

### RabbitMQ consumer presence

Rejected because a live connection does not prove that a specific acknowledged handler is still progressing.

### No expiry, manual recovery

Rejected because accepted work would remain stuck until an operator changed persisted state.

## Consequences and trade-offs

- Worker crashes become detectable and recoverable through a new attempt.
- Lease and retry state survive control plane restarts because they live in PostgreSQL.
- Delayed heartbeats or a network partition can abandon an Execution whose handler is still running, so overlapping work remains possible.
- An abandoned Execution cannot return to `RUNNING`; a replacement receives a new lease and higher fencing token.
- Lease duration and heartbeat intervals trade recovery speed against false expiry risk.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 012: At-Least-Once Delivery](012-at-least-once-delivery.md)
- [ADR 015: Retry Policy Owned by the Domain](015-retry-policy-owned-by-domain.md)
- [ADR 016: Fencing Tokens](016-fencing-tokens.md)
