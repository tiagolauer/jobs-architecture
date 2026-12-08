# ADR 012: At-Least-Once Delivery

## Status

Accepted

## Context

The control plane persists dispatch requests in an Outbox, retries publication after broker outages, and deduplicates consumed integration messages by `messageId`. Workers report `execution.started`, acknowledge the request once the control plane accepts the start ([ADR 026](026-start-handshake.md)), then run the handler and report its terminal result.

Failures can still create duplicate delivery. RabbitMQ may accept a publication before the control plane records it as published, and a worker may apply an external side effect before its terminal report reaches the control plane.

## Decision

Define the execution guarantee as at-least-once delivery. The platform preserves its own Job and Execution invariants across duplicate messages, but it does not promise that a handler runs exactly once.

Handlers that create external side effects must use an idempotency key, a uniqueness constraint, or fencing validation appropriate to the external system.

## Alternatives

### Exactly-once execution

Rejected because a PostgreSQL transaction cannot atomically include arbitrary handler side effects. Broker deduplication alone would not close the failure window between an external effect and the terminal report.

### At-most-once delivery

Rejected because acknowledging before durable acceptance would avoid some duplicates by allowing work to disappear during worker or network failure.

## Consequences and trade-offs

- Persisted state tolerates repeated message IDs and equivalent terminal events.
- Duplicate `execution.requested` delivery can run the same handler more than once.
- Recovery favors eventual completion over suppression of every duplicate side effect.
- Conflicting terminal events are rejected instead of rewriting an already terminal Execution.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 013: Transactional Outbox](013-transactional-outbox.md)
- [ADR 014: Execution Leases](014-execution-leases.md)
- [ADR 016: Fencing Tokens](016-fencing-tokens.md)
