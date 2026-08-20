# ADR 016: Fencing Tokens

## Status

Accepted

## Context

A lease can expire while the original handler is still running. The control plane may then create a replacement attempt, leaving old and new workers able to reach the same external resource.

## Decision

Assign each Execution a fencing token equal to its attempt number. Tokens therefore increase monotonically for attempts of the same Job. Include the token in `execution.requested`, active heartbeat entries, and the handler execution context.

The control plane checks the token when renewing a lease. External systems may also store the highest accepted token and reject writes from older attempts.

This is fencing support, not universal fencing enforcement. The platform cannot require an arbitrary database, payment provider, or other side-effect target to validate the token.

## Alternatives

### No fencing metadata

Rejected because handlers would have no platform-provided way to distinguish a replacement attempt from a stale worker.

### Platform-enforced fencing for every side effect

Rejected because the worker runtime does not control arbitrary external resources used by handlers.

### Globally monotonic tokens

Rejected because recovery only requires ordering attempts of the same Job; the existing attempt number already provides that order.

## Consequences and trade-offs

- Attempts for one Job expose tokens `1`, `2`, `3`, and so on.
- Correct external enforcement can reject writes from an older attempt after reassignment.
- Systems that ignore the token remain exposed to duplicate or stale side effects.
- Duplicate delivery of the same Execution carries the same token, so fencing does not replace handler idempotency.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 012: At-Least-Once Delivery](012-at-least-once-delivery.md)
- [ADR 014: Execution Leases](014-execution-leases.md)
