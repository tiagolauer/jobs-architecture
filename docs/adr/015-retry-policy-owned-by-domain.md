# ADR 015: Retry Policy Owned by the Domain

## Status

Accepted

## Context

Execution failure and lease expiry require a business decision: retry later or mark the Job `DEAD`. RabbitMQ can redeliver messages, but it does not know queue policy, Job overrides, whether an error is retryable, or the Job and Execution lifecycles.

## Decision

Keep retry policy in the Job domain and orchestration in the control plane. The policy supports fixed or exponential delay, caps delay at 300 seconds, and stops when the current attempt reaches `maxAttempts`. Each computed delay is shortened by a random amount of up to 20%, so the retry lands between 80% and 100% of the nominal delay and never beyond the cap. A `NonRetryableError` from the Worker SDK marks the serialized error as non-retryable and sends the Job directly to `DEAD`.

Retryable failures move the Job to `RETRYING` with `nextAttemptAt`. The Retry Coordinator claims due Jobs under PostgreSQL locking, creates the next Execution with `attempt + 1`, and writes its Outbox event in the same transaction.

## Alternatives

### RabbitMQ retry queues or broker redelivery policy

Rejected because broker configuration would own domain timing and exhaustion rules without atomically updating Job and Execution state.

### Worker-owned retry

Rejected because retry state would be lost with the worker process and would not provide a durable attempt history.

### Immediate retry in the failure consumer

Rejected because it would hold message processing open during backoff and make concurrent retry creation harder to coordinate.

## Consequences and trade-offs

- Retry decisions are persisted, queryable, and independent of broker topology.
- Each retry creates a distinct Execution; `(job_id, attempt)` prevents duplicate attempts.
- Jitter spreads retries of simultaneous failures over the last fifth of the delay. A retry can therefore run up to 20% earlier than the configured delay.
- A due retry waits while its queue is paused or at its concurrency limit.
- The polling coordinator can add up to its polling interval before a due retry is dispatched.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 013: Transactional Outbox](013-transactional-outbox.md)
- [ADR 014: Execution Leases](014-execution-leases.md)
