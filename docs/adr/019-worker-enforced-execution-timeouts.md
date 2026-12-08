# ADR 019: Worker-Enforced Execution Timeouts

## Status

Accepted

## Context

Queues store `timeoutMs` and Jobs can override it, but nothing limited how long a handler ran. A stuck handler that keeps heartbeating holds its lease indefinitely, so the lease alone does not bound execution time.

## Decision

Carry the effective timeout (`job.options.timeoutMs`, otherwise the queue value) in `execution.requested` and enforce it in the worker runtime.

The runtime races the handler against a timer. On expiry it aborts the handler's `AbortSignal` with an `ExecutionTimeoutError` and reports `execution.failed` with that error type, marked retryable. The control plane records the Execution as `timed_out` and applies the normal retry policy. Timeouts are validated between 1 ms and 2,147,483,647 ms, the largest delay a Node.js timer accepts. Requests without a timeout fall back to 30 seconds.

The timeout and the lease are independent safeguards. The timer needs a live event loop; a dead or frozen process cannot fire it, so lease expiry remains the final protection.

## Alternatives

### Deadline enforced by the control plane

Rejected as the primary mechanism because the control plane can only mark state; it cannot stop the handler, and its view of the start time is subject to message delay. It would duplicate the lease reaper.

### Hard termination with worker threads or child processes

Rejected for now because it changes the handler execution model and its cost. The cooperative signal reuses the cancellation path.

## Consequences and trade-offs

- A cooperative handler stops at its deadline and the attempt is recorded distinctly from an ordinary failure.
- A handler that ignores the signal keeps running after the attempt is reported as timed out, so a retry can overlap with it. Handlers still need idempotency or fencing.
- A timeout consumes one attempt.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 014: Execution Leases](014-execution-leases.md)
- [ADR 018: Cooperative Cancellation](018-cooperative-cancellation.md)
