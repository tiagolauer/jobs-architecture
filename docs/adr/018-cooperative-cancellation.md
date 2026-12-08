# ADR 018: Cooperative Cancellation

## Status

Accepted

## Context

Operators need to cancel a Job. Before dispatch this is a state change in PostgreSQL. After a worker has started the handler, the control plane cannot stop arbitrary user code running in another process, and a terminal report can race with the cancellation request.

## Decision

Cancel in three modes behind `POST /api/v1/projects/:projectId/jobs/:jobId/cancel`.

- `pending` and `scheduled` Jobs move to `cancelled` in one conditional update, so a concurrent dispatcher either wins or sees the cancelled row.
- A `queued` Job moves to `cancelled` together with its `dispatched` Execution, under the Execution row lock. No worker owns the request yet, so nothing is sent. The request may still be in the broker: when a worker later reports `execution.started` for a cancelled Execution, the control plane leaves the state untouched and answers with an `execution.cancel.requested` for that worker, which aborts the run it has just begun.
- A `running` Job moves to `cancelling`, and an `execution.cancel.requested` message is written to the Outbox in the same transaction. It is routed to a queue owned by the worker that runs the Execution. The worker aborts the handler's `AbortSignal`; a cooperative handler stops and the worker reports `execution.cancelled`, which closes the Execution and the Job as `cancelled`.

Whichever terminal event is persisted first wins. A Job in `cancelling` can still end as `succeeded`, `retrying` or `dead` if that report arrives first, and a later conflicting report is recorded as an `EXECUTION_TERMINAL_CONFLICT` Job event instead of rewriting state. If the lease of a `cancelling` Execution expires, the Job is closed as `cancelled` without a retry. Repeating the request is idempotent.

The cancel request decides between the queued and the running mode by the Execution status it reads under the lock, not by the Job status it saw before, so a start that commits first turns the request into a running cancellation.

`retrying` Jobs are not cancellable yet.

## Alternatives

### Forced termination of the handler

Rejected because the runtime shares one process and event loop among handlers; killing it would abandon unrelated Executions. Isolation per handler would be a different worker runtime.

### Cancel only before dispatch

Rejected because long-running Jobs are the ones operators most need to stop.

### Synchronous cancellation over HTTP

Rejected because the control plane has no direct channel to workers and the request would be lost if the broker was down. The Outbox makes it durable.

## Consequences and trade-offs

- Cancellation of running work is a request, not a guarantee. A handler that ignores the signal runs to completion and its result is recorded.
- The cancellation queue is exclusive to a live worker. If the worker is gone, lease expiry closes the Job.
- Cancelling a `queued` Job frees its concurrency slot at once and is the way out when no worker consumes a request.
- A cancelled request is not removed from the broker. A worker that receives it publishes `execution.started` and begins the handler before the cancel request reaches it, so a handler that ignores its signal runs to completion; its report is recorded as a terminal conflict and the Job stays `cancelled`.
- Conflicting outcomes are auditable through Job events.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 012: At-Least-Once Delivery](012-at-least-once-delivery.md)
- [ADR 014: Execution Leases](014-execution-leases.md)
