# ADR 018: Cooperative Cancellation

## Status

Accepted

## Context

Operators need to cancel a Job. Before dispatch this is a state change in PostgreSQL. After a worker has started the handler, the control plane cannot stop arbitrary user code running in another process, and a terminal report can race with the cancellation request.

## Decision

Cancel in two modes behind `POST /api/v1/projects/:projectId/jobs/:jobId/cancel`.

- `pending` and `scheduled` Jobs move to `cancelled` in one conditional update, so a concurrent dispatcher either wins or sees the cancelled row.
- A `running` Job moves to `cancelling`, and an `execution.cancel.requested` message is written to the Outbox in the same transaction. It is routed to a queue owned by the worker that runs the Execution. The worker aborts the handler's `AbortSignal`; a cooperative handler stops and the worker reports `execution.cancelled`, which closes the Execution and the Job as `cancelled`.

Whichever terminal event is persisted first wins. A Job in `cancelling` can still end as `succeeded`, `retrying` or `dead` if that report arrives first, and a later conflicting report is recorded as an `EXECUTION_TERMINAL_CONFLICT` Job event instead of rewriting state. If the lease of a `cancelling` Execution expires, the Job is closed as `cancelled` without a retry. Repeating the request is idempotent.

`queued` Jobs are not cancellable: the request is already in the broker and no worker owns it yet.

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
- A `queued` Job must start before it can be cancelled.
- Conflicting outcomes are auditable through Job events.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 012: At-Least-Once Delivery](012-at-least-once-delivery.md)
- [ADR 014: Execution Leases](014-execution-leases.md)
