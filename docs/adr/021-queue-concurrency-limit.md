# ADR 021: Queue Concurrency Limit

## Status

Accepted

## Context

Queues have stored a `concurrency` value since Milestone 1, but nothing applied it. Every submitted Job was dispatched immediately and a worker ran every delivery it received, so one busy queue could exhaust workers and downstream systems.

## Decision

Enforce `concurrency` in the control plane as a limit on Jobs that hold a slot: `queued`, `running` and `cancelling`.

Every dispatch path already locks the queue row. Under that lock it counts slot-holding Jobs and dispatches only when the count is below the limit, which makes the check race-free across control plane instances.

- Submission leaves the Job `pending` when the queue is full. It also defers when older `pending` Jobs exist, so freed slots are granted in submission order instead of to whoever submits next. [ADR 030](030-job-priority-and-retention.md) puts priority ahead of submission order.
- The scheduler picks the oldest pending Job among active queues that have a free slot, so a saturated queue does not block others. A due scheduled Job in a full queue is promoted to `pending`.
- The retry coordinator skips due retries of full queues. A `retrying` Job does not hold a slot while it waits.

Workers gain an optional local `concurrency`. It bounds handlers running in one process and sets the consumer prefetch, so at most that many extra deliveries wait unacknowledged.

## Alternatives

### Consumer prefetch only

Rejected as the limit because it is per consumer: N workers multiply it by N, and the runtime acknowledges a delivery before the handler runs, so prefetch alone bounds nothing.

### A counter column on the queue

Rejected because every transition that frees a slot (success, failure, timeout, lease expiry, cancellation) would have to maintain it. A drifted counter blocks a queue permanently; counting rows cannot drift.

### A dedicated semaphore service or Redis

Rejected because the queue row lock in PostgreSQL already serializes dispatch per queue.

## Consequences and trade-offs

- The limit is global per queue and independent of how many workers consume it.
- Each dispatch adds a count over `(queue_id, status)`, served by the existing composite index.
- A freed slot is filled on the next scheduler or retry cycle, up to one second later. Direct dispatch on submission keeps zero latency while the queue has room and no backlog.
- A slot is held from dispatch, not from start. A lost request is delivered again ([ADR 027](027-dispatch-redelivery.md)), but while no worker serves the queue its slots stay taken until an operator cancels the Jobs ([ADR 018](018-cooperative-cancellation.md)).
- `concurrency` can be changed through `PATCH /api/v1/projects/:projectId/queues/:queueId`. Raising it lets the next dispatch pass use the new slots. Lowering it does not stop work already dispatched: the queue simply dispatches nothing until it is back under the limit.

## Related

- [Architecture overview](../architecture/overview.md)
- [ADR 017: Scheduled Jobs and Scheduler Polling](017-scheduled-jobs-and-scheduler-polling.md)
- [ADR 020: Queue Pause and Remote Worker Drain](020-queue-pause-and-worker-drain.md)
