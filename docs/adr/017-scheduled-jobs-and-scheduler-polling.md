# ADR 017: Scheduled Jobs and Scheduler Polling

## Status

Accepted

Polling remains the safety net. Since [ADR 036](036-postgres-notify-wake-ups.md), PostgreSQL NOTIFY wakes the dispatch scheduler and the outbox publisher as soon as work appears.

## Context

Callers can submit a Job with a future `scheduledAt`. The Job must survive restarts, must not reach a worker early, and must be dispatched exactly once even when several control plane instances run. The same mechanism is also needed for Jobs that stay `pending` because their queue is paused or at its concurrency limit.

## Decision

Persist a future Job as `scheduled` and let a Scheduler Coordinator inside the control plane promote and dispatch it.

The coordinator polls PostgreSQL every second. Each dispatch runs in its own transaction: it claims one due row with `FOR NO KEY UPDATE SKIP LOCKED` (originally `FOR UPDATE`; see [ADR 035](035-claim-rows-with-for-no-key-update.md)), locks the queue row, and writes the Job transition, the Execution, the Job event and the Outbox row together. A cycle processes at most 100 Jobs and never overlaps with the previous cycle. The coordinator alternates between the pending backlog and due scheduled Jobs so neither class starves the other.

Partial indexes cover both scans: `(scheduled_at, id) WHERE status = 'scheduled'` and `(queue_id, created_at, id) WHERE status = 'pending'`. `scheduledAt` is part of the idempotency request hash, so reusing a key with a different schedule is a conflict.

## Alternatives

### RabbitMQ delayed delivery (TTL plus dead-letter exchange, or the delayed-message plugin)

Rejected because the broker would own the schedule. A scheduled Job could not be cancelled or inspected through PostgreSQL, and the delayed-message plugin keeps its state on a single node.

### In-process timers

Rejected because timers are lost on restart and cannot be coordinated across instances.

### Database-side scheduling (`pg_cron`)

Rejected because dispatch needs the domain transition and Outbox write that already live in application code.

## Consequences and trade-offs

- Scheduled Jobs are durable, cancellable and visible as ordinary rows.
- Several coordinators can run concurrently without duplicate dispatch.
- Dispatch can lag the scheduled time by up to the polling interval, plus backlog.
- Throughput of the pending and scheduled path is bounded by one transaction per Job and 100 Jobs per cycle.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 013: Transactional Outbox](013-transactional-outbox.md)
- [ADR 021: Queue Concurrency Limit](021-queue-concurrency-limit.md)
