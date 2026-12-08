# Execution Semantics

This document records the reliability guarantees implemented through Milestone 4 and the operations hardening that followed it. PostgreSQL is the system of record, RabbitMQ is the execution transport, and delivery is at least once.

> **Attention:** A handler can execute more than once. Handlers that create external side effects must be idempotent. Fencing tokens can help an external system reject stale attempts, but the platform cannot enforce fencing outside its own state.

## Current guarantees

| Concern | Current behavior |
| --- | --- |
| Job persistence | Yes. PostgreSQL persists the Job lifecycle, retry time, and reliability history. |
| Execution persistence | Yes. Every attempt is a distinct persisted Execution with status, worker, lease, fencing token, timestamps, result, or error. |
| Transactional dispatch | Yes. Job state, Execution, Job event, and Outbox event are committed atomically. |
| Broker outage recovery | Yes. Pending Outbox rows remain unpublished and are retried; control plane subscriptions reconnect after RabbitMQ returns. |
| Control plane restart recovery | Yes. Outbox, retry, lease, inbox, Job, and Execution state are rebuilt from PostgreSQL. |
| Worker crash detection | Yes. Heartbeat-renewed leases expire and the reaper marks the Execution `ABANDONED`. |
| Automatic retry | Yes. Retryable failures and abandoned Executions follow queue policy until success or `DEAD`. |
| Backoff | Yes. Fixed and exponential strategies are supported, with a 300-second maximum delay. Each delay is shortened by up to 20% of random jitter. |
| Scheduled dispatch | Yes. A Job with a future `scheduledAt` is persisted as `scheduled` and dispatched once after it becomes due, within the scheduler polling interval. |
| Concurrency limit | Yes. At most `concurrency` Jobs of a queue are `queued`, `running` or `cancelling` at once; the rest wait as `pending` and are released in submission order. |
| Pause and resume | Yes. A paused queue accepts submissions and dispatches nothing new; resume drains the backlog through the scheduler. |
| Execution timeout | Cooperative. The worker aborts the handler's signal at the deadline and reports `TIMED_OUT`; lease expiry covers a worker that cannot run its timer. |
| Cancellation | Immediate for `pending`, `scheduled` and `queued` Jobs. Cooperative for a running Job. Not available while a Job is `retrying`. |
| Lease | Yes. A running Execution has a renewable lease, 30 seconds by default. |
| Heartbeat | Yes. Ready and draining workers report active Executions every 10 seconds by default; worker status becomes offline after 30 seconds without a heartbeat. |
| Fencing tokens | Yes. Attempts expose monotonically increasing tokens within a Job. Enforcement in external systems is optional. |
| Duplicate message tolerance | Yes for platform state. Inbox deduplication handles repeated message IDs inside the retention window, and equivalent terminal events are idempotent. Duplicate handler execution remains possible. |
| Rejected message retention | Yes. A delivery a consumer rejects as invalid or permanent is copied to `runner.dead-letter` with its reason before it is acknowledged. |
| Exactly-once execution | No. The platform uses at-least-once delivery. |

## Lifecycle and recovery

```text
Job persisted
    |
    v
Execution + Outbox committed
    |
    v
RabbitMQ -> Worker -> started + ACK
                         |
                         v
                  lease + heartbeat
                    /         \
                   v           v
             terminal report  lease expiry
                   |           |
                   v           v
          SUCCEEDED / FAILED  ABANDONED
                               |
                               v
                        RETRYING / DEAD
```

A retry does not reopen the old Execution. The Retry Coordinator creates a new attempt with a new lease and a higher fencing token. PostgreSQL locking and the `(job_id, attempt)` uniqueness constraint prevent concurrent coordinators from creating the same attempt twice.

## Dispatch admission

Every dispatch path locks the queue row and, inside the same transaction, checks that the queue is active and that fewer than `concurrency` of its Jobs hold a slot. A Job that is not admitted stays in PostgreSQL:

| State while waiting | Reason | Released by |
| --- | --- | --- |
| `pending` | Queue paused, queue full, or older pending Jobs ahead of it. | Scheduler Coordinator |
| `scheduled` | `scheduledAt` is in the future, or the queue is paused. | Scheduler Coordinator |
| `retrying` | Backoff has not elapsed, or the queue is paused or full. | Retry Coordinator |

A slot is taken at dispatch and released when the Job leaves `queued`, `running` or `cancelling`. A Job waiting for a retry does not hold a slot. A freed slot is filled on the next coordinator cycle, so admission after a completion can lag by up to one second.

## Duplicate handling

- The Inbox records each consumed integration `messageId` in the same transaction as its state changes. Redelivery with the same ID becomes a no-op.
- Two equivalent terminal messages with different IDs leave the existing terminal result unchanged.
- A conflicting terminal event is rejected instead of changing an already terminal Execution.
- Duplicate `execution.requested` delivery may run the handler more than once. It does not create another Execution record, but it can repeat external side effects.

## Remaining failure windows

### Broker confirm -> Outbox update

RabbitMQ can confirm a publish and the process or database transaction can fail before `published_at` is committed. The Outbox row remains pending and can publish the request again. This is an intentional at-least-once trade-off.

### Worker ACK -> crash

The worker publishes `execution.started`, acknowledges the request, and then executes the handler. If it crashes, the lease eventually expires and the Execution becomes `ABANDONED`; retry policy can create a replacement attempt. Recovery is automatic, but completion waits for lease expiry and the replacement can overlap with an old handler that is still running but unable to heartbeat.

### Local timeout -> lease expiry

The worker's local timeout and the control plane lease are independent safeguards. A local timeout requires the worker event loop and runtime to execute its timer, signal cooperative abort through `AbortSignal`, and report the Execution as `TIMED_OUT`. It cannot force-stop the handler, event loop, or process, and a handler that ignores the signal can continue external side effects. A dead or completely stalled process cannot run the timer, heartbeat, or report, so passing the local deadline alone leaves the persisted Execution `RUNNING`. Missing heartbeats then let the lease expire, and the Lease Reaper is the final protection: it marks the old Execution `ABANDONED` and applies the retry policy.

### Handler side effect -> terminal report

If RabbitMQ is temporarily unavailable after the handler finishes, the running worker keeps the Execution active, continues heartbeats, and retries the same terminal report with local backoff. This pending report exists only in worker memory. If the process dies after applying the side effect and before reporting it, lease recovery can execute the handler again.

### Dispatched but never started

A slot is held from dispatch. If no worker consumes the queue, or a worker dead-letters the request because it cannot parse it, the Execution stays `DISPATCHED`. No lease exists yet, so the reaper does not recover it and its slot stays taken. With a concurrency of one this stops the queue. Nothing detects this automatically. Recovery is an operator action: cancel the Job, which closes the Execution and frees the slot, start a worker for the queue, or republish the request from `runner.dead-letter` after fixing its cause.

### Cancelled request still in the broker

Cancelling a `queued` Job does not remove its request from RabbitMQ. A worker that receives it later reports `execution.started` and begins the handler. The control plane keeps the Execution `CANCELLED` and replies with a cancel request for that worker, so a cooperative handler is aborted shortly after it starts. Side effects performed before the abort are not undone, and a handler that ignores the signal completes; its report is stored as a terminal conflict.

### Dead-letter copy -> acknowledgement

A rejected delivery is published to `runner.dead-letter` and acknowledged afterwards. A crash between the two leaves a copy in the dead-letter queue and redelivers the original, which is then rejected and copied again.

### Inbox retention

Inbox rows are deleted after the retention window. A message redelivered later than that is processed as new. Terminal handlers are idempotent for equivalent events and record a conflict for different ones, so persisted state is preserved.

### Lease expiry and fencing

Heartbeat renewal requires the current worker ID, lease ID, and fencing token. A stale worker cannot renew an old lease, but it may still reach external systems. Those systems must validate the fencing token or use their own idempotency mechanism; the platform provides the token but cannot enforce it universally.

## Related

- [Architecture overview](overview.md)
- [ADR 012: At-Least-Once Delivery](../adr/012-at-least-once-delivery.md)
- [ADR 013: Transactional Outbox](../adr/013-transactional-outbox.md)
- [ADR 014: Execution Leases](../adr/014-execution-leases.md)
- [ADR 015: Retry Policy Owned by the Domain](../adr/015-retry-policy-owned-by-domain.md)
- [ADR 016: Fencing Tokens](../adr/016-fencing-tokens.md)
- [ADR 017: Scheduled Jobs and Scheduler Polling](../adr/017-scheduled-jobs-and-scheduler-polling.md)
- [ADR 018: Cooperative Cancellation](../adr/018-cooperative-cancellation.md)
- [ADR 019: Worker-Enforced Execution Timeouts](../adr/019-worker-enforced-execution-timeouts.md)
- [ADR 021: Queue Concurrency Limit](../adr/021-queue-concurrency-limit.md)
- [ADR 023: Application-Level Dead-Lettering](../adr/023-application-level-dead-lettering.md)
- [ADR 024: Operational Data Retention](../adr/024-operational-data-retention.md)
