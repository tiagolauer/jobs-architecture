# Execution Semantics

This document records the reliability guarantees implemented through Milestone 4 and the operations hardening that followed it. PostgreSQL is the system of record, RabbitMQ is the execution transport, and delivery is at least once.

> **Attention:** A handler can execute more than once. Handlers that create external side effects must be idempotent. Fencing tokens can help an external system reject stale attempts, but the platform cannot enforce fencing outside its own state.

## Current guarantees

| Concern | Current behavior |
| --- | --- |
| Job persistence | Yes. PostgreSQL persists the Job lifecycle, retry time, and reliability history. |
| Execution persistence | Yes. Every attempt is a distinct persisted Execution with status, worker, lease, fencing token, timestamps, result, or error. |
| Transactional dispatch | Yes. Job state, Execution, Job event, and Outbox event are committed atomically. |
| Broker outage recovery | Yes. Pending Outbox rows remain unpublished and are retried; control plane and worker subscriptions are restored after RabbitMQ returns. |
| Control plane restart recovery | Yes. Outbox, retry, lease, inbox, Job, and Execution state are rebuilt from PostgreSQL. |
| Worker crash detection | Yes. Heartbeat-renewed leases expire and the reaper marks the Execution `ABANDONED`. |
| Automatic retry | Yes. Retryable failures and abandoned Executions follow queue policy until success or `DEAD`. |
| Backoff | Yes. Fixed and exponential strategies are supported, with a 300-second maximum delay. Each delay is shortened by up to 20% of random jitter. |
| Scheduled dispatch | Yes. A Job with a future `scheduledAt` is persisted as `scheduled` and dispatched once after it becomes due, within the scheduler polling interval. |
| Concurrency limit | Yes. At most `concurrency` Jobs of a queue are `queued`, `running` or `cancelling` at once; the rest wait as `pending` and are released by priority, then in submission order. |
| Pause and resume | Yes. A paused queue accepts submissions and dispatches nothing new; resume drains the backlog through the scheduler. |
| Execution timeout | Cooperative. The worker aborts the handler's signal at the deadline and reports `TIMED_OUT`; lease expiry covers a worker that cannot run its timer. |
| Start admission | Yes. A worker runs a handler only after the control plane accepts its `execution.started`. Starts for cancelled, finished or foreign Executions, and starts from a registered worker on another protocol revision, are rejected and never reach the handler. |
| Message authentication | Opt-in per project. Once a project has a worker key, the control plane rejects unsigned worker messages, and a worker given the key rejects unsigned control plane messages. Both kinds of rejection are dead-lettered as `unauthenticated`. |
| Lost dispatch recovery | Yes. A `dispatched` Execution that no worker starts is requested again every `DISPATCH_REDELIVERY_SECONDS`, without consuming an attempt. |
| Cancellation | Immediate for `pending`, `scheduled`, `retrying` and `queued` Jobs. Cooperative for a running Job. |
| Lease | Yes. A running Execution has a renewable lease, 30 seconds by default. |
| Heartbeat | Yes. Ready and draining workers report active Executions every 10 seconds by default; worker status becomes offline after 30 seconds without a heartbeat. |
| Fencing tokens | Yes. Attempts expose monotonically increasing tokens within a Job. Enforcement in external systems is optional. |
| Duplicate message tolerance | Yes for platform state. Inbox deduplication handles repeated message IDs inside the retention window, and equivalent terminal events are idempotent. Duplicate handler execution remains possible. |
| Rejected message retention | Yes. A delivery a consumer rejects as invalid or permanent is copied to `runner.dead-letter` with its reason before it is acknowledged. Transient consumer errors are requeued after a one-second pause. The control plane moves the copies into PostgreSQL. |
| Exactly-once execution | No. The platform uses at-least-once delivery. |

## Lifecycle and recovery

```text
Job persisted
    |
    v
Execution + Outbox committed
    |
    v
RabbitMQ -> Worker -> started -> accepted -> ACK
                         |          (rejected -> ACK, request dropped)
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

A slot is taken at dispatch and released when the Job leaves `queued`, `running` or `cancelling`. A Job waiting for a retry does not hold a slot. A freed slot is filled as soon as the change commits: a trigger sends `NOTIFY`, and the Scheduler Coordinator runs a pass ([ADR 036](../adr/036-postgres-notify-wake-ups.md)). If the notification is lost, for example while the listening connection reconnects, the one-second poll fills the slot instead.

## Duplicate handling

- The Inbox records each consumed integration `messageId` in the same transaction as its state changes. Redelivery with the same ID becomes a no-op.
- Two equivalent terminal messages with different IDs leave the existing terminal result unchanged.
- A conflicting terminal event is rejected instead of changing an already terminal Execution.
- A duplicate `execution.requested` does not start a second handler for the same Execution. A worker drops a copy of an Execution it already holds, and the control plane rejects a start for an Execution that is running elsewhere or already finished.
- A handler can still run more than once for the same Job: a retry after a lease expiry creates a new Execution that may overlap the old handler.

## Remaining failure windows

### Broker confirm -> Outbox update

RabbitMQ can confirm a publish and the process or database transaction can fail before `published_at` is committed. The Outbox row remains pending and can publish the request again. This is an intentional at-least-once trade-off.

### Start requested -> no answer

The worker publishes `execution.started` and waits for `execution.start.decided` with the request unacknowledged. While the control plane is down no handler starts; the worker repeats the start every five seconds and proceeds when it is answered. If the worker stops first, the broker redelivers the request to another worker. If the control plane accepted the start but the worker died before reading the answer, the Execution is `RUNNING` with nobody running it, and lease expiry recovers it.

### Worker ACK -> crash

Once its start is accepted, the worker acknowledges the request and executes the handler. If it crashes, the lease eventually expires and the Execution becomes `ABANDONED`; retry policy can create a replacement attempt. Recovery is automatic, but completion waits for lease expiry and the replacement can overlap with an old handler that is still running but unable to heartbeat.

### Local timeout -> lease expiry

The worker's local timeout and the control plane lease are independent safeguards. A local timeout requires the worker event loop and runtime to execute its timer, signal cooperative abort through `AbortSignal`, and report the Execution as `TIMED_OUT`. It cannot force-stop the handler, event loop, or process, and a handler that ignores the signal can continue external side effects. A dead or completely stalled process cannot run the timer, heartbeat, or report, so passing the local deadline alone leaves the persisted Execution `RUNNING`. Missing heartbeats then let the lease expire, and the Lease Reaper is the final protection: it marks the old Execution `ABANDONED` and applies the retry policy.

### Handler side effect -> terminal report

If RabbitMQ is temporarily unavailable after the handler finishes, the running worker keeps the Execution active, continues heartbeats, and retries the same terminal report with local backoff. This pending report exists only in worker memory. If the process dies after applying the side effect and before reporting it, lease recovery can execute the handler again.

### Dispatched but never started

A request can be lost: the exchange drops it when no worker has bound the queue yet, a worker dead-letters it because it cannot parse it, or the broker loses the queue. The Execution stays `DISPATCHED` with no lease, so the reaper does not see it.

The control plane requests such an Execution again once per `DISPATCH_REDELIVERY_SECONDS` and records `EXECUTION_REDELIVERED` in the Job history. Requests expire in the broker after the same interval, so copies do not pile up. The Job stays `queued`, keeps its slot and does not consume an attempt.

What is not automatic: while no worker serves the queue, its Jobs wait and their slots stay taken. The operator cancels the Jobs or starts workers. A request that a worker cannot parse does not wait: when its dead letter reaches the control plane, the Execution fails with `UndeliverableExecutionError` and the Job becomes `DEAD`.

### Cancelled request still in the broker

Cancelling a `queued` Job does not remove its request from RabbitMQ. When a worker receives it and asks to start, the control plane rejects the start, the worker drops the request and the handler never runs. The Execution stays `CANCELLED` with no worker and no start time, and the Job history gains an `EXECUTION_START_REJECTED` event naming the worker that asked.

### Dead-letter copy -> acknowledgement

A rejected delivery is published to `runner.dead-letter` and acknowledged afterwards. A crash between the two leaves a copy in the dead-letter queue and redelivers the original, which is then rejected and copied again. The control plane consumes that queue, stores each message in `dead_letters` and acknowledges it after the commit, so the same crash window can store a message twice.

### Inbox retention

Inbox rows are deleted after the retention window. A message redelivered later than that is processed as new. Terminal handlers are idempotent for equivalent events and record a conflict for different ones, so persisted state is preserved.

### Lease expiry and fencing

Heartbeat renewal requires the current worker ID, lease ID, and fencing token. A stale worker cannot renew an old lease, but it may still reach external systems. Those systems must validate the fencing token or use their own idempotency mechanism; the platform provides the token but cannot enforce it universally.

### PostgreSQL unavailable

While the database refuses connections, the API answers `500` and every consumer fails before it changes anything. Worker reports are requeued after the one-second pause and stay in RabbitMQ, so nothing a worker finished is lost. When the database returns, the reports are applied through the Inbox as usual. The failure suite covers a report that arrives during the outage: it is applied once and the handler does not run again.

The lease does not stop while the database is down. Heartbeats cannot renew it, and an outage longer than the lease lets the reaper abandon the Execution once it can run again, possibly before the late report is processed. The Job is then retried and the first report becomes a terminal conflict. This is the at-least-once window, not a new one. The failure suite reproduces it: the first attempt ends `ABANDONED`, the handler runs a second time under a higher fencing token, and the late report does not overwrite the second attempt's result.

A restart of the database process behaves like a short outage. The suite restarts the PostgreSQL container while a report is in flight; the control plane reconnects, applies the report once and answers readiness again.

The connection pool reports a lost connection as a warning, whether it was idle in the pool or checked out by a transaction that was between queries, such as the Outbox publisher waiting for a broker confirm. The transaction fails, the pool replaces the connection, and the process keeps serving. Before both cases were handled, the same event ended the process.

### More than one control plane

Several control planes can share one database and broker. Dispatch, retry and lease recovery claim rows with `FOR NO KEY UPDATE SKIP LOCKED`, so a concurrent insert into a child table does not hide them ([ADR 035](../adr/035-claim-rows-with-for-no-key-update.md)), and the Outbox with `FOR UPDATE SKIP LOCKED`. Consumers compete on the same queues, and the Inbox absorbs a report delivered to two of them. The failure suite runs two instances against 40 Jobs and checks that each Job has one Execution and one handler run. In-process metrics are per instance.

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
- [ADR 028: Dead-Letter Intake](../adr/028-dead-letter-intake.md)
- [ADR 029: One Work Queue per Project Queue](../adr/029-shared-work-queues.md)
- [ADR 024: Operational Data Retention](../adr/024-operational-data-retention.md)
- [ADR 026: Start Handshake Before the Handler Runs](../adr/026-start-handshake.md)
- [ADR 027: Redelivery of Dispatched Executions](../adr/027-dispatch-redelivery.md)
- [ADR 036: Wake Dispatch and the Outbox with PostgreSQL NOTIFY](../adr/036-postgres-notify-wake-ups.md)
- [ADR 038: Dead-Letter Filters and Replay](../adr/038-dead-letter-filters-and-replay.md)
- [ADR 039: Two-Way Signatures, Master Secret Rotation and Protocol Revision Refusal](../adr/039-two-way-signatures-and-protocol-revision-refusal.md)
