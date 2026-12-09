# ADR 036: Wake Dispatch and the Outbox with PostgreSQL NOTIFY

## Status

Accepted

## Context

A freed concurrency slot reached the next job through two polling loops in series. The dispatch scheduler ran once a second and wrote the dispatch to the outbox; the outbox publisher ran once a second and sent it to RabbitMQ. A slot therefore turned over roughly every two seconds, and a load run measured about one second between dispatch and start at the median, with throughput capped near 10 jobs per second regardless of how fast handlers were.

Shortening the intervals would cut the delay at the cost of constant queries against an idle database, multiplied by every control plane instance.

## Decision

Rows that create work announce it, and the loops keep polling only as a safety net.

- Migration 042 adds two channels. `runner_outbox_pending` fires once per statement that inserts into the outbox. `runner_dispatch_capacity` fires when a job leaves a slot-holding status (queued, running, cancelling) and when a queue's `enabled` or `concurrency` changes.
- `PostgresNotificationListener` holds one dedicated `pg.Client` per control plane and runs `LISTEN` on both channels. It reconnects after a drop and, after every connect, wakes every handler once, since notifications sent while it was away are lost.
- `OutboxPublisher.wake()` and `SchedulerCoordinator.wake()` run a pass right away. A wake that arrives during a pass sets a flag, and the pass runs again when it finishes, so a notification is never dropped and passes never overlap.
- The one-second polling stays. Notifications are an optimisation; correctness does not depend on them.

NOTIFY is delivered only when the writing transaction commits, so a woken pass always sees the row that caused it.

## Alternatives

### Shorter poll intervals

Simple, but the cost is paid all the time, and halving the interval only halves the delay.

### Wake in process after each write

Only works when the write and the loop live in the same process. A job finished through one control plane would not wake the dispatcher of another, and the call sites would have to remember to do it.

### Logical replication or a change-data-capture stream

Far more machinery than two triggers for the same signal.

## Consequences

- Each control plane holds one extra PostgreSQL connection outside the pool.
- A job finishing in one instance wakes dispatch in all of them; every instance runs a pass and `SKIP LOCKED` keeps them apart. With many instances this is a burst of cheap, mostly empty passes.
- On the GitHub-hosted runner the load suite went from 10 to between 53.5 and 61.8 jobs per second across three runs, and the median dispatch-to-start delay fell from about one second to under 200 ms. A workstation busy with other containers gave between 21 and 47 jobs per second.
- An integration test checks that each trigger fires on the right change and stays silent on others.

## Related

- [ADR 013: Transactional Outbox](013-transactional-outbox.md)
- [ADR 017: Scheduled Jobs and Scheduler Polling](017-scheduled-jobs-and-scheduler-polling.md)
- [ADR 021: Queue Concurrency Limit](021-queue-concurrency-limit.md)
