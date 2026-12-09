# ADR 035: Claim Rows with FOR NO KEY UPDATE

## Status

Accepted

## Context

The dispatch scheduler, the retry coordinator, the lease reaper and the stale-dispatch redelivery claim Jobs and Executions with `SKIP LOCKED`, so two control planes never take the same row. They used `FOR UPDATE`.

Jobs and Executions have child tables: `job_events`, `executions` and `idempotency_keys` reference them. PostgreSQL checks a foreign key by taking `FOR KEY SHARE` on the parent row, and `FOR UPDATE` conflicts with `FOR KEY SHARE`. Any transaction that was recording an event for a Job therefore made that Job invisible to every claim until it committed.

The failure suite caught it as a flaky test. A replacement worker rejected a stale start request and the control plane recorded `EXECUTION_START_REJECTED` for the Job. In that window, the retry coordinator skipped the due retry and returned zero. Production would have hit the same thing at random under load: a retry or a lease recovery postponed by one poll interval, and dispatch passes that came back short.

## Decision

Claims on Jobs, Executions and Queues use `FOR NO KEY UPDATE`, with `SKIP LOCKED` where the claim competes with other control planes. Plain locks taken inside a transaction (the `forUpdate` option of the repositories) use `FOR NO KEY UPDATE` too.

`FOR NO KEY UPDATE` still conflicts with itself, so two claimers still exclude each other. It does not conflict with `FOR KEY SHARE`, so an insert into a child table no longer hides the parent.

`FOR UPDATE` stays where the row is deleted (the retention selections) and on tables nothing references (Outbox, Inbox, dead letters, Job events). A delete must conflict with foreign-key checks.

Any new claim on a table that has foreign-key children follows the same rule.

## Alternatives

### Keep `FOR UPDATE` and accept the delay

The claim is retried on the next pass, so nothing is lost. But the delay grows with write traffic on the child tables, which is exactly when it hurts, and it makes the failure suite flaky.

### Drop the foreign keys from the child tables

That would remove the lock, and the integrity checks with it. A lock mode that fits the access pattern is cheaper than an orphaned event.

## Consequences

- Two regression tests hold a transaction that inserts a Job event and check that the retry coordinator and the lease reaper still claim the row.
- `FOR NO KEY UPDATE` does not allow changing the primary key of a locked row. No claim does that.

## Related

- [ADR 013: Transactional Outbox](013-transactional-outbox.md)
- [ADR 017: Scheduled Jobs and Scheduler Polling](017-scheduled-jobs-and-scheduler-polling.md)
- [ADR 034: Single Composition Root](034-single-composition-root.md)
