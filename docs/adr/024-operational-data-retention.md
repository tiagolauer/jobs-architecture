# ADR 024: Operational Data Retention

## Status

Accepted

## Context

Three tables grow with every Execution and were never trimmed: published Outbox rows, processed Inbox rows and Job events. ADR 013 already recorded that published rows needed a cleanup policy. The Outbox publisher and the Inbox insert both get slower as these tables grow.

## Decision

Run a Retention Sweeper inside the control plane. Once at startup and then hourly it deletes, in batches of 1,000 rows with `FOR UPDATE SKIP LOCKED`:

- Outbox rows published before the cutoff. Unpublished rows are never deleted.
- Inbox rows processed before the cutoff.
- Job events older than the cutoff whose Job is `succeeded`, `failed`, `dead` or `cancelled`. Events of unfinished Jobs are kept regardless of age.

The cutoff is `RETENTION_DAYS` (default 7; `0` disables the sweeper). A sweep deletes at most 100 batches per table. Indexes on `published_at`, `processed_at` and `occurred_at` support the deletes, and a partial index on unpublished Outbox rows supports the publisher scan.

Jobs and Executions are the system of record and are not swept by this window. [ADR 030](030-job-priority-and-retention.md) adds a separate, opt-in window for finished Jobs.

## Alternatives

### Table partitioning by time

Rejected for now because it changes primary keys and migrations for a volume the batch delete handles. It remains the path if delete throughput becomes the bottleneck.

### External scheduled job (`pg_cron` or a cron container)

Rejected because it adds a deployable for one query per table and moves the rule out of the code that owns the tables.

### Delete Outbox rows immediately after publication

Rejected because recent rows are the evidence used to diagnose publication problems.

## Consequences and trade-offs

- The three tables stay proportional to recent traffic.
- Inbox deduplication covers the retention window only. A message redelivered after its row is swept is processed again; terminal handlers are idempotent, so platform state is preserved.
- Reliability history of finished Jobs is lost after the window.
- Job and Execution growth is unbounded unless `JOB_RETENTION_DAYS` is set. See [ADR 030](030-job-priority-and-retention.md).

## Related

- [ADR 010: PostgreSQL System of Record](010-postgresql-system-of-record.md)
- [ADR 012: At-Least-Once Delivery](012-at-least-once-delivery.md)
- [ADR 013: Transactional Outbox](013-transactional-outbox.md)
