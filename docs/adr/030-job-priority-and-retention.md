# ADR 030: Job Priority and Job Retention

## Status

Accepted

## Context

Two properties of Jobs were fixed by omission.

Pending Jobs of a queue were released strictly in submission order. A caller with one urgent Job behind ten thousand routine ones could only create a second queue.

Jobs and Executions were never deleted. ADR 024 trimmed the tables around them and left their growth as an open decision.

## Decision

### Priority

A Job accepts `options.priority`, an integer from -100 to 100, default 0. Among the `pending` Jobs of one queue the highest priority is released first, and submission order breaks ties. The value lives in the Job options; a generated column exposes it to the dispatch queries and a partial index on pending Jobs supports the ordering.

The rule that defers a new submission when other Jobs wait now compares priority first: a Job is behind every pending Job with a higher priority, and behind older ones of its own priority.

Priority does not reach across queues, does not preempt running work and does not reorder retries or scheduled Jobs, which are driven by their due time.

### Retention

Jobs gain `finished_at`, set when they reach `succeeded`, `failed`, `dead` or `cancelled`. When `JOB_RETENTION_DAYS` is greater than zero, the Retention Sweeper deletes Jobs finished before that cutoff together with their Executions, events and idempotency keys, in one statement per batch. The default is `0`: nothing is deleted, as before.

The sweeper now takes a retention window per target, so operational tables and Jobs can use different ones.

## Alternatives

### A numeric column written by the application

Rejected because it stores the priority twice. The generated column cannot drift from the options the API returns.

### Named priority classes

`low`, `normal`, `high` read better and age worse: the first request for a level between two of them breaks the enum. An integer range leaves that to the caller.

### Weighted fairness or aging

A low-priority Job can starve while higher ones keep arriving. Aging would prevent that at the cost of an ordering nobody can predict from the inputs. Left out until starvation is observed.

### Archive instead of delete

Moving finished Jobs to cold storage keeps history and needs a second store and a reader for it. The lab has neither; operators who need history keep the default.

## Consequences and trade-offs

- Starvation is possible by design and is the caller's to manage.
- An idempotency key is forgotten with its Job. The same key submitted after the retention window creates a new Job.
- Deleting a Job removes the only durable record of its result. `JOB_RETENTION_DAYS` should exceed any period in which a caller may still ask for it.
- `finished_at` of Jobs that were already terminal is backfilled from their last event, or from `created_at` when events were already trimmed.
- Adding the generated column rewrites the Jobs table once, during the migration.

## Related

- [ADR 021: Queue Concurrency Limit](021-queue-concurrency-limit.md)
- [ADR 024: Operational Data Retention](024-operational-data-retention.md)
