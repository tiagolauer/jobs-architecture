# ADR 025: State-Derived Observability

## Status

Accepted

## Context

The control plane had no logs, no metrics and a liveness route that only proved the process was running. Background failures surfaced as Node.js warnings. An operator could not tell whether jobs were backing up, whether the Outbox was reaching the broker, or whether any worker was alive without querying PostgreSQL by hand.

## Decision

Expose three things from the control plane process.

- **Structured logs.** Fastify's logger is enabled at `LOG_LEVEL`. Warnings emitted by the background loops are forwarded to it.
- **Readiness.** `GET /health/ready` checks a PostgreSQL query and the RabbitMQ connection and answers `503` with a per-dependency report when either fails. `GET /health/live` stays dependency-free.
- **Prometheus metrics** at `GET /metrics`: process metrics, an HTTP duration histogram labelled by route template, and gauges read from PostgreSQL at scrape time: unfinished jobs by project, queue and status, pending Outbox events and the age of the oldest, and online workers.

The gauges describe persisted state instead of counting events in memory. They are correct after a restart and identical on every instance. A partial index on unfinished jobs keeps the backlog query proportional to active work, not to history.

## Alternatives

### Counters incremented by each coordinator

Rejected as the first step because counters need instrumentation in every loop, reset on restart and differ per instance, while the questions operators ask first are about current backlog.

### OpenTelemetry tracing

Deferred. Correlation identifiers already travel in every message, so tracing can be added without protocol changes, but it needs a collector to be useful.

### A separate exporter process

Rejected because it would duplicate the database configuration to run three queries.

## Consequences and trade-offs

- Each scrape runs three aggregate queries. The scrape interval should not be shorter than a few seconds.
- If PostgreSQL is unavailable, `/metrics` answers `503` and process metrics are lost with it for that scrape.
- There are no throughput or terminal-outcome counters yet; rates must be derived from gauges or added later.
- Label cardinality grows with projects times queues times six statuses.
- Rates and latencies cannot be read from state. [ADR 032](032-flow-metrics-and-trace-context.md) adds in-process counters and histograms for them.
- The probes are unauthenticated. `/metrics` is open unless `METRICS_TOKEN` is set, in which case it requires that bearer token. The token is separate from the admin token so a scraper never holds administrative access.

## Related

- [Architecture overview](../architecture/overview.md)
- [ADR 010: PostgreSQL System of Record](010-postgresql-system-of-record.md)
- [ADR 013: Transactional Outbox](013-transactional-outbox.md)
