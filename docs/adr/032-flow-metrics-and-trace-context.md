# ADR 032: Flow Metrics and Trace Context Propagation

## Status

Accepted

Amended by [ADR 040](040-finished-execution-metrics-by-cause.md): the finished-executions counter is labelled by project, queue and cause, and also counts executions no worker reported.

## Context

ADR 025 gave the control plane gauges read from PostgreSQL at scrape time. They answer "what is waiting now" and cannot answer "how much finished in the last five minutes" or "how long does work take", because a state table has no rate and no distribution.

A Job also had no link to the request that created it. A caller with distributed tracing lost the trace at the API and could not continue it in the handler.

## Decision

### Flow metrics

The control plane keeps four in-process instruments next to the gauges:

- `runner_executions_finished_total{status}`: Executions finished by a worker report.
- `runner_execution_duration_seconds{status}`: accepted start to worker report.
- `runner_execution_start_delay_seconds`: dispatch to the start the worker reported. It includes broker transit, the time the request waited for a free worker and the start handshake.
- `runner_start_decision_duration_seconds{decision}`: time the control plane takes to process a start request and publish its answer. This is the control plane's share of the handshake latency.

The terminal handlers return what they applied, and the consumer records it only after the Inbox transaction commits, so a rolled-back or duplicate report is not counted.

### Trace context

`POST .../jobs` reads the W3C `traceparent` header. A well-formed value is stored with the Job, sent in `execution.requested` and handed to the handler as `context.traceparent`. A malformed header is ignored, as the specification asks. The header does not take part in the idempotency hash.

The platform propagates the context and emits no spans of its own.

`execution.requested` gained an optional field in a strict schema, so the protocol revision is now 2. A worker built against revision 1 rejects a request that carries `traceparent`; requests without it are unchanged.

## Alternatives

### Derive rates from the tables

Counting rows finished in a window works until retention deletes them, costs a query per scrape and still gives no latency distribution.

### Adopt OpenTelemetry in the control plane and the SDK

It would produce spans for dispatch, handshake and execution. It is also a dependency in every worker process and a collector to operate. Propagating the header gives callers the join key now and leaves room for spans later.

### Per-queue labels on the flow metrics

Rejected for now. Project and queue multiply the series of every histogram bucket, and the handlers would need a queue lookup to label a report. The backlog gauge already carries both labels.

### A dedicated column for the trace context

The value is read in one place, when the request is built. Keeping it with the Job options avoids a migration and a wider row for something most Jobs do not have.

## Consequences and trade-offs

- Counters and histograms live in the process. They reset on restart and each control plane instance reports its own; aggregate with `sum` in Prometheus.
- Executions that end without a worker report are not in the flow metrics: leases the reaper abandons and requests failed from a dead letter. They are visible in Job state and events.
- Start delay and duration mix two clocks, the control plane's and the worker's. Negative intervals from clock skew are dropped, small skews distort the lower buckets.
- A retry of a traced Job carries the same `traceparent`, so every attempt joins the same trace.
- Upgrade order matters once callers send `traceparent`: workers first, then the control plane.

## Related

- [ADR 025: State-Derived Observability](025-state-derived-observability.md)
- [ADR 026: Start Handshake](026-start-handshake.md)
- [ADR 029: One Work Queue per Project Queue](029-shared-work-queues.md)
