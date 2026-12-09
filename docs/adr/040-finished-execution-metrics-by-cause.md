# ADR 040: Count Finished Executions by Project, Queue and Cause

## Status

Accepted

## Context

`runner_executions_finished_total` was labelled only by status and was incremented only when a worker reported a result. Two consequences:

- A noisy project or a failing queue was invisible inside the global rate. Alerting on "this queue fails more than usual" was impossible.
- Executions that ended without a worker report did not exist for the metric. A crashed worker whose lease expired, or a request no worker could read and that was dead-lettered, produced a dead job and no failure in the counter. The outage that most needed an alert was the one the metric missed.

## Decision

`runner_executions_finished_total` is labelled `project_id`, `queue_id`, `status` and `source`.

`source` says who ended the execution:

| Value | Ended by |
| --- | --- |
| `worker_report` | A worker reported success, failure, timeout or cancellation. |
| `lease_expired` | The lease reaper abandoned it after the worker stopped renewing. |
| `undeliverable` | Dead-letter intake failed it because no worker could read the request. |

The three paths build the same `ExecutionOutcome` through `describeExecutionOutcome`. The lease reaper takes an `onExecutionFinished` hook and dead-letter intake returns the outcome, so metrics stay out of both. The composition root wires the hook to the metrics.

## Alternatives

### Label by queue name

Names are what operators read, but they can be reused after a queue is deleted, which would merge two queues' histories. The queue id is stable; `runner_jobs` already carries the name for joining on dashboards.

### Derive the counts from PostgreSQL at scrape time

Exact and restart-proof, but a `COUNT` over executions on every scrape grows with history. The counter is cheap, and the restart reset is the usual Prometheus trade: use `rate()` and `increase()`.

## Consequences

- Cardinality grows with projects × queues × statuses × sources. For a lab with a handful of each this is nothing; a multi-tenant deployment with thousands of queues would need to drop `queue_id` or move to recording rules.
- The counter still lives in the process. Each control plane instance reports what it finished, and the series resets on restart.
- Duration and start-delay histograms keep their old labels. Only the counter answers "how much failed, where and why".

## Related

- [ADR 025: State-Derived Observability](025-state-derived-observability.md)
- [ADR 028: Dead-Letter Intake](028-dead-letter-intake.md)
- [ADR 032: Flow Metrics and Trace Context](032-flow-metrics-and-trace-context.md)
