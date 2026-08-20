# ADR 002: Job Versus Execution

## Status

Accepted

## Context

A `Job` is the durable record of submitted work. It belongs to a project and queue and stores the requested type, payload, submission options, schedule, and job lifecycle. That intent must remain identifiable independently of how it is dispatched or run.

Milestone 2 adds a persisted `Execution` for the work that is dispatched. An execution references one job and records its attempt number, execution status, worker, timestamps, result, or error. Dispatch creates an execution, moves it from `created` to `dispatched`, and emits `execution.requested`. Worker events then move the execution and its job through their respective lifecycles.

The current implementation permits exactly one execution attempt per job: `attempt` is fixed at `1` and is unique with the job ID. The separate model therefore establishes the boundary now without representing retry history that does not yet exist.

## Decision

Keep `Job` as the durable intent and lifecycle record submitted by the caller. Model each dispatched attempt as a separate durable `Execution` linked to that job.

`Job` keeps the request-level facts and its current lifecycle. `Execution` keeps the facts of the attempt: dispatch, worker start, completion, result, or failure. In Milestone 2, the job status is updated from the one execution's events; it is not a substitute for the execution record.

## Alternatives

### One Job record for both intent and execution

This keeps the schema smaller, but combines stable request data with mutable attempt data. It would overwrite or ambiguously extend execution facts when more than one attempt is needed.

### Execution as the only work record

This makes an execution carry the original request as well as operational facts. It weakens the durable identity of submitted work and makes job-level API, scheduling, and idempotency semantics depend on an attempt record.

### Embedded execution history on Job

Storing attempts as a collection in the job row avoids a table, but makes attempt lifecycle, lookup, and future indexing less explicit than a dedicated record.

## Trade-offs

The decision adds a second lifecycle and requires the control plane to coordinate job and execution updates from broker events. It makes the current state clearer and leaves a direct place for later attempts, but it does not by itself provide recovery guarantees.

Milestone 2 has no retry attempts, leases, heartbeats, transactional outbox, or DLQ recovery flow. A worker can acknowledge after publishing `execution.started` and then stop before publishing a terminal event, leaving the execution running. Those limitations are intentionally recorded rather than hidden by the model.

## Related

- [Architecture overview](../architecture/overview.md)
- [ADR 001: Modular monolith control plane](001-modular-monolith-control-plane.md)
- [ADR 003: RabbitMQ execution broker](003-rabbitmq-execution-broker.md)
- [ADR 004: Worker runtime abstraction](004-worker-runtime-abstraction.md)
