# ADR 020: Queue Pause and Remote Worker Drain

## Status

Accepted

## Context

Operators need two controls during incidents and deploys: stop feeding a queue without losing submissions, and take a worker out of rotation without interrupting what it is running.

## Decision

### Pause and resume

A queue is `ACTIVE` or `PAUSED`. Every dispatch path (submission, scheduler, retry coordinator) locks the queue row and checks the status inside its transaction. While paused, submissions are accepted and stay `pending`, due retries stay `retrying`, and scheduled Jobs stay `scheduled`. Executions already dispatched are not recalled.

Resume only flips the status. It does not dispatch inline; the Scheduler Coordinator drains the backlog in its bounded transactions.

### Drain

`POST /api/v1/projects/:projectId/workers/:workerId/drain` publishes `worker.drain.requested` to a queue owned by that worker and answers `202`. The worker stops consuming, lets active handlers finish within its grace period while heartbeats continue, then stops. `SIGTERM` triggers the same path locally.

## Alternatives

### Reject submissions while paused

Rejected because callers would need their own retry and ordering logic for an operational pause.

### Dispatch the backlog inside the resume request

Rejected because a large backlog would turn one HTTP request into an unbounded transaction and race with the scheduler.

### Persist drain intent in PostgreSQL

Rejected for now because a drain targets one live process. A worker that is offline has nothing to drain, and a restarted worker gets a new identity.

## Consequences and trade-offs

- Pause is safe to use at any time and loses nothing; work already in the broker still runs.
- After resume, dispatch waits for the next scheduler cycle.
- Drain is best effort: if the worker is unreachable the message is dropped and the API still answers `202`.
- Drain does not prevent the process supervisor from starting a replacement.

## Related

- [Architecture overview](../architecture/overview.md)
- [ADR 017: Scheduled Jobs and Scheduler Polling](017-scheduled-jobs-and-scheduler-polling.md)
- [ADR 021: Queue Concurrency Limit](021-queue-concurrency-limit.md)
