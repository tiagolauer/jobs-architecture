# ADR 031: Recurring Schedules

## Status

Accepted

Amended by [ADR 037](037-schedule-time-zones-edits-and-overlap.md): schedules now take a time zone, can be edited in place and can skip a tick while the previous job runs.

## Context

A Job could be delayed with `scheduledAt`, once. Anything periodic needed an external cron that called the API, which is one more deployable to keep alive and a second place where the schedule lives.

## Decision

A project can define Schedules: a name, a queue, a five-field cron expression evaluated in UTC, and the type, payload and options of the Job to create. The API creates, lists, reads, pauses, resumes and deletes them.

Each Schedule stores `next_run_at`. A coordinator in the control plane polls every five seconds for enabled Schedules that are due and, for each one:

1. creates a `pending` Job through the idempotent path, with the key `schedule:{scheduleId}:{next_run_at}`;
2. moves `next_run_at` to the first occurrence after the current time, with an update that only applies if `next_run_at` is still the value it read.

The Job then follows the normal dispatch path, including the queue concurrency limit and pause.

The cron parser is part of the domain: `*`, lists, ranges and steps over minute, hour, day of month, month and day of week, with 7 accepted as Sunday and the usual rule that day of month and day of week are alternatives when both are restricted. An expression that never occurs is rejected on creation.

## Alternatives

### Lock due Schedules with `FOR UPDATE SKIP LOCKED`

The other coordinators claim rows this way. Here the idempotency key already makes a double fire harmless, and the conditional update makes a double advance a no-op, so two control planes can race without a lock held across the Job insert.

### Catch up every missed run

After an outage of an hour, a five-minute Schedule would create twelve Jobs at once. Rejected: the coordinator creates one Job for the overdue run and continues from the present. Callers that need every period can derive it in the handler.

### A cron library

It would add time zones and named months for one dependency. The expression subset needed here is small, pure and covered by tests; time zones stay out until someone needs local-time schedules and accepts the daylight-saving rules that come with them.

### Edit a Schedule in place

Left out. Changing the cron or the payload is delete and create, which keeps the idempotency key of a run tied to one definition.

## Consequences and trade-offs

- A run starts up to five seconds late, plus the dispatch poll.
- Overlap is not prevented: if a Job outlives its period, the next one is created anyway. A queue with `concurrency: 1` serializes them.
- A paused queue or a full one accumulates one pending Job per period.
- Schedules run in UTC only.
- A crash between creating the Job and advancing the Schedule repeats the step; the key turns the second insert into a no-op.
- Caller idempotency keys that start with `schedule:` share a namespace with these.

## Related

- [ADR 017: Scheduled Jobs and Scheduler Polling](017-scheduled-jobs-and-scheduler-polling.md)
- [ADR 021: Queue Concurrency Limit](021-queue-concurrency-limit.md)
- [ADR 030: Job Priority and Job Retention](030-job-priority-and-retention.md)
