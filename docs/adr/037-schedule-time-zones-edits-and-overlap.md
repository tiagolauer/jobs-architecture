# ADR 037: Schedule Time Zones, In-Place Edits and Overlap Policy

## Status

Accepted

## Context

[ADR 031](031-recurring-schedules.md) shipped schedules that ran in UTC, could only be changed by deleting and recreating them, and created a new job on every tick even while the previous one was still running. All three limits pushed work onto the operator: converting local times by hand twice a year, losing `lastRunAt` on every change, and guarding against overlap inside the handler.

## Decision

- **Time zone.** A schedule has an IANA `timeZone`, UTC by default, validated with `Intl.DateTimeFormat`. The cron expression is evaluated in wall-clock time of that zone. When clocks spring forward, a local time that does not exist is skipped. When they fall back, a local time that happens twice runs once, at its first occurrence.
- **In-place edits.** `PATCH /schedules/:scheduleId` changes any field. `nextRunAt` is recomputed only when `cron` or `timeZone` changes, so renaming a schedule or editing its payload does not move its next run.
- **Overlap policy.** `overlapPolicy` is `allow` (the default, the old behaviour) or `skip`. The schedule remembers `lastJobId`. With `skip`, a tick whose previous job is not yet finished creates nothing, records `lastSkippedAt` and advances to the next occurrence. Missed ticks are never queued for later.

Migration 043 adds `time_zone`, `overlap_policy`, `last_job_id` and `last_skipped_at`.

## Alternatives

### Fixed UTC offsets instead of IANA zones

Smaller to implement, but an offset is wrong for half the year in any zone with daylight saving time.

### A cron library with time-zone support

The project already has its own small, tested cron evaluator. Replacing it to get zone arithmetic would trade code we know for an external parser whose edge cases we would have to learn anyway, and `Intl` already provides the zone data.

### `queue` as a third overlap policy

Running the skipped tick once the previous job ends would need a pending-tick record and a second trigger. Nobody has asked for it.

## Consequences

- The time-zone database comes from the Node.js runtime. A zone rule change reaches schedules when the runtime is upgraded.
- `skip` is decided at tick time from the job's status, so a job that is retrying counts as running.
- Unit tests cover zone conversion around both daylight saving transitions; an integration test covers time zone, PATCH and both overlap policies end to end against PostgreSQL.

## Related

- [ADR 031: Recurring Schedules](031-recurring-schedules.md)
