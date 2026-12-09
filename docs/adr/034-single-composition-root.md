# ADR 034: Single Composition Root

## Status

Accepted

## Context

The control plane was assembled in three places. `server.ts` built the production process. The failure-test harness and the distributed end-to-end test each built their own copy from the same parts, by hand, and the copies had drifted. Neither ran authentication, worker signature checks, the dead-letter intake, metrics or the recurring-schedule coordinator. The harness also passed a lease duration the server never used.

The suites tested the parts, not the assembly. A consumer left out of `server.ts`, a wrong wiring order or a missing option would ship with every suite green. Only one end-to-end test ran the compiled server, and it did not touch the features added most recently.

## Decision

`apps/control-plane/src/composition/` is the only place that assembles a control plane. `createControlPlane(settings, tuning)` creates the database pool and the message bus, runs the migrations, builds the repositories, subscribes every consumer, creates the background processes and the HTTP app, and returns a handle with `start()` and `close()`. `server.ts` loads the environment, calls it, installs the shutdown handler and listens.

Tests call the same function. They can tune only what changes timing or test control:

- `leaseDurationMs` and `pollIntervalMs`;
- the message bus timeouts;
- which background processes `start()` launches, so a test can drive the retry coordinator or the lease reaper by hand.

Authentication, signature checks, the dead-letter intake, metrics and every consumer are always wired. A test that wants to call the API presents the admin token.

`tests/e2e/control-plane-process.ts` starts the compiled server as a child process. The new test `signed-workers-and-schedules.test.ts` runs a signed worker, a forged registration, a recurring schedule, a traced job and the protected metrics endpoint against that process.

## Alternatives

### A dependency-injection container

It would add a library and indirection to wire about twenty objects whose graph does not change at runtime. A plain function is easier to read and to step through.

### Test only through the compiled server

It would remove the seam entirely, but failure tests need to stop the broker, freeze a coordinator or call a reaper pass at a precise moment. That needs the objects, not a process.

### Configure tests through environment variables only

Lease and poll intervals are not, and should not be, operator settings. Exposing them in the environment to serve tests would widen the production surface.

## Consequences and trade-offs

- A feature wired into the composition reaches every integration-level test at once. Leaving it out of `server.ts` is no longer possible: `server.ts` has nothing to leave out.
- The failure harness now runs with authentication, the dead-letter intake and metrics. Its timing knobs are the only difference from production.
- `tuning.backgroundProcesses` is a test seam. Production never sets it.
- The first run of the new end-to-end test found a real defect: a schedule whose due time was written with microsecond precision never advanced, because the conditional update compared it against the millisecond value the application had read. Migration `041` limits `next_run_at` to milliseconds.
- Running the failure suite on the real assembly found two more. A PostgreSQL restart crashed the process when it dropped a connection that the Outbox publisher held between queries: the pool listened for errors on idle clients only. And claims made with `FOR UPDATE SKIP LOCKED` skipped Jobs that another transaction was writing an event for; see [ADR 035](035-claim-rows-with-for-no-key-update.md). Both have regression tests below the suite that found them.
- The load test runs with production poll intervals. The earlier harness shortened the dispatch scheduler to 25 ms, which roughly doubled the reported throughput.
- In the harness, the background Outbox publisher can race a test that calls `publishBatch` by hand. Such a test leaves the publisher out of `start()` and starts it when it is ready.
- `tests/e2e/foundation.test.ts` still builds the HTTP app alone with a stub dispatcher. It tests persistence through the API, not the assembly, and does not need a broker.

## Related

- [ADR 001: Modular Monolith Control Plane](001-modular-monolith-control-plane.md)
- [ADR 031: Recurring Schedules](031-recurring-schedules.md)
- [ADR 033: Worker Message Signatures](033-worker-message-signatures.md)
