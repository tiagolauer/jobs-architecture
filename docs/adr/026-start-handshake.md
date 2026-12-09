# ADR 026: Start Handshake Before the Handler Runs

## Status

Accepted

Extended by [ADR 039](039-two-way-signatures-and-protocol-revision-refusal.md): the handshake now rejects starts from registered workers on another protocol revision.

## Context

A worker used to publish `execution.started`, acknowledge the request and run the handler at once. The control plane learned about the start afterwards and had no say in it. Three problems came from that:

- A request left in the broker after its Job was cancelled still ran its handler when a worker finally consumed it.
- A request delivered twice ran two handlers for the same Execution.
- A start the control plane could not accept, for a finished Execution or one owned by another worker, raised an error in its consumer. The message was requeued immediately and redelivered without end.

RabbitMQ cannot remove one message from a queue, so a stale request cannot be withdrawn. It has to be refused when it arrives.

## Decision

The handler runs only after the control plane accepts the start.

1. The worker publishes `execution.started`, which now carries its `projectId`, and waits. The request stays unacknowledged.
2. The control plane decides under the Execution row lock. It accepts when the Execution is `dispatched`, or is already `running` for the same worker. It rejects everything else: unknown Execution, terminal Execution, an Execution running on another worker, or a Job or project that does not match. Accepting opens the lease exactly as before.
3. The control plane replies with `execution.start.decided`, `accepted` or `rejected`, on `project.{projectId}.worker.{workerId}.execution.start.decided`. Each worker consumes its own exclusive queue.
4. On `accepted` the worker acknowledges the request and runs the handler. On `rejected` it acknowledges the request and drops it without reporting anything.

The reply is computed from persisted state after the Inbox step and published directly. It is not an Outbox event. A redelivered `execution.started` is answered again from the same state, so the answer needs no durable record and adds no polling delay.

A worker that gets no answer within `startDecisionTimeoutMs`, five seconds by default, publishes the same start again and keeps waiting. The worker transport restores its consumers after a connection loss, so an answer published after a broker restart still reaches it. A worker that shuts down stops waiting when its grace period ends and leaves the request unacknowledged, so the broker hands it to another worker. A second delivery of an Execution the worker already holds is acknowledged and dropped.

## Alternatives

### Answer a bad start with a cancel request

This was the first fix for cancelled Executions. Rejected because the handler has already begun when the cancel arrives, a handler that ignores its signal still completes, and it covered only one of the rejection reasons.

### Claim the Execution over HTTP

Rejected because workers reach the platform only through the broker. A synchronous claim would add a second channel with its own credentials and availability.

### Send the reply through the Outbox

Rejected because every Execution would wait for the publisher's polling interval. The durability buys nothing: the worker asks again until it is answered.

## Consequences and trade-offs

- Every handler run costs one extra broker round trip and one control plane transaction before it starts.
- Handlers do not start while the control plane is down. Requests wait unacknowledged in the workers and start when it returns. Before this change they ran and reported later.
- A request for a cancelled or finished Execution never reaches user code, and a duplicate delivery no longer starts a second handler. Delivery is still at least once: a retry after a lease expiry can overlap a handler that is still running.
- If an `accepted` reply is lost with the worker that asked for it, the Execution stays `running` until its lease expires and then follows the retry policy.
- Measured once under load (300 Jobs, two workers, a GitHub-hosted runner): the handshake took 33 ms at the median and 88 ms at worst, against roughly 1,050 ms between dispatch and start, which is mostly the wait for the Outbox publisher's one-second poll. Since [ADR 036](036-postgres-notify-wake-ups.md) removed that wait, dispatch to start takes about 186 ms at the median and the handshake is still around 33 ms. See the README.
- A rejected start for a known Execution is recorded in the Job history as `EXECUTION_START_REJECTED`, with the worker, the attempt and the Execution status at the time. A start that names an unknown Execution, or a Job or project that does not match, is rejected without a record because there is no Job it can safely be attached to.
- The worker SDK and the control plane must be upgraded together. A start without `projectId` fails validation and is dead-lettered.

## Related

- [Execution semantics](../architecture/execution-semantics.md)
- [ADR 012: At-Least-Once Delivery](012-at-least-once-delivery.md)
- [ADR 014: Execution Leases](014-execution-leases.md)
- [ADR 018: Cooperative Cancellation](018-cooperative-cancellation.md)
- [ADR 027: Redelivery of Dispatched Executions](027-dispatch-redelivery.md)
