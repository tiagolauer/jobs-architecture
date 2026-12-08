# ADR 029: One Work Queue per Project Queue

## Status

Accepted

## Context

A worker consumed `execution.requested` from a durable queue named after the project, the worker name and the queue: `worker.{projectId}.{name}.{queue}`. Workers started with the same name shared it and competed for deliveries. Workers started with different names each got their own queue bound to the same routing key, so the exchange copied every request to all of them.

The start handshake kept the handler from running twice, but each copy still cost a start request and a rejection, and one group could sit on a copy while the other ran the Job. The worker name, which is a label for people, decided delivery semantics.

## Decision

Every worker of a project consumes a platform queue from the same RabbitMQ queue, `work.{projectId}.{queue}`. The name comes from `workQueueName` in the protocol package. The worker name no longer takes part in routing.

Workers also announce `protocolRevision` when they register. The control plane stores it and the worker API returns it with `protocolCompatible`, so an operator can see which workers were built against another revision of the message contract before they start dead-lettering requests.

## Alternatives

### Keep per-name queues and document "use one name"

Rejected because the failure is silent: everything works, with duplicate deliveries and misleading redelivery behaviour.

### Let the control plane declare the work queues

It would remove the window in which a request published before the first worker starts is dropped by the exchange. Deferred: dispatch redelivery already covers that window, and declaring queues from the control plane means cleaning them up when a platform queue is deleted.

### Reject workers with another protocol revision

Deferred. Refusing registration needs a reply channel to the worker, and with a single revision in existence the flag is enough to diagnose a mismatch.

## Consequences and trade-offs

- One request reaches one worker, whatever the workers are called.
- Queues created by earlier versions, `worker.{projectId}.{name}.{queue}`, stay bound and keep receiving copies that nobody consumes. Requests expire after the redelivery interval, so they do not grow without bound unless redelivery is disabled. Delete them when upgrading.
- All workers of a queue must be able to run every job type of that queue. Routing by capability inside a queue is not supported; use separate queues.
- Per-worker queues for cancellation, drain and start decisions are unchanged.

## Related

- [ADR 003: RabbitMQ Execution Broker](003-rabbitmq-execution-broker.md)
- [ADR 004: Worker Runtime Abstraction](004-worker-runtime-abstraction.md)
- [ADR 026: Start Handshake](026-start-handshake.md)
- [ADR 028: Dead-Letter Intake](028-dead-letter-intake.md)
