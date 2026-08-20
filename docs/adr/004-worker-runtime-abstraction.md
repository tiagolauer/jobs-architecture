# ADR 004: Worker Runtime Abstraction

## Status

Accepted

## Context

Workers need to connect to the execution broker, announce their capabilities, subscribe to project queues, validate execution requests, acknowledge deliveries, and publish lifecycle events. Requiring every user handler to implement those concerns would expose AMQP details, protocol envelopes, and worker lifecycle to application code.

The implemented worker package exposes `createWorker`, `handle`, `start`, and `shutdown`. A handler receives only its JSON payload and an execution context containing the execution ID, job ID, and attempt. `WorkerRuntime` owns registration, subscription, protocol validation, acknowledgement, handler lookup, and execution event publication. `WorkerTransport` keeps the runtime independent of the concrete RabbitMQ client.

## Decision

Use `WorkerRuntime` as the boundary between execution infrastructure and user handlers.

User handlers register a job type and implement business work. They do not receive broker deliveries, acknowledgement handles, protocol envelopes, or connection lifecycle. The runtime uses a transport contract and the Milestone 2 default transport is RabbitMQ.

## Alternatives

### Direct RabbitMQ handlers

Handlers could consume AMQP messages themselves. This would couple business code to routing, acknowledgement, and connection management, and duplicate lifecycle behavior across handlers.

### Expose protocol messages and acknowledgements to handlers

Passing the execution envelope and acknowledgement object through the handler API gives handlers more control, but makes application code responsible for protocol and delivery correctness.

### One listener per handler

Each handler could own its own worker lifecycle. That scatters registration, shutdown, parsing, and event-reporting logic instead of sharing one runtime per worker.

## Trade-offs

The runtime is an additional package boundary and its handler API intentionally exposes less control than the transport. This keeps ordinary handlers small and makes transport replacement testable, while transport-specific behavior remains in the runtime and transport implementation.

Milestone 2 does not expose retry, lease, heartbeat, cancellation, or timeout enforcement controls to handlers. A handler can still run after its delivery has been acknowledged, so the runtime does not provide guaranteed terminal reporting if its process stops before it publishes a result.

## Related

- [ADR 002: Job versus Execution](002-job-vs-execution.md)
- [ADR 003: RabbitMQ execution broker](003-rabbitmq-execution-broker.md)
