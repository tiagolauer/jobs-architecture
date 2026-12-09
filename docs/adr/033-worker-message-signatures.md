# ADR 033: Worker Message Signatures

## Status

Accepted

Extended by [ADR 039](039-two-way-signatures-and-protocol-revision-refusal.md): control plane messages are signed too, and the master secret can be rotated without an outage.

## Context

Workers never call the HTTP API. They talk to the control plane through RabbitMQ, and the control plane believed whatever arrived: a registration, a heartbeat or a report was attributed to the project named in the message. Anyone with credentials to the broker could register workers in another project, renew its leases or finish its Executions with a result of their choosing. ADR 022 recorded this as a limit and pointed at broker permissions.

Broker permissions are the right tool when each tenant has its own virtual host. On a shared one they cannot express "may publish `project.A.*` and nothing else" without per-tenant users and topic permissions maintained outside the platform.

## Decision

A project can have a worker key. Once it has one, every message its workers publish must be signed with it, and the control plane dead-letters what does not verify.

- **Key.** `wk_` followed by `HMAC-SHA256(WORKER_KEY_SECRET, "{projectId}:{version}")`. The control plane stores only the version, in `project_worker_keys`, and derives the key when it needs it. `POST /api/v1/projects/:projectId/worker-key` raises the version and returns the new key; `GET` reports whether signatures are required.
- **Signature.** The SDK computes `HMAC-SHA256(workerKey, body)` over the exact bytes it publishes and sends it in the AMQP header `x-runner-signature`. `createWorker` takes `workerKey` or reads `RUNNER_WORKER_KEY`.
- **Verification.** The project comes from the routing key, `project.{projectId}.…`. The control plane verifies the body against the current key version and the one before it, in constant time, before any handler runs.
- **Binding.** A valid signature proves which project sent the message, not what the message is about. Registrations and heartbeats must name the same project in the envelope. Start requests and terminal reports must refer to an Execution of that project. The binding check runs for every project, signed or not.
- **Failure.** A message that fails either check is copied to the dead-letter exchange with the reason `unauthenticated` and acknowledged. It shows up in `GET /api/v1/dead-letters`.

Signing is opt-in twice: the control plane needs `WORKER_KEY_SECRET`, and a project is unsigned until its first key is issued. Without the secret, issuing answers `409 WORKER_SIGNING_NOT_CONFIGURED`.

## Alternatives

### Store a random key per project

HMAC needs the key itself, not a hash, so the table would hold every project's secret in clear. Deriving from one master secret keeps secrets out of the database; the price is that the master secret is now the thing to protect and cannot be rotated without reissuing every key.

### Asymmetric signatures

Ed25519 would let the control plane keep only public keys. It also means key generation and distribution on the worker side. Worth revisiting if the master secret becomes a concern.

### Sign a canonical form of the envelope

Signing fields instead of bytes survives re-serialization and requires both sides to agree on a canonical JSON. The control plane has the raw body, so signing bytes is simpler and leaves nothing to interpretation.

### Accept only the current key

Rotation would then reject reports from workers still holding the old key; their Executions would wait for the lease to expire and run again. Accepting the previous version lets workers be restarted at leisure. A leaked key is retired by rotating twice.

### Broker users and topic permissions per project

Still the stronger isolation, and compatible with this decision. It is configuration outside the repository.

## Consequences and trade-offs

- A worker of one project can no longer act for another, even on a shared virtual host, provided the other project has a key.
- Projects without a key remain spoofable. The binding check alone stops a report sent through one project's routing key from touching another project's Execution.
- Messages from the control plane to workers are not signed. Another tenant with broker access can still publish a forged `execution.requested`, cancellation or drain to a worker's queues. The start handshake limits the damage of a forged request: the control plane rejects a start for an Execution it does not know.
- Signing does not hide anything. Payloads travel in clear and any consumer bound to the exchange can read them.
- A replayed signed message is deduplicated by the Inbox while its row exists; after retention it is processed again and the idempotent handlers absorb it.
- Every worker message costs a key lookup, and every report an Execution lookup, before the handler's own queries.
- Changing `WORKER_KEY_SECRET` invalidates every key at once.

## Related

- [ADR 003: RabbitMQ Execution Broker](003-rabbitmq-execution-broker.md)
- [ADR 022: Project API Keys](022-project-api-keys.md)
- [ADR 023: Application-Level Dead-Lettering](023-application-level-dead-lettering.md)
- [ADR 028: Dead-Letter Intake](028-dead-letter-intake.md)
