# ADR 039: Two-Way Signatures, Master Secret Rotation and Protocol Revision Refusal

## Status

Accepted

## Context

[ADR 033](033-worker-message-signatures.md) made workers sign what they publish, but left three gaps.

1. Messages from the control plane to workers were not signed. Anyone allowed to publish on the exchange could send a worker an execution request or a start decision.
2. Worker keys are derived from `WORKER_KEY_SECRET`. Changing that secret invalidated every key of every project at once, so the only way to rotate it was a coordinated outage.
3. Workers announce their protocol revision ([ADR 026](026-start-handshake.md)), and the control plane reported a mismatch but still let such a worker start work it might not understand.

## Decision

### Control plane messages are signed

The message bus takes a `signBody(routingKey, body)` hook. For a project that has a worker key, the control plane signs every message it publishes with every key a worker of that project may hold: current and previous key version, each derived from the current and, during a rotation, the previous master secret. The `x-runner-signature` header carries those signatures joined by commas. A worker accepts a message if any of them matches its key.

A worker configured with a `workerKey` dead-letters any inbound message without a valid signature, with reason `unauthenticated`. A worker without a key behaves as before.

### The master secret can be rotated

`WORKER_KEY_SECRET_PREVIOUS` is accepted for verification and used for signing, never for issuing keys. The procedure:

1. Restart the control planes with the new secret in `WORKER_KEY_SECRET` and the old one in `WORKER_KEY_SECRET_PREVIOUS`. Existing workers keep working.
2. For each project, issue a new worker key (`POST /worker-key`) and roll its workers onto it.
3. Restart without `WORKER_KEY_SECRET_PREVIOUS`. Any key still derived from the old secret stops working.

An end-to-end test walks through all three steps and checks that a message signed with the retired key is dead-lettered at the end.

### Workers on another protocol revision are refused

The protocol revision is now 3. When a registered worker whose revision differs asks to start a dispatched execution, the control plane rejects the start and records `EXECUTION_START_REJECTED` with `reason: "incompatible_protocol"`. Dispatch redelivery offers the job again, so a compatible worker on the same queue picks it up. An unknown worker is let through, since registration and start can race.

## Alternatives

### TLS client certificates on the broker

Authenticates the connection, not the message, and does nothing for a compromised account that is allowed to publish. Broker permissions are still recommended alongside signatures.

### Sign with a single key and re-sign on rotation

Smaller headers, but every rotation would leave a window where some workers hold a key the control plane no longer uses. Signing with every accepted key costs at most four HMACs per message and removes the window.

### Reject incompatible workers at registration

Registration is not a gate in this protocol: a worker that registers and is ignored still consumes deliveries. Refusing at the start handshake is the one place the control plane decides whether work begins.

## Consequences

- Signing reads the project's key version from PostgreSQL on each publish. It is one indexed read per message; a cache can be added if it ever shows up in profiles.
- Messages are signed, not encrypted. Payloads remain readable to anyone who can consume from the broker.
- A worker built before revision 3 registers but is refused at every start. Upgrade workers and control planes together.
- A worker on the wrong revision never runs work, but it keeps a delivery in flight until redelivery, so a queue served only by such workers stalls instead of failing.

## Related

- [ADR 026: Start Handshake](026-start-handshake.md)
- [ADR 027: Dispatch Redelivery](027-dispatch-redelivery.md)
- [ADR 033: Worker Message Signatures](033-worker-message-signatures.md)
