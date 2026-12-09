# ADR 038: Dead-Letter Filters and Replay

## Status

Accepted

## Context

[ADR 028](028-dead-letter-intake.md) moved dead-lettered messages into PostgreSQL, but the API only listed the newest ones. An operator who fixed the cause of a rejection (a worker on an old protocol, a key rotated too early) had no way to find the affected messages among the rest, and no way to send them again except by hand through the broker.

## Decision

- `GET /api/v1/dead-letters` filters by `reason`, `messageType`, `projectId` (matched as the routing-key prefix `project.{id}.`) and `since`. An index on `(reason, received_at DESC, id)` backs the common query.
- `POST /api/v1/dead-letters/:id/replay` republishes the stored body with its original routing key, message type and signature header, and records `replayedAt`. It is admin only.
- A message whose body was truncated on intake cannot be replayed and answers `409 DEAD_LETTER_NOT_REPLAYABLE`. Sending a partial body would only produce another dead letter.
- Both transports now keep the signature header when they dead-letter a message, and intake stores it. The API reports `signed: true|false` and never returns the signature itself.

Migration 044 adds `signature`, `replayed_at` and the index.

## Alternatives

### Re-sign on replay

The control plane can sign control plane messages but not worker messages; it does not hold a worker's identity, only its key. Keeping the original signature is the only way a replayed worker message passes authentication, and it also means a replay cannot turn an unsigned message into a trusted one.

### Bulk replay by filter

Useful, and dangerous: one wrong filter republishes thousands of messages. Single-message replay is enough for the incidents seen so far; a bulk endpoint can be built on top of it with a dry-run mode.

## Consequences

- Replay is at least once like everything else. A replayed start request goes through the same handshake and fencing as the original.
- A replayed message that is rejected again becomes a new dead letter with a new id; the old one keeps its `replayedAt`.
- The retention sweeper still deletes stored dead letters after `RETENTION_DAYS`, replayed or not.

## Related

- [ADR 023: Application-Level Dead-Lettering](023-application-level-dead-lettering.md)
- [ADR 028: Dead-Letter Intake](028-dead-letter-intake.md)
- [ADR 033: Worker Message Signatures](033-worker-message-signatures.md)
