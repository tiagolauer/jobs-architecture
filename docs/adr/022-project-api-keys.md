# ADR 022: Project API Keys

## Status

Accepted

## Context

The HTTP API had no authentication. The project ID in the URL was the only tenant boundary, so anyone who could reach the port could read and change every project.

## Decision

Require `Authorization: Bearer <token>` on every `/api` route and recognise two kinds of token.

- An **admin token**, supplied through `ADMIN_TOKEN` and required at startup with at least 32 characters. It can call every route. Creating and listing projects are admin-only.
- A **project API key**, generated when the project is created. It is 32 random bytes with an `rk_` prefix, returned once in the creation response. PostgreSQL stores only its SHA-256 hash in `projects_api_keys`. The key can call only routes whose `:projectId` is its own project.

A project can hold several keys. Each has an id and a name, and any of them authenticates the project. `POST /api/v1/projects/:projectId/api-keys` issues an additional key, `GET` on the same path lists ids, names and creation times, and `DELETE .../api-keys/:keyId` revokes one. `POST /api/v1/projects/:projectId/api-key` still replaces every key with a single new one, for the case where a leak has to be cut off at once. Authentication runs before validation and routing-specific logic: missing or unknown credentials answer `401`, valid credentials for another scope answer `403`. The admin token is compared in constant time. Health probes and `/metrics` stay open.

## Alternatives

### One static token for the whole API

Rejected because it gives no isolation between projects and cannot be rotated per tenant.

### JWT or OAuth with an identity provider

Rejected for now because callers are services, not people, and the platform has no user model. It would add a dependency without changing the authorization rule.

### A slow password hash for keys

Rejected because keys are high-entropy random values, not user-chosen secrets. A fast hash keeps the lookup an indexed equality check.

### One key per project

This was the first version. Replaced because rotating meant downtime: the old key died the moment the new one was issued, so every client failed until it was redeployed.

## Consequences and trade-offs

- A leaked project key exposes one project and can be replaced without touching others.
- Rotation needs no downtime: issue a second key, move clients over, revoke the first. Replacing all keys at once remains available and is immediate.
- Keys have no scopes or expiry. Every key of a project can do everything in it, including issuing and revoking keys.
- A lost key cannot be recovered, only replaced by the admin or by the current key holder.
- Projects created before this decision have no key until one is issued with the admin token.
- Workers do not use the HTTP API. They are authorized only by their RabbitMQ credentials, and the project ID they announce is trusted. Isolating projects on the worker side requires broker permissions or separate virtual hosts.
- TLS termination is outside the control plane; tokens must not travel over plain HTTP.

## Related

- [Architecture overview](../architecture/overview.md)
- [ADR 001: Modular Monolith Control Plane](001-modular-monolith-control-plane.md)
- [ADR 003: RabbitMQ Execution Broker](003-rabbitmq-execution-broker.md)
