# ADR 010: PostgreSQL System of Record

## Status

Accepted

## Context

The control-plane server requires `DATABASE_URL`, creates a `pg` connection pool, and applies migrations before listening for HTTP requests. At startup it wires `PostgresProjectRepository`, `PostgresQueueRepository`, and `PostgresJobRepository` into the application.

The current schema contains `projects_projects`, `queues_queues`, `jobs_jobs`, and `jobs_idempotency_keys`. It uses foreign keys for project and queue ownership, unique constraints for project slugs and queue names within a project, and a `(project_id, key)` uniqueness constraint for idempotency records.

## Decision

PostgreSQL is the system of record for the Milestone 1 control plane.

Projects, queues, jobs, and idempotency records are written and read through PostgreSQL repository implementations. The database schema and migrations own the persistent Foundation constraints.

## Consequences

The running server has one configured persistent store and applies its schema migrations before serving requests. Referential ownership and uniqueness are enforced by database constraints, while application code exposes repository contracts rather than database calls.

This decision does not add a second system of record, a cache, an event store, or replication behavior. It also does not add execution persistence, which remains outside Milestone 1.

## Related

- [Architecture overview](../architecture/overview.md)
- [ADR 001: Modular monolith control plane](001-modular-monolith-control-plane.md)
