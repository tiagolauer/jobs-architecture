# ADR 001: Modular Monolith Control Plane

## Status

Accepted

## Context

The current control plane is one Fastify application. `src/server.ts` creates the database connection, applies migrations, constructs the Project, Queue, and Job repositories, and passes them to the application. Routes for all three modules are registered in the same process.

The Foundation already separates each module into domain, application, HTTP, and infrastructure code. Queues need project lookup, and Jobs need project and queue lookup. Those dependencies are local contracts, not process-to-process calls.

## Decision

Keep the control plane as a modular monolith for Milestone 1.

The Foundation modules are Projects, Queues, and Jobs. They remain in one deployable application and use explicit module boundaries:

- `Projects` is the upstream ownership boundary.
- `Queues` depend on Projects through `ProjectLookup`.
- `Jobs` depend on Projects and Queues through `ProjectLookup` and `QueueLookup`.
- Domain code remains independent of Fastify and PostgreSQL.
- Cross-module infrastructure imports are not allowed for feature code outside infrastructure. Foreign-key migrations may reference the upstream table constants they need.

## Consequences

The application can compose all modules directly at startup while keeping persistence implementations behind repository contracts. The dependency direction remains visible in local imports and is covered by the architecture boundary test.

This decision does not create separate services, network APIs between modules, or independent deployments.

## Related

- [Architecture overview](../architecture/overview.md)
- [ADR 002: Job versus Execution](002-job-vs-execution.md)
- [ADR 010: PostgreSQL system of record](010-postgresql-system-of-record.md)
