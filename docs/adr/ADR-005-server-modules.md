# ADR-005: Server Modules

**Status**: Accepted  
**Date**: 2027-01-02  
**Author**: Ecphoria Core Team

## Context

`ecphoria-server` was a binary only: the telemetry, the Prometheus recorder, the configuration, the
engine, the cluster, the background loops, the gateway and the shutdown sequence all lived in
`main()`. Somebody who wanted to add a route or a background job had to fork it
([ADR-004](ADR-004-single-binary-architecture.md) keeps one deployable binary; it does not say how
that binary is extended).

The gateway builds its `/api/v1` router and wraps it, in order, with the tenant header, leader
forwarding, shard routing and authentication (which also applies the per-key rate limit and writes
the audit record). Authentication is a `route_layer`: it only wraps routes that matched, so an
unknown path answers 404 without credentials today. A route or a fallback mounted from outside that
router would bypass all of it.

Constraints that shaped the decision: axum 0.8 panics at build time on a duplicate or overlapping
route, and does not catch a handler panic; a failure to start a piece the operator asked for must
not leave a server running without it.

### Alternatives considered

**Loading at run time** (shared libraries, WASM): a stable binary interface, a sandbox and a
packaging story are each a project of their own, and [ADR-004](ADR-004-single-binary-architecture.md)
already weighed plugin loading against one binary. Out of scope.

**A second router merged by the server crate** (no gateway change): the module routes would sit
outside the authentication, rate-limit and audit layers.

**Module routes under a `.fallback`**: a fallback sits outside `route_layer`, so unknown paths below
the prefix would skip authentication.

## Decision

The server crate is also a library (`ecphoria_server`). `main.rs` calls `run(modules)`; a run with
no module is the previous `main()` (same configuration, same start and stop order, same metrics).
`Server::start(config, modules, prometheus)` carries the same wiring without the process-global
parts, so several servers can run in one process.

A module is a compiled-in value implementing the `Module` trait: `name`, `version`, `routes`,
`start`, `stop` (see `docs/modules.md`).

- **Mounting.** The gateway adds each module's router, nested at `/modules/<name>`, plus a catch-all
  `/modules/<name>/{*rest}` that answers 404, to the `/api/v1` router *before* the layers are
  applied (`rest/modules.rs`, `rest/routes.rs`). Every path below the prefix is therefore
  authenticated, rate-limited, audited and tenant-resolved like a built-in one. The module's own
  fallback is discarded. Conflicts and duplicate names are returned as errors naming the module
  (the build runs inside `catch_unwind`), never as an axum panic.
- **Panics.** A middleware inside the authentication layer turns a handler panic into a 500, so the
  audit log records it and the connection survives.
- **Order.** Names are validated before the engine opens any file; `start()` of every module runs
  after the engine and the cluster and before any listener is bound; `routes()` is collected once
  every `start()` succeeded. Shutdown stops the listeners, then the modules in reverse order (10 s
  each), then persists the indexes.
- **Failure.** A `start()` error, or a gateway that refuses to start afterwards, tears down what
  had started (modules in reverse order, coordinator, tiering, loops, index persist) and
  `Server::start` returns `Err`; `run` returns it before waiting for a signal.
- **Status.** `GET /health` lists the modules; the key is omitted when there is none.
- **Tenant rule.** `effective_tenant` is public so a module does not rewrite it.

## Consequences

- Extending the server no longer means forking it. The cost is a public API: the trait and the
  axum 0.8 types in `routes()` are a semver surface of the server crate.
- A module is trusted code with the engine in hand. The protection is at the network boundary, and
  it is the same for module and built-in routes. `/health` discloses module names and versions.
- In cluster mode, module routes are forwarded by method, but writes a module makes through the
  engine are node-local (they do not go through Raft). Documented limit, not solved here.
- A run without module is unchanged: no `modules` key in `/health`, no extra metric, the same
  stop order. One deliberate difference: shutdown now runs every step even when one fails (a
  coordinator error used to skip the gateway shutdown and the index persist) and returns the first
  error at the end.
- Not covered: PG-wire, gRPC and MCP extensions, module-specific configuration, hot reload,
  ordering between modules, start deadlines.
