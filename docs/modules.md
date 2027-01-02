# Writing a server module

`ecphoria-server` is also a library. A **module** is a piece of Rust compiled into your own server
binary that adds HTTP routes and background work to the stock server, without forking it. Modules
are not loaded at run time (no shared library, no WASM): out of scope by design, see
[ADR-005](adr/ADR-005-server-modules.md).

A module is trusted code: it runs with the privileges of the process and holds the engine. What the
server protects is the network boundary, so a module's routes are as protected as the built-in ones.

## A complete minimal module

Add `ecphoria-server` as a dependency of your own binary crate. The module below has four routes
(this is the module the server's tests run, verbatim):

```rust
use ecphoria_server::axum::extract::Extension;
use ecphoria_server::axum::routing::{get, post};
use ecphoria_server::axum::Router;
use ecphoria_server::gateway::auth::middleware::AuthContext;
use ecphoria_server::gateway::{effective_tenant, TenantHeader};
use ecphoria_server::{async_trait, Module, ModuleContext};

/// A module with four routes, served under `/api/v1/modules/example`.
pub struct Example;

#[async_trait]
impl Module for Example {
    fn name(&self) -> &str {
        "example"
    }

    fn version(&self) -> &str {
        "0.1.0"
    }

    fn routes(&self, _ctx: &ModuleContext) -> Router {
        Router::new()
            .route("/ping", get(|| async { "pong" }))
            .route("/echo", post(|body: String| async move { body }))
            .route("/whoami", get(whoami))
            .route("/health", get(|| async { "module-ok" }))
    }
}

/// The tenant is resolved by the same rule as the built-in routes.
async fn whoami(
    auth: Option<Extension<AuthContext>>,
    header: Option<Extension<TenantHeader>>,
) -> String {
    let tenant = effective_tenant(&auth, &header).unwrap_or_else(|| "none".into());
    let identity = auth.map(|Extension(a)| a.identity).unwrap_or_default();
    format!("tenant={tenant} identity={identity}")
}
```

And the binary that runs it, in place of the stock `main.rs`:

```rust
use ecphoria_server::run;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    run(vec![Box::new(example::Example)]).await
}
```

`run(vec![])` is the stock server: same configuration, same start and stop order, same metrics.
`ecphoria_server::Server::start(config, modules, prometheus)` is the same wiring without the
process-global parts (tracing subscriber, Prometheus recorder, signals); it returns a
`RunningServer` with `http_addr()` and `shutdown()`, which is what tests use.

## The trait

| Method | When | Default |
|--------|------|---------|
| `name()` | `^[a-z][a-z0-9-]{0,31}$`, unique across modules | required |
| `version()` | listed by `GET /health` | required |
| `start(&ModuleContext)` | once, after the engine is ready, **before any listener is open** | ok |
| `routes(&ModuleContext)` | once, after **every** module started | empty router |
| `stop()` | with the server, after the listeners closed; at most 10 s | ok |

`ModuleContext` gives the `Arc<EcphoriaEngine>` and the effective `ServerConfig`. It does not give
the cluster coordinator. The API exposes axum 0.8 types (`Router`), which makes axum's version part
of this crate's semver surface. Background work is yours to spawn in `start` and to end in `stop`.

## Life cycle

Start:

1. every name is validated (format, uniqueness): nothing is opened yet, and a bad name names the
   module in the error;
2. engine, background loops, cluster (as for the stock server);
3. `start()` of each module, in registration order;
4. `routes()` of each module, collected only once every `start()` succeeded;
5. the listeners (HTTP, PG wire, gRPC), with the module routes mounted.

Stop, on a signal: tiering, coordinator, gateway (listeners), then `stop()` of each started module
in **reverse** registration order, each bounded by 10 s, then the index persist, then the background
loops are aborted. A `stop()` that fails or times out is logged at `warn` and the shutdown goes on.

**A module that fails to start stops the server from starting.** `start()` returns an error that
names the module, its version and the cause (`module "crm" 2.0.0 failed to start: disk full`), the
modules already started are stopped in reverse order, the rest is torn down, no port stays bound,
and `run` returns the error before waiting for any signal (the process exits non-zero). The same
teardown runs if the gateway then refuses to start (port in use, invalid keys, TLS). There is never
a server that runs without a module it was built with.

## Routes

- Everything is mounted under **`/api/v1/modules/<name>`**. A route declared as `/health` or
  `/query` is reachable at `/api/v1/modules/<name>/health` and leaves the built-in ones alone. A
  module cannot add a route outside its prefix, nor replace an existing one.
- Below the prefix, a path your router does not know answers the standard **404** (and **401**
  without credentials when authentication is on). The router's own `.fallback(..)` is ignored, so it
  never answers. The bare prefix (`/api/v1/modules/<name>`) is a plain 404 unless you declare `/`.
- A route that conflicts with another (a root wildcard `/{*x}`, two routes that overlap) is refused
  when the server starts, with an error naming the module, not a panic.
- A handler that panics answers **500**; the attempt is audited and the server keeps serving.

### Same layers as the built-in routes

Authentication, the `X-Ecphoria-Tenant` header, the per-key rate limit (the module shares the bucket
of the built-in routes), leader forwarding in cluster mode, the 16 MB body limit and the request
timeout all apply. With `auth_enabled = true`, each call is recorded in the audit log
(`GET /api/v1/admin/audit`) with the full path, status and tenant. With authentication off, module
routes are open like the rest and nothing is audited, as for every route.

Use `ecphoria_server::gateway::effective_tenant` to resolve the tenant, so that you do not rewrite
the rule: the credential's own tenant first, then the header.

The access rules read the *shape* of a path. They apply to module paths too:

- a segment `/admin/` anywhere in the path requires the `admin` role;
- a segment `/state/` restricts an `agent` key to its own `agent_id` (the segment after `state`);
- a `POST` ending in `/documents/search` or `/documents/read` is allowed to a `reader` (read-only
  routes that carry a body); every other `POST` needs `writer` or `admin`.

Name your routes with that in mind.

### Cluster mode

Module routes are classified by **method**, not by name: a `POST`, `PUT` or `DELETE` on a follower
is forwarded to the leader, a `GET` is served locally. The engine a module receives writes
**node-locally**: the built-in handlers replicate their writes through Raft, a module's own writes
through `ctx.engine()` do not. Known limit: keep module state that must survive a failover outside
the engine, or in a module that only runs on one node.

## Status

`GET /health` (unauthenticated) lists the modules, in registration order, next to the usual fields:

```json
{"status":"ok","version":"0.3.3","subsystems":{...},"modules":[{"name":"example","version":"0.1.0"}]}
```

The `modules` key is absent when no module is registered. Name and version of an add-on are public,
as the server version already is.
