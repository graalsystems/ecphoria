# Ecphoria — Claude Code Agent Guide

## What is Ecphoria?

Ecphoria is an open-source **agentic memory platform** — a single Rust binary that gives AI agents a
durable, HA memory **and runs the agents on top of it**. It has three layers: a **memory substrate**
(episodic events, semantic embeddings, live key-value state, and a bi-temporal cognition/graph layer
with hybrid retrieval), an **agent runtime** (durable runs, an LLM↔tool driver, HITL approvals,
DAG workflows, event triggers, a downstream MCP tool-gateway, and a dispatcher that auto-resumes runs
after failover), and **protocols** (PostgreSQL wire, REST, gRPC, MCP, LLM proxy). PostgreSQL
wire-compatible, MCP-native, deployable via Docker or Kubernetes with Raft-based clustering for HA.

See `docs/architecture.md` for the detailed, current architecture diagram.

## Architecture Overview

Single binary (`ecphoria-server`) with embedded DuckDB (analytics), USearch (vector HNSW),
and SQLite B-tree (state KV). Exposes PostgreSQL wire protocol on port 5432,
HTTP (REST + MCP + LLM proxy + Prometheus metrics) on port 8432, gRPC on port 9432,
and Raft inter-node RPC on port 9433.

## Workspace Structure

```
Cargo.toml                 Workspace root
├── crates/
│   ├── ecphoria-core/       Core engine: memories, query, storage, ingest, embedding
│   ├── ecphoria-gateway/    Protocol layer: pg_wire, REST, gRPC, MCP, LLM proxy, auth, cluster routes
│   ├── ecphoria-cluster/    Distributed: Raft consensus (openraft), replication, coordination
│   └── ecphoria-cli/        CLI admin tool (binary: `ecphoria`)
├── ecphoria-server/         Main binary: `ecphoria-server`
├── deploy/                Helm chart, Docker Compose cluster config
├── tests/                 Integration tests
└── docs/                  Documentation
```

## Crate Dependency Graph

```
ecphoria-server (bin)
  ├── ecphoria-gateway → ecphoria-core, ecphoria-cluster
  ├── ecphoria-cluster → ecphoria-core
  └── ecphoria-core

ecphoria-cli (bin)
  └── ecphoria-core (shared types only; talks to server via HTTP)
```

**Rule**: dependencies go DOWN. Core has zero knowledge of gateway or cluster.
Gateway may depend on cluster for Raft RPC routing and leader forwarding.

## Build & Test Commands

```bash
cargo fmt --all                                         # Format
cargo fmt --all -- --check                              # Check format (CI)
cargo clippy --workspace --all-targets -- -D warnings   # Lint
cargo test --workspace                                  # All tests (~474 tests)
cargo test -p ecphoria-core                               # Single crate tests
cargo build --release                                   # Release build (everything)
cargo build --release --no-default-features --features bundled-duckdb   # Memory-only build (docs/editions.md)
cargo test --workspace --no-default-features --features bundled-duckdb  # …and its tests
make test-prebuilt                                      # All tests without compiling DuckDB (docs/contributing.md)
cargo run --bin ecphoria-server                           # Run server
cargo run --bin ecphoria -- status                        # Run CLI
```

### No `cargo` on the machine (a CI sandbox, an agent's workspace)

A missing toolchain is not a reason to stop: install it outside the repository. `rust-toolchain.toml` then
picks the version on the first `cargo` command. The exports are needed again in every new shell.

```bash
export RUSTUP_HOME="${TMPDIR:-/tmp}/rust/rustup" CARGO_HOME="${TMPDIR:-/tmp}/rust/cargo" \
  CARGO_TARGET_DIR="${TMPDIR:-/tmp}/target" PATH="${TMPDIR:-/tmp}/rust/cargo/bin:$PATH"
command -v cargo || (
  set -e
  url=https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init
  dir="${TMPDIR:-/tmp}/rust"; mkdir -p "$dir"; cd "$dir"
  curl -fsSL "$url" -o rustup-init
  echo "$(curl -fsSL "$url.sha256" | cut -d' ' -f1)  rustup-init" | sha256sum -c -
  chmod +x rustup-init
  ./rustup-init -y -q --no-modify-path --profile minimal --default-toolchain none
)
```

Compiling the bundled DuckDB takes more than an hour on two CPUs. Link the prebuilt library instead: GitHub
serves it, so `install.duckdb.org` need not be reachable. `protobuf-src` also needs `cmake`.

```bash
export DUCKDB_LIB_DIR="${TMPDIR:-/tmp}/duckdb" PATH="$HOME/.local/bin:$PATH"
export DUCKDB_INCLUDE_DIR="$DUCKDB_LIB_DIR" LD_LIBRARY_PATH="$DUCKDB_LIB_DIR"
command -v cmake || pip3 install --user cmake || pip3 install --user --break-system-packages cmake
[ -f "$DUCKDB_LIB_DIR/libduckdb.so" ] || (
  set -e
  # The version `libduckdb-sys` pins in Cargo.lock (1.20000.x is 2.0.0). Change both lines together.
  url=https://github.com/duckdb/duckdb/releases/download/v2.0.0/duckdb-shared-libs-linux-amd64.tar.gz
  sum=993ad89e7dfca66cd6da994c2cad090c2fc160ddf9f550498a098ab4bb13cfb1
  mkdir -p "$DUCKDB_LIB_DIR"; cd "$DUCKDB_LIB_DIR"
  curl -fsSL "$url" -o duckdb.tar.gz
  echo "$sum  duckdb.tar.gz" | sha256sum -c -
  tar xzf duckdb.tar.gz
)
cargo test -p ecphoria-core --no-default-features --features agentic       # core, cluster
cargo test -p ecphoria-gateway --no-default-features --features agentic,llm-proxy   # gateway, server
```

Every `cargo` command needs these flags: one without them compiles the bundled DuckDB. CI tests the bundled build.

Building the whole workspace takes long on two CPUs: check the crate you change first (`cargo test -p <crate>`),
run long commands in the background with their output in a file, and say which commands you did not run.

## Coding Conventions

- **Error handling**: `thiserror` for library errors, `anyhow` only in binaries.
  Every crate has its own `Error` enum in `error.rs`. Propagate with `?`.
- **Async runtime**: Tokio (multi-thread). All public async APIs use `async fn`.
  Blocking operations (DuckDB, SQLite, USearch) are wrapped in `spawn_blocking`.
- **Logging**: `tracing` crate. Use `#[instrument]` on public functions.
  Levels: error (broken), warn (degraded), info (lifecycle), debug (flow), trace (data).
- **Metrics**: `metrics` crate with Prometheus exporter. Record counters and histograms
  at key operations (ingest, query, search). Exposed at `/metrics`.
- **Configuration**: `serde` + TOML deserialization. Env var overrides via `ECPHORIA_` prefix.
  Nested keys use double underscore: `ECPHORIA_STORAGE__ENGINE=s3`.
- **Testing**: Unit tests in `#[cfg(test)] mod tests` at bottom of each file.
  Integration tests in `tests/` directory. Use `#[tokio::test]` for async tests.
- **Naming**: snake_case for functions/variables, PascalCase for types, SCREAMING_SNAKE for constants.
- **Dependencies**: Workspace-level version pinning in root Cargo.toml. Crates use `dep.workspace = true`.

## Adding a New Feature

1. Identify which crate owns the feature (core engine vs protocol vs cluster).
2. If touching the public API of `ecphoria-core`, update both core and gateway.
3. Add types/structs in a new module or extend existing module.
4. Write unit tests first (`cargo test -p <crate>`).
5. If adding an API endpoint, add it in `ecphoria-gateway/src/rest/` and document the route.
6. If adding a CLI command, add it in `ecphoria-cli/src/commands/`.
7. Run `cargo clippy` and `cargo fmt` before considering work done.

## Key Dependencies

| Crate | Purpose | Used in |
|-------|---------|---------|
| tokio | Async runtime | All |
| axum | HTTP framework | gateway |
| pgwire | PostgreSQL wire protocol | gateway |
| duckdb | Embedded analytics SQL (file-backed or in-memory) | core |
| usearch | HNSW vector index (persistent save/load) | core |
| rusqlite | Embedded SQLite for state KV | core |
| openraft | Raft consensus (v0.9, serde feature) | cluster |
| sqlparser | SQL validation (SELECT-only whitelist) | core |
| metrics / metrics-exporter-prometheus | Observability | core, gateway, server |
| serde/serde_json | Serialization | All |
| tracing | Structured logging | All |
| thiserror | Error derive | All libs |
| clap | CLI argument parsing | cli, server |
| reqwest | HTTP client | cli, core (embedding), cluster (Raft RPC) |

## Environment Variables

All prefixed with `ECPHORIA_`. Nested keys use `__`. Examples:
- `ECPHORIA_STORAGE__DATA_DIR` — data directory (default: `./data`)
- `ECPHORIA_STORAGE__ENGINE` — `local` or `s3`
- `ECPHORIA_GATEWAY__LISTEN` — HTTP listen address (default: `0.0.0.0:8432`)
- `ECPHORIA_GATEWAY__PG_LISTEN` — PG wire listen address (default: `0.0.0.0:5432`)
- `ECPHORIA_GATEWAY__AUTH_ENABLED` — enable API key authentication
- `ECPHORIA_EMBEDDING__PROVIDER` — `ollama` or `openai`
- `ECPHORIA_EMBEDDING__OLLAMA_URL` — Ollama URL (default: `http://localhost:11434`)
- `ECPHORIA_CLUSTER__ENABLED` — enable Raft cluster mode
- `ECPHORIA_CLUSTER__NODE_ID` — this node's Raft ID
- `ECPHORIA_CLUSTER__PEERS` — comma-separated peer addresses

## Implementation Status

| Component | Status | Details |
|-----------|--------|---------|
| **EpisodicStore** | Working | DuckDB file-backed or in-memory, connection pool (4 readers), batch transactions, typed schema (TIMESTAMPTZ, JSON) |
| **SemanticStore** | Working | USearch HNSW index, upsert/search/delete, cosine similarity, persistent save/load, memory-efficient (EntryMetadata without vector duplication) |
| **StateStore** | Working | rusqlite + DashMap hot cache, CRUD + compare-and-swap, race-safe cache population |
| **IngestPipeline** | Working | Auto-embed via EmbeddingProvider (batched by config.batch_size), SQL injection protection (sqlparser whitelist) |
| **EcphoriaEngine** | Working | Wires subsystems, async query_sql with spawn_blocking + timeout, configurable max_rows pagination |
| **REST API** | Working | Health, query, ingest, search, state, webhook endpoints with auth middleware and Prometheus metrics |
| **HTTP Server** | Working | axum with graceful shutdown, 30s request timeout, CORS, tracing |
| **PG wire protocol** | Working | pgwire SimpleQuery+ExtendedQuery, routes SQL to DuckDB, connection limit (Semaphore) |
| **MCP server** | Working | JSON-RPC at /mcp, tools/call for query/ingest/state, resources/list, prompts/list |
| **LLM Proxy** | Working | /v1/chat/completions with auto-RAG from episodic context, multi-provider (OpenAI/Ollama/Anthropic) |
| **Ollama embedding** | Working | HTTP client to /api/embed, auto-wired from config |
| **OpenAI embedding** | Working | HTTP client to /v1/embeddings, auto-wired from config |
| **Auth middleware** | Working | API key Bearer token on /api/v1/* routes, configurable via gateway.api_keys |
| **Prometheus metrics** | Working | /metrics endpoint, counters (events_ingested, queries_total), histograms (append_duration, query_duration) |
| **Config loading** | Working | TOML + env vars layered |
| **S3 Storage** | Working | aws-sdk-s3, put/get/delete/list, MinIO-compatible |
| **MaterializedViews** | Working | DuckDB CREATE TABLE AS, refresh, drop, list, SQL-injection-safe |
| **gRPC** | Working | tonic, proto/ecphoria.proto, Query/Ingest/Search/State/Health RPCs |
| **Webhook normalizers** | Working | GitHub, Sentry, Slack, PagerDuty + generic |
| **Raft consensus** | Working | openraft 0.9, TypeConfig, in-memory MemStore, HTTP network transport |
| **ClusterCoordinator** | Working | Raft lifecycle, client_write, leader detection, single-node init, graceful shutdown |
| **Raft RPC endpoints** | Working | /raft/append, /raft/vote, /raft/snapshot for inter-node communication |
| **Cluster status** | Working | /cluster/status endpoint with Raft metrics (term, leader, log index) |
| **Leader forwarding** | Working | A follower **proxies** a write to the leader and returns its answer (`cluster.peer_http` maps node id → HTTP base URL; the chart fills it), so an ordinary HTTP client behind a Service works — the previous 307 carried no `Location` and lost (N-1)/N of writes. Reads are classified by **route**, not method: `/query`, `/search`, `/memories/search`, `/context-pack` … are served locally, so retrieval survives an election. Measured: 3 849 reads / 1 failure across a leader kill, writes back in ~5 s (`docs/benchmarks-tranibor.md`) |
| **Helm chart** | Working | StatefulSet with auto node_id, headless service for Raft DNS, PDB, ServiceMonitor |
| **Cognition (memory layer)** | Working | Bi-temporal `memories` (valid_from/valid_to, deterministic supersession, dedup, importance/decay, as-of), knowledge-graph edges, hybrid retrieval (BM25 + vector via RRF) with configurable widths + optional graph expansion |
| **Git/document connector** | Working | `ecphoria import --from git` walks a repo's tracked Markdown, chunks server-side via `POST /api/v1/documents`, and uses each file's **last commit date** as valid-time. Idempotent re-import (`--watch` supported); verified on this repo: 51 files → 479 sections, one edit → `0 new, 1 updated, 478 unchanged` |
| **GitHub backfill** | Working | `ecphoria import --from github --path owner/repo` — closed issues + PRs via the API, keyed on the *same* subject scheme as webhook promotion so backfill and live events converge on one record per ticket; valid-time = close date |
| **Webhook → memory promotion** | Working | `ingest/promote.rs` + `memory.promotion` config — merged PRs, closed issues, resolved incidents additionally become memories so `search_memory` reaches them (episodic keeps the full firehose). Deterministic subjects, so redelivery confirms rather than duplicates. Off by default |
| **Document chunking** | Working | `ingest/chunk.rs` + `engine.document_ingest()` — Markdown split on heading hierarchy, one memory per section addressed by its heading trail (`docs/deployment.md#Kubernetes > Production Values`). Re-import routes through the existing subject-contradiction path, so an evolving doc keeps history **per section**; a removed section is expired by the document sweep. Never splits code fences. 11× less context per query (44k → 4k chars for top-5). See `docs/benchmarks-kb.md` |
| **Bulk memory ingest** | Working | `memory_add_batch` + `POST /api/v1/memories/batch` — batched embeddings, DuckDB Appender fast path, ~4.8× faster than one-at-a-time with identical cognition (flush-on-subject-collision preserves in-batch contradiction resolution). See `docs/benchmarks-kb.md` |
| **Project isolation** | Working | `project` column on `memories` (migration 6) — a filter, not a scope, so one query can narrow to a project *or* span all of them with a single RRF fusion. Grants concatenate per-scope lists instead of fusing, which is why the scope tuple was the wrong home for this. Project also participates in the contradiction key, so `deploy.target` in two repos are two facts. Wired through REST/MCP/CLI (`--project`) |
| **Lexical index (FTS5)** | Working | `memory/lexical.rs` — SQLite FTS5 inverted index over the whole scope, `tokenchars '-_.'` so identifiers/env vars/ticket keys survive tokenization. Two-stage lexical arm: FTS5 generates candidates, in-Rust `lexical_rank` scores them. Advisory (candidates re-read from DuckDB under active+scope), rebuilt on boot and on `/admin/reindex`. Removes the old `retrieval_scan_cap` recall ceiling — see `docs/benchmarks-kb.md` |
| **Vector index persistence** | Working | `memory/vector_persist.rs` + `engine/vector_boot.rs` — the memory-layer HNSW is saved to `<db>.vectors/` (atomic rename, `header.json` = commit record) and verified on load; any refusal is a logged rebuild. Boot reconciles it against `memories` by keyset paging (add / expire / re-permission / margin re-read). Attributes (ACL, facets) are never saved, re-derived from rows. Re-embedding invalidates the saved copy. `memory.vector.scalar` f32/f16/i8. Entries carry no content copy. Lexical index kept across a clean restart (fingerprint), else rebuilt by keyset paging. Measured in `docs/benchmarks-kb.md` (synthetic) |
| **Document permissions** | Working | `POST /documents/{batch,acl,expire,search,read,stats}` — per-document ACL of opaque principals (`null` unrestricted, `[]` nobody), enforced inside the lexical and the vector arm, fail-closed on unknown attributes. `service` role + `X-Ecphoria-Principals` assert them (REST and MCP); SQL/PG-wire cannot. See `docs/security.md` |
| **Gateway TLS** | Working | rustls on the HTTP port (cert/key polled every 30 s, no clear-text fallback), `peer_http` over https for leader forwarding; chart `config.gateway.tls.existingSecret`. **The gRPC port serves TLS with the same certificate and reload** (`tls::grpc_incoming`, h2 only, no clear-text fallback). See `docs/deployment.md` |
| **Reranking** | Working | `Reranker` trait; `LlmReranker` (any completion backend) + `CrossEncoderReranker` (local ONNX bge, feature `rerank-local`); read-path only |
| **LLM completion providers** | Working | `CompletionProvider`: Ollama, OpenAI, Anthropic (HTTP), and **Claude via the logged-in CLI** (`claude -p`, no API key) |
| **Agent-run ledger** | Working | Durable `RunStore` (SQLite): status/cursor/input/result, `parent_run_id` subagent tree; steps = episodic events (`session_id=run_id`); HA via Raft `RunCreate`/`RunUpdate` |
| **Agent driver** | Working | `run_agent`/`drive_agent_loop`: LLM↔tool loop (`search`/`remember`/`TOOL call`/`TOOL approve`), re-entrant resume from the journaled trace |
| **MCP tool-gateway** | Working | Register/list/call downstream MCP servers; injected into the loop via `ToolExecutor` so agents call external tools |
| **HITL approvals** | Working | `WaitingApproval` + approval-as-state; `run_request_approval`/`run_resolve_approval`/`run_resume`; state writes replicate |
| **DAG workflows + sub-agents** | Working | `run_workflow`: Kahn topo-sort, children linked via `parent_run_id` |
| **Event triggers** | Working | `trigger_register`/`fire_triggers`; webhook ingest auto-fires matching triggers → runs |
| **RunDispatcher** | Working | Leader-gated loop that auto-resumes runs orphaned by a crash/failover (`run_dispatch_once`); validated on a live cluster |
| **Driver replication** | Working | `RunReplicator` (`CoordinatorRunReplicator`) routes run/step/state writes through Raft → runs started via `/agents/run` survive failover |
| **Sharding (multi-Raft)** | Working | `cluster.shards=N` independent groups; `ShardRouter` consistent hash; gateway routes by tenant (HTTP reverse-proxy; gRPC/PG reject-with-owner); `scale_plan` + k8s operator (`ops/operator/`, verified on Docker Desktop) |
| **PG-wire tenant auth** | Working | Password = API key/JWT → tenant-scoped queries + shard-aware; validated with a real `tokio-postgres` client |
| **Governed writes** | Working | `MemoryState::Pending` + `POST /memories?status=pending` / `GET /pending` / `accept`+`reject` — a client that may contribute without deciding. Pending is invisible to retrieval by construction (every read path filters `state='active'`); accepting runs the normal cognition path, rejecting keeps the row with the judgement |
| **Typed facts** | Working | `memory/facts.rs` + `schemas/facts/*.schema.json` — nine kinds (decision, convention, incident, ticket_summary, run_lesson, flaky_test, hotspot, finding, other), a subject grammar per kind (`incident:<service>:<date>`) and a JSON Schema per kind, validated on **every** write path. `kind` is also a column (migration 7), so `WHERE kind='incident'` is an indexed predicate over SQL/PG-wire. Per tenant: `off` → `warn` → `strict`; a failure is a 422 listing everything at once. See `docs/facts.md` |
| **Governed attribution** | Working | `memory.governance.require_provenance` per tenant — a write needs `metadata.provenance.source` or `source_event_ids`, else 422. An empty `provenance: {}` does not count. Ecphoria's own writes (documents, promotion, consolidation) carry their own source |
| **External identity** | Working | `PUT /memories/by-external-id` — `(source, external_id)` → stable subject, so a webhook redelivery or a rerun backfill confirms instead of duplicating |
| **Context pack** | Working | `POST /api/v1/context-pack` — hybrid retrieval split into memories/incidents, filtered by kind and by overlap with the task's allowed paths, truncated to a token budget highest-rank-first |
| **Tenant header** | Working | `X-Ecphoria-Tenant` selects the tenant per request for a client serving several; a tenant-scoped token still wins. `POST /admin/tenants` confirms existence + write access before provisioning sends data |
| **Two editions** | Working | Cargo features `agentic` + `llm-proxy` (default on) split the binary in two: `ecphoria:full` and `ecphoria:memory`. The memory build has no run ledger (no `runs.db` is opened), no agent driver, no `/runs` · `/agents` · `/tools` · `/triggers`, and no `/v1/*` proxy — those paths answer 404. Raft `RunCreate`/`RunUpdate` variants stay in the log format either way (positional MessagePack), and a memory-only node skips them with a warning. Every internal dep spells out `default-features = false` so unification cannot re-enable them. CI builds and tests both. See `docs/editions.md` |
| **Benchmark harness** | Working | LoCoMo eval (`examples/locomo_eval.rs`) + `ops/bench/` turnkey runner using the Claude CLI (no API key) |

## Parallel Development Guidelines

Each crate is designed for independent development by different agents:

- **ecphoria-core**: No network dependencies for unit tests. Mock storage and embedding.
- **ecphoria-gateway**: Depends on core + cluster via struct interfaces. Can mock engine for testing.
- **ecphoria-cluster**: Depends on core. Can be tested with in-memory Raft (single-node).
- **ecphoria-cli**: Pure HTTP client — test against mock HTTP server.
- **ecphoria-server**: Thin wiring layer, minimal logic.

When working on a crate, read that crate's `CLAUDE.md` for specific guidance.
