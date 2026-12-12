# ecphoria-core

## Responsibility

Core engine crate. Contains all business logic: three memory stores (episodic,
semantic, state), query execution, storage backends, ingestion pipeline,
and embedding providers. Has ZERO knowledge of protocols (HTTP, PG wire, gRPC)
or clustering (Raft).

## Implementation Status

| Component | Status | Backend |
|-----------|--------|---------|
| `EpisodicStore` | **Working** | DuckDB file-backed or in-memory, connection pool (4 readers via try_clone), batch transactions, typed schema (TIMESTAMPTZ, JSON), SQL injection protection (sqlparser SELECT whitelist), configurable max_rows pagination, session support (sessions table), tenant_id column for multi-tenancy |
| `SemanticStore` | **Working** | USearch HNSW, upsert/search/delete, cosine similarity, persistent save/load to disk, memory-efficient EntryMetadata (no vector duplication in DashMap), `load_from()` for Raft snapshot restore |
| `StateStore` | **Working** | rusqlite + DashMap hot cache, full CRUD + CAS + list_keys, race-safe cache population, WAL mode + NORMAL sync for crash safety, TTL expiry, backup/restore (VACUUM INTO / attach-copy) |
| `MemoryStore` (cognition) | **Working** | Bi-temporal `memories` (DuckDB): `valid_from`/`valid_to`, deterministic contradiction resolution (supersede), dedup/consolidation, importance, decay-based forgetting, `as_of`/history, scoped by tenant/user/agent/session. Hybrid retrieval = BM25 fused with vector via RRF. Separate USearch index (rebuildable). Mem0-compatible engine API |
| `facts` + `schema` | **Working** | `memory/facts.rs` — the `FactKind` vocabulary, the per-kind subject grammar, and validation of `metadata` against `schemas/facts/*.schema.json`. `memory/schema.rs` is a small JSON Schema 2020-12 **subset** validator: it refuses to compile a schema using a keyword it does not implement, so a `oneOf` added to a fact schema breaks the build instead of silently validating less. Enforcement is per tenant (`memory.governance`), off by default |
| `promote` (ingest) | **Working** | `ingest/promote.rs` — turns durable webhook outcomes (merged PR, closed issue, resolved incident) into memories with deterministic subjects, so redelivery confirms instead of duplicating. Rule syntax `"<vendor>:<event_type>"` with `*`; gated on `memory.promotion.enabled` |
| `chunk` (ingest) | **Working** | Structure-aware Markdown chunking (`ingest/chunk.rs`): splits on heading hierarchy, never inside a fenced code block, heading trail prefixed onto each chunk for retrieval context, oversized sections packed at paragraph boundaries. `Chunk::subject(path, part)` is the stable address that makes per-section bi-temporal history work. Deliberately no size-based merging (it would destabilise addresses). Driven by `EcphoriaEngine::document_ingest` |
| `LexicalIndex` | **Working** | Clean-restart marker (`lex_meta.clean_fingerprint`) skips the rebuild; otherwise keyset-paged rebuild, 5000 rows per transaction. SQLite FTS5 (`memory/lexical.rs`) — inverted index over `subject`+`content`, partitioned by exact scope, `porter unicode61 tokenchars '-_.'` by default, or `unicode61 remove_diacritics 2` under `memory.lexical.profile = "multilingual"` (`memory/lexical_ml.rs`: Snowball per language, stop words in `memory/stopwords.rs`, prefix expansion; profile stored in `lex_meta`, index rebuilt when it changes). `.`/`-`/`_` are token chars only inside a token (`trim_edge_punct`, both profiles) (identifiers survive: `ECPHORIA_STORAGE__DATA_DIR`, `PROJ-1234`, `ecphoria-core`). Stage one of the two-stage lexical arm; `cognition::lexical_rank` is stage two. Advisory index — never the source of truth, so stale entries cost a candidate slot, never correctness. `engine.lexical_reindex()` rebuilds from DuckDB |
| `ScopedVectorIndex` (memory) | **Working** | `memory/semantic.rs` — per-scope HNSW partitions with per-entry `EntryAttrs` for ACL/facet filtered search (fail-closed); `index_options(dim, scalar)` f32/f16/i8; entries hold ids only (no content); per-partition membership lists (keys by ACL set / container) bound the visible set so a filtered search that can see at most `memory.vector.exact_scan_below` vectors is ranked exactly instead of walking the graph. `memory/vector_persist.rs`: `save_verified` / `load_verified` (header-verified, atomic). `engine/vector_boot.rs`: boot, `reconcile_memory_index`, periodic save, `persist_for_shutdown`. Tests in `engine/vector_persist_tests.rs`. `examples/kb_scale.rs` is the scale benchmark |
| `CompletionProvider` (llm) | **Working** | Trait + Ollama/OpenAI impls for **opt-in** LLM fact extraction (`memory_remember`); deterministic single-memory fallback otherwise |
| `LocalStorage` | **Working** | tokio::fs, put/get/delete/list with tempfile tests |
| `IngestPipeline` | **Working** | Validates -> appends to EpisodicStore -> auto-embed (batched by config.batch_size) -> upsert to SemanticStore. Embedding failures are non-fatal |
| `EcphoriaEngine` | **Working** | Wires all 3 memories + ingest + embedding provider (auto-instantiated from config), async query_sql with spawn_blocking + timeout, session lifecycle, tenant-aware ingest, per-source retention policies |
| `OllamaProvider` | **Working** | HTTP POST to Ollama /api/embed, auto-wired from config |
| `OpenAiProvider` | **Working** | HTTP POST to OpenAI /v1/embeddings, auto-wired from config |
| `S3Storage` | **Working** | aws-sdk-s3, put/get/delete/list, MinIO-compatible |
| `MaterializedViews` | **Working** | DuckDB CREATE TABLE AS, refresh, drop, list, SQL-injection-safe (name validation + SELECT whitelist) |
| `QueryPlanner` | **Working** | Routes SQL to DuckDB, intercepts ecphoria_search() and ecphoria_state() calls, hybrid query rewriting via CTE injection for JOINs/subqueries. **Routes cognition-table SQL** (`memories`/`memory_edges`/`memory_grants`/`memory_attachments`) to the MemoryStore connection (shared read-only guard + per-tenant view rewrite via `query::sql_guard`), so `SELECT … FROM memories` (incl. bi-temporal `valid_from`/`valid_to`) works over PG-wire/REST/gRPC/MCP. Cross-store (episodic+memories) single statements are rejected. |
| `TenantContext` | **Working** | Struct for multi-tenancy scoping, `resolve_secret()` helper for _FILE convention |

## Public API Surface

### Embedded facade (`embedded::Ecphoria`)

The **no-server, in-process** entry point — "the SQLite of agent memory." `Ecphoria::open(dir)`
(file-backed) / `open_in_memory()` build an engine with zero config; convenience methods
`remember`/`add`/`recall`/`all` are scoped by user; `.engine()` exposes the full API. See
`examples/embedded.rs`.

### EcphoriaEngine (main entry point)

**Episodic Memory:**
- `ingest(events)` -> stores in DuckDB via pipeline, auto-embeds if provider configured
- `ingest_for_tenant(events, tenant)` -> tenant-scoped ingest (tags events with tenant_id)
- `query_sql(sql)` -> async, spawn_blocking, timeout, max_rows limit, SELECT-only
- `query_by_source(source, limit)` -> filtered event query
- `event_count()` -> total event count

**Semantic Memory:**
- `semantic_upsert(entry)` -> add/update vector entry
- `semantic_search(vector, k)` -> k-NN search, returns scored EntryMetadata results
- `semantic_search_filtered(vector, k, source, event_type)` -> filtered search
- `semantic_delete(id)` -> remove entry
- `semantic_count()` -> entry count
- `embed_text(text)` -> embed via configured provider
- `embed_and_search(text, k, source, event_type)` -> embed + search in one call

**State Memory:**
- `state_get(agent_id, key)` -> get value (cache-first, fallback to SQLite)
- `state_set(agent_id, key, value)` -> set value, returns version
- `state_delete(agent_id, key)` -> delete key
- `state_list_keys(agent_id)` -> list all keys (limited)
- `state_subscribe()` -> broadcast receiver for change notifications

**Sessions:**
- `session_start(session_id, agent_id, parent, metadata)` -> start conversation session
- `session_end(session_id, summary)` -> end session with optional summary
- `session_get(session_id)` -> get session details
- `session_list(agent_id, limit)` -> list sessions for an agent
- `session_recall(session_id)` -> recall all events in a session

**Memory Cognition (the differentiating layer):**
- `memory_add(input)` -> add a memory: dedup / contradiction-supersede / importance (deterministic, no LLM needed)
- `memory_remember(text, scope)` -> distill atomic facts (opt-in LLM extraction; else stored as one memory)
- `memory_search(query, scope, k)` -> hybrid BM25 + vector retrieval (RRF), scoped by tenant/user/agent/session
- `memory_get/all/history/as_of/delete` -> bi-temporal access ("what was true at time T")
- `memory_enforce_decay()` -> forget low-value memories by time-decayed importance
- `backup(dir)` / `restore_from_backup(dir)` -> all four stores (episodic + memories + state + vectors)

**Tenant isolation:** `*_for_tenant` variants of query/state/search/schema/sessions enforce row-level
isolation; `query_sql_for_tenant` rewrites `episodic` references to a per-tenant view via the SQL AST.

**Retention:**
- `enforce_retention()` -> delete old events (per-source policies + default)
- `retention_policies()` -> list per-source policies
- `set_retention_policy(source, days)` -> set per-source retention
- `remove_retention_policy(source)` -> remove per-source policy

**Config:**
- `resolve_secret(name)` -> read secret from env var or _FILE path
- `TenantContext::new(tenant_id)` -> create tenant context for scoped operations

## Testing

- Unit tests: `cargo test -p ecphoria-core` (~211 tests, incl. cognition, hybrid search, tenant isolation, backup/restore, property/fuzz tests for the tenant SQL rewriter + webhook normalizers)
- LocalStorage tests use `tempfile::TempDir` for isolation
- EpisodicStore tests use both in-memory and file-backed DuckDB
- SemanticStore tests use in-memory USearch with dimension=4 for speed, plus save/load persistence test
- StateStore tests use in-memory SQLite with WAL mode
- All tests run without network access
