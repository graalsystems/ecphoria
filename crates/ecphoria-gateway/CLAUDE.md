# ecphoria-gateway

## Responsibility

Protocol layer. Translates external protocols (PostgreSQL wire, REST, gRPC, MCP,
LLM proxy) into calls on `ecphoria_core::EcphoriaEngine`. Also handles authentication
(API keys, JWT HS256, OIDC RS256), leader forwarding (cluster mode), and Raft RPC routing.

## Implementation Status

| Component | Status | Details |
|-----------|--------|---------|
| REST API | **Working** | axum router with health/query/ingest/search/state/webhook/session/retention endpoints, 16MB body limit, 10K event batch limit, Prometheus metrics per endpoint, X-Request-Id correlation |
| HTTP Server | **Working** | Binds port, graceful shutdown, configurable deadline (`request_timeout_secs` 30; document writes `documents_timeout_secs` 300; 504 JSON `REQUEST_TIMEOUT`), optional TLS (`gateway.tls`, `tls.rs`: https only, cert reload every 30 s; the gRPC port serves TLS with the same certificate + reload, h2 only), CORS-aware, CORS (restrictive when auth enabled), tracing |
| PG Wire | **Working** | pgwire SimpleQuery + ExtendedQuery, full type mapping (20+ DuckDB types -> PG OIDs), connection limit (Semaphore, default 256) |
| MCP Server | **Working** | **Streamable HTTP** at /mcp: POST (JSON-RPC; initialize returns `Mcp-Session-Id`) + GET (server→client SSE keep-alive) → native Claude Code **and** Claude Desktop. initialize, tools/list (28 tools), tools/call, resources/list, prompts/list. Authenticated when `auth_enabled`. See docs/connect-claude.md |
| MCP tools | **Working** | 28 tools: query (incl. `SELECT … FROM memories`), ingest, get_state, set_state, search, embed, start/end/recall_session + **memory** (add_memory, search_memory, get_memories [filters+offset], memory_history, delete_memory, update_memory, memory_scopes, remember) + **graph** (link_memory, graph_neighbors) + **cognition/analytics** (memory_provenance, memory_feedback, list_contradictions, graph_centrality, graph_path, graph_communities) + **documents** (search_documents, read_document, context_pack) |
| gRPC | **Working** | tonic Query/Ingest/Search/State/Health **+ memory (add/search/get [filters+offset]/update/delete/scopes/provenance) + sessions (start/end/recall) + graph (centrality/path/communities, tenant-scoped, optional as-of)** RPCs, 16MB max message. **Typed payloads** (`google.protobuf.Struct`/`Value` for rows/events/metadata/state values — not JSON-in-string). **Authenticated** (Bearer JWT in metadata) + **tenant-scoped** when auth_enabled |
| LLM proxy | **Working** | /v1/chat/completions with auto-RAG (semantic + episodic + **tenant-scoped user memories**), semantic response cache, multi-provider (OpenAI/Ollama/Anthropic), **multi-turn tool-use** (assistant `tool_calls` + `role:"tool"` results → Anthropic `tool_use`/`tool_result`), **SSE streaming** incl. tool-call deltas |
| Auth | **Working** | API key, JWT HS256, OIDC RS256 (JWKS), RBAC, per-key rate limiting, **durable (file-backed) audit log**, and **tenant isolation enforced on all read paths** (SQL/memories/semantic/state/schema/sessions) across REST + MCP + proxy + gRPC |
| OIDC | **Working** | RS256 JWKS validation, configurable issuer/audience/role_claim, auto-refresh with TTL cache |
| Cluster routes | **Working** | /raft/append, /raft/vote, /raft/snapshot (inter-node RPC), /cluster/status |
| Leader forwarding | **Working** | A follower **proxies** a write to the leader (`cluster.peer_http` maps node id → HTTP base URL; the chart fills it) and returns its answer, so an ordinary client behind a Service works. Loop-guarded with `x-ecphoria-leader-forwarded`. Without the mapping: a 307 naming the leader by id and no `Location`, which no HTTP client can follow. Reads are served locally |
| Prometheus | **Working** | /metrics endpoint with Raft metrics, LLM cache hit/miss counters |

## REST Routes

| Method | Path | Handler | Auth | Status |
|--------|------|---------|------|--------|
| GET | `/health` | health check | No | **Working** |
| GET | `/ready` | readiness probe | No | **Working** |
| GET | `/ui` | embedded admin console (HTML; graal design-system CSS inlined at first use, `data-theme` + theme link only when `[ui]` is set) | No | **Working** |
| GET | `/ui/theme.css` | deployment theme from `[ui] theme_css` (`text/css`; 404 when unset) | No | **Working** |
| GET | `/metrics` | Prometheus metrics | No | **Working** |
| POST | `/api/v1/query` | SQL query via DuckDB | Yes* | **Working** |
| POST | `/api/v1/ingest` | event ingestion (tenant-aware) | Yes* | **Working** |
| POST | `/api/v1/webhook/{source}` | webhook ingestion (HMAC-verified if `webhook_secret` set) | Yes* | **Working** |
| POST | `/api/v1/search` | semantic vector search | Yes* | **Working** |
| POST | `/api/v1/embed-and-search` | embed text + search | Yes* | **Working** |
| GET | `/api/v1/state/{agent_id}/{key}` | get state | Yes* | **Working** |
| PUT | `/api/v1/state/{agent_id}/{key}` | set state | Yes* | **Working** |
| GET | `/api/v1/state/{agent_id}/watch` | WebSocket state watcher | Yes* | **Working** |
| POST | `/api/v1/sessions` | start session | Yes* | **Working** |
| POST | `/api/v1/sessions/{id}/end` | end session | Yes* | **Working** |
| GET | `/api/v1/sessions/{id}/recall` | recall session events | Yes* | **Working** |
| POST | `/api/v1/sessions/{id}/distill` | consolidate a session's events into memory | Yes* | **Working** |
| GET | `/api/v1/schema/sources` | list event sources | Yes* | **Working** |
| GET | `/api/v1/schema/agents` | list agent IDs | Yes* | **Working** |
| POST | `/api/v1/admin/retention` | enforce retention | Yes* | **Working** |
| GET/PUT | `/api/v1/admin/retention/policies` | CRUD retention policies | Yes* | **Working** |
| POST | `/api/v1/admin/backup` | trigger backup | Yes* | **Working** |
| POST | `/api/v1/admin/reindex` | re-embed unembedded events + rebuild FTS; **paged** (`{"cursor","page_size"}` → `next_cursor`/`complete`, ~15 s per call) | Yes* | **Working** |
| DELETE | `/api/v1/admin/tenants/{tenant_id}` | GDPR erasure (all stores) | Yes* (admin) | **Working** |
| DELETE | `/api/v1/admin/users/{user_id}` | GDPR erasure by user (memories + vectors, tenant from token) | Yes* (admin) | **Working** |
| GET | `/api/v1/memories/{id}/provenance` | memory → source events + supersession chain | Yes* | **Working** |
| POST | `/api/v1/agents/run` | run an agent; `{"background": true}` → `202 Accepted` + run id to poll (the inline form exceeds the 30 s request timeout on any real run) | Yes* | **Working** |
| POST | `/api/v1/documents` | ingest one Markdown document as heading-addressed sections (chunk + supersede + sweep, server-side); `valid_from` = source commit date | Yes* | **Working** |
| POST | `/api/v1/documents/batch` | batch ingest (≤500 documents) with facets/ACL/metadata; per-document `errors`; replicated through Raft; writer/admin | Yes* | **Working** |
| POST | `/api/v1/documents/acl` | set a document's audience in place (`null` = unrestricted, `[]` = nobody); writer/admin | Yes* | **Working** |
| POST | `/api/v1/documents/expire` | expire documents by path; writer/admin | Yes* | **Working** |
| POST | `/api/v1/documents/search` | ACL-filtered document search (`k` ≤ 20, `filters`); service/admin | Yes* | **Working** |
| POST | `/api/v1/documents/read` | re-assemble one document (optional `section`); service/admin | Yes* | **Working** |
| GET | `/api/v1/documents/stats` | counts by source/container, restricted count | Yes* | **Working** |
| GET | `/api/v1/memories/history` | version history by **subject** (`?subject=…`), not by id — what an agent tool actually holds | Yes* | **Working** |
| POST | `/api/v1/memories/batch` | bulk memory import (≤10k/request; batched embeddings + DuckDB Appender, ~4.8× faster than a loop over `/memories`) | Yes* | **Working** |
| POST | `/api/v1/memories/{id}/feedback` | feedback loop (helpful/wrong/obsolete) | Yes* | **Working** |
| GET | `/api/v1/memories/watch` | WebSocket memory CDC stream (upserted/superseded/expired) | Yes* | **Working** |
| GET | `/api/v1/memories/edges` | list all knowledge-graph edges (bulk view / Obsidian export) | Yes* | **Working** |
| GET | `/api/v1/memories/graph/centrality` | degree + PageRank per node (`?as_of` temporal, `?limit`) | Yes* | **Working** |
| GET | `/api/v1/memories/graph/path` | shortest directed path (`?src&dst&as_of`) | Yes* | **Working** |
| GET | `/api/v1/memories/graph/communities` | community detection (connected components, `?as_of`) | Yes* | **Working** |
| GET | `/api/v1/memory-templates` | list built-in memory templates | Yes* | **Working** |
| POST | `/api/v1/memories/from-template` | create a memory from a template + fields | Yes* | **Working** |
| GET | `/public` · `/public/memories` | opt-in UNAUTH read-only published memories (HTML/JSON) | No | **Working** |
| POST | `/api/v1/attachments` | upload a multimodal blob (body=bytes; `?memory_id&filename&caption`) | Yes* | **Working** |
| GET | `/api/v1/attachments` | list attachments (`?memory_id`) | Yes* | **Working** |
| GET/DELETE | `/api/v1/attachments/{id}` | download bytes (stored Content-Type) / delete | Yes* | **Working** |
| POST | `/api/v1/attachments/search-image` | image-similarity search (body=query image; needs image embedder) | Yes* | **Working** |
| POST/GET | `/api/v1/memories/grants` | cross-scope sharing: grant/list read access (grantee→grantor, tenant-strict) | Yes* | **Working** |
| DELETE | `/api/v1/memories/grants/{id}` | revoke a grant | Yes* | **Working** |
| GET | `/api/v1/memories/contradictions` | HITL review queue (subjects with >1 active memory) | Yes* | **Working** |
| POST | `/api/v1/memories/contradictions/resolve` | resolve a contradiction (keep one, supersede rest) | Yes* | **Working** |
| GET | `/api/v1/admin/audit` | query audit log | Yes* | **Working** |
| POST | `/mcp` | MCP JSON-RPC (Streamable HTTP; session id) | No* | **Working** |
| GET | `/mcp` | MCP server→client SSE stream | No* | **Working** |
| POST | `/v1/chat/completions` | LLM proxy with auto-RAG + cache + SSE streaming | No* | **Working** |
| POST | `/v1/embeddings` | OpenAI-compatible embeddings (configured provider) | No* | **Working** |
| POST | `/v1/messages` | native Anthropic Messages API + auto-RAG (passthrough) | No* | **Working** |
| GET | `/cluster/status` | Raft cluster metrics | No | **Working** |
| POST | `/raft/append` | Raft AppendEntries RPC | No | **Working** |
| POST | `/raft/vote` | Raft RequestVote RPC | No | **Working** |
| POST | `/raft/snapshot` | Raft InstallSnapshot RPC | No | **Working** |

*Auth required only when `gateway.auth_enabled = true`.

## Testing

- `cargo test -p ecphoria-gateway` (~157 tests, incl. gRPC tenant isolation + proxy tool-use translation + webhook signature schemes + SSRF guard)
- Integration tests in `tests/integration/` (12 tests covering sessions, schema, MCP, batch limits, retention)
- Gateway lifecycle tests verify start/shutdown with port 0
- Auth middleware tests verify API key, JWT, RBAC, rate limiting
- OIDC tests verify JWKS URI construction, config deserialization
- Semantic cache tests verify exact-match and vector similarity
