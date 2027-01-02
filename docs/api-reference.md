# API Reference

Ecphoria exposes multiple protocol interfaces. All access the same underlying engine.

> **This page covers the core surface.** For the authoritative, complete REST contract (including
> memories, graph analytics, attachments, templates, sessions, the agentic runtime, and admin
> endpoints) see [`docs/openapi.yaml`](./openapi.yaml) and the route table in the gateway crate's
> `CLAUDE.md`.

## REST API

Base URL: `http://localhost:8432`

### Authentication

When `gateway.auth_enabled = true`, all `/api/v1/*` endpoints require a Bearer token:

```
Authorization: Bearer <api-key>
```

The API key must match one of the keys in `gateway.api_keys`. Health, metrics, MCP, and cluster endpoints are unauthenticated.

### Health Check

```
GET /health
```

Response:
```json
{
  "status": "ok",
  "version": "0.1.0"
}
```

When the server was started with add-on modules, the body also lists them in registration order
(`"modules": [{"name": "example", "version": "0.1.0"}]`); the key is absent otherwise. A module's
routes live under `/api/v1/modules/<name>/` and follow the authentication, rate-limit and audit
rules of every `/api/v1` route; see [modules.md](modules.md).

### Prometheus Metrics

```
GET /metrics
```

Returns Prometheus text format with counters and histograms:
- `ecphoria_episodic_events_ingested_total` — total events ingested
- `ecphoria_episodic_append_duration_seconds` — ingest latency histogram
- `ecphoria_episodic_queries_total` — total SQL queries executed
- `ecphoria_episodic_query_duration_seconds` — query latency histogram
- `ecphoria_rest_requests_total{endpoint="..."}` — REST requests by endpoint
- `ecphoria_rest_request_duration_seconds{endpoint="..."}` — REST latency by endpoint

### Query

Execute read-only SQL against the episodic store. Only SELECT statements are allowed (enforced by SQL parser). Results are capped at `query.max_rows` (default 10,000).

```
POST /api/v1/query
Content-Type: application/json
```

Request:
```json
{
  "sql": "SELECT * FROM episodic WHERE source = 'my-app' ORDER BY ts DESC LIMIT 10"
}
```

Response:
```json
{
  "rows": [...],
  "count": 10
}
```

### Ingest

Ingest events into episodic memory. When an embedding provider is configured, events are automatically embedded and indexed in semantic memory (batched by `embedding.batch_size`).

```
POST /api/v1/ingest
Content-Type: application/json
```

Request:
```json
{
  "source": "my-app",
  "events": [
    {
      "event_type": "user.signup",
      "user_id": "u1",
      "plan": "pro"
    }
  ]
}
```

Response:
```json
{
  "ingested": 1
}
```

### Webhook Ingest

Ingest from third-party webhook providers (GitHub, Sentry, Slack, PagerDuty).

```
POST /api/v1/webhook/{source}
Content-Type: application/json
```

The payload is normalized into Ecphoria events based on the source.

### Semantic Search

Search across semantic memory by vector similarity.

```
POST /api/v1/search
Content-Type: application/json
```

Request:
```json
{
  "query": "frustrated customer billing issue",
  "vector": [0.1, 0.2, ...],
  "k": 5
}
```

Response:
```json
{
  "results": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440000",
      "content": "Customer complained about billing...",
      "metadata": {"source": "support", "event_type": "ticket.created"},
      "score": 0.92
    }
  ]
}
```

### Agent State

Read and write per-agent key-value state.

```
GET /api/v1/state/{agent_id}/{key}
```

Response:
```json
{
  "agent_id": "support-bot",
  "key": "mood",
  "value": "happy",
  "version": 3
}
```

```
PUT /api/v1/state/{agent_id}/{key}
Content-Type: application/json

"happy"
```

Response:
```json
{
  "version": 4
}
```

## Memory & knowledge base

The cognition layer. Full request/response schemas are in [`openapi.yaml`](./openapi.yaml); this is
the working subset.

### Add a memory

```bash
POST /api/v1/memories
{ "content": "The deploy target is the EKS cluster", "subject": "deploy.target", "user_id": "alice" }
```

`subject` is the contradiction key. Post a different `content` for the same `(scope, subject)` and
the previous version is **superseded**, not overwritten — it stays queryable through history and
as-of. Omit it and the memory is deduplicated by vector similarity instead (when embeddings are
configured), or simply inserted.

#### Typed facts

`metadata.kind` promotes a memory to a typed fact — `decision`, `convention`, `incident`,
`ticket_summary`, `run_lesson`, `flaky_test`, `hotspot`, `finding`, `other` — which gives it a
subject grammar (`incident:<service>:<yyyy-mm-dd>`) and a per-kind schema. Off by default; a
tenant can switch it to `warn` or `strict`, and can require provenance on every write. A write
that does not validate is a **422** listing everything wrong at once. See [facts.md](./facts.md).

```bash
POST /api/v1/memories
{ "subject": "incident:checkout-api:2026-09-14",
  "content": "checkout returned 503 for 40 minutes after the 03:05 deploy",
  "metadata": { "kind": "incident", "service": "checkout-api",
                "occurred_at": "2026-09-14T03:12:00Z", "severity": "sev2",
                "provenance": { "source": "pagerduty", "ref": "PD-4412" } } }
```

The kind is also a column on `memories`, so `WHERE kind = 'incident'` is an indexed predicate over
SQL/PG-wire rather than a JSON extraction per row.

### Search

```bash
POST /api/v1/memories/search
{ "query": "where do we deploy", "k": 5, "user_id": "alice" }
```

Hybrid: BM25 over an inverted index fused with vector k-NN by Reciprocal Rank Fusion, then blended
with importance and recency. Works without an embedding provider (BM25 only).

### History of a subject

```bash
GET /api/v1/memories/history?subject=deploy.target&user_id=alice
```

Every version, oldest first, with the period each was believed. `GET /memories/{id}/history` does
the same from a memory id.

### Bulk import

```bash
POST /api/v1/memories/batch
{ "memories": [ { "content": "...", "subject": "..." }, ... ] }
```

Up to 10 000 per request, applied in order. Same cognition as `POST /memories` — a later memory in
the batch can supersede an earlier one — but batched embeddings and writes make it roughly 4.8×
faster. In cluster mode it falls back to per-memory Raft replication.

### Documents

```bash
POST /api/v1/documents
{ "path": "docs/runbook.md", "content": "# Runbook\n\n## Failover\n...",
  "valid_from": "2026-07-18T22:43:46Z" }
```

Splits the Markdown on its heading hierarchy and stores one memory per section, addressed by its
heading trail. Re-posting the same `path` supersedes the sections whose text changed, confirms the
rest, and expires any that vanished. Returns
`{ path, chunks, inserted, superseded, confirmed, removed }`.

This route cannot state an audience or facets: it is a content-only update. A document that
already exists keeps its current ACL and facets (a restricted document stays restricted with the
same principals); a new one is created unrestricted with no facets. Use `/documents/batch` or
`/documents/acl` to set them.

Pass `valid_from` — the source commit date — so the timeline reflects when the documentation
changed rather than when the import ran. See [Knowledge base](./knowledge-base.md).

### Documents API (batch, permissions, search, read)

```bash
POST /api/v1/documents          # writer/admin; {path, content, project?, valid_from?, metadata?}; a one-item batch (replicated), content-only: keeps an existing document's acl + facets, flat response
POST /api/v1/documents/batch    # writer/admin; {project, documents:[{path, content, valid_from?, acl?, facets?, metadata?}]}
POST /api/v1/documents/acl      # writer/admin; {project, updates:[{path, acl}]}  (null = unrestricted, [] = nobody)
POST /api/v1/documents/expire   # writer/admin; {project, paths:[...]}
POST /api/v1/documents/search   # reader/service/admin; {project, query, k<=20, filters?, principals?}
POST /api/v1/documents/read     # reader/service/admin; {project, path, section?, filters?, principals?}
GET  /api/v1/documents/stats    # counts by source/container, restricted documents (a reader counts only unrestricted documents)
POST /api/v1/documents/prune    # now needs path_prefix or whole_project:true
```

A document is a set of `chunk` memories addressed `path#Heading > Sub`. Path identity in the store is
case-insensitive; the original case is returned. An unchanged reload writes nothing; a changed ACL
or facet on identical text is updated in place (same row ids, stored vectors kept) and is effective
immediately in both the lexical and vector arms. More than 500 documents gives 400
`TOO_MANY_DOCUMENTS`; a bad document goes to `errors` without failing the batch. In cluster mode the
rows replicate through Raft (`MemoryUpsert`). Errors use the standard envelope with UPPERCASE codes.
MCP: `search_documents`, `read_document`, `context_pack` (read-only tools, available to service
keys; a reader key cannot POST to `/mcp`).

The search and read routes take the reader's **principals** from the body (`principals`) or the
`X-Ecphoria-Principals` header (comma-separated; the body wins). Only a `service` or `admin` key may
assert principals, any other role gets 403 `PRINCIPALS_NOT_ALLOWED`; with no principals only
unrestricted documents are visible, which is all a `reader` key ever sees. `filters` narrows by `sources`, `containers`, `langs`,
`labels`, `modified_after` / `modified_before` and `path_prefix`, and is applied inside both arms
(not after the cut), so a narrow filter still returns `k` hits when `k` visible sections exist.
The SQL and PG-wire paths cannot assert principals. See [security.md](./security.md).

`search` answers `{"mode": "hybrid" | "lexical", "hits": [{path, section, ordinal, excerpt, score,
title, url, source, container, modified_at}]}`; `mode` is `lexical` when no embedding provider is
available. The default lexical profile stems English; `memory.lexical.profile = "multilingual"`
indexes per language (see [deployment.md](./deployment.md#multilingual-search)). Note that stage
two of the lexical arm (the in-process scoring of the FTS5 candidates) still tokenizes with the
default profile's English-minded rules, so under `multilingual` a French inflection can be a
candidate without being rescored as a match.

### Re-embedding after a model change

```bash
POST /api/v1/admin/memory/reembed   # admin; {"limit": 1000, "cursor": "<next_cursor>"}
# -> {"reembedded": 1000, "scanned": 1000, "page_size": 1000, "complete": false, "next_cursor": "…"}
```

One call is one page, in `(created_at, id)` order after `cursor`; post `next_cursor` back until
`complete` is `true`. `limit` is clamped to 1-10000. A memory whose embedding failed is skipped and
the cursor moves past it, so a walk always ends; an unparseable cursor is 400 `INVALID_CURSOR`.
A re-embedding replaces the stored vector, which also invalidates the saved vector index (it is
re-saved on the next periodic save; see [deployment.md](./deployment.md#memory--vector-index)).

### Upsert on your own identifier

```bash
PUT /api/v1/memories/by-external-id
{ "external_id": "PROJ-42", "source": "jira", "content": "Invoices are immutable once sent" }
```

For importers, connectors and webhooks. A redelivery, a rerun or a restarted sync must converge on
**one** memory per source record — so the identifier maps to a stable subject
(`ext:{source}:{external_id}` unless you pass your own). Unchanged content confirms the existing
memory (`outcome: confirmed`); changed content supersedes it. No duplicate rows, no client-side
bookkeeping.

### Propose instead of write

```bash
POST /api/v1/memories?status=pending      # → { "id": "...", "status": "pending" }
GET  /api/v1/pending                      # → { "items": [...], "count": N }
POST /api/v1/pending/{id}/accept
POST /api/v1/pending/{id}/reject
```

Some clients may contribute to memory without deciding what is true — an agent, most obviously: one
that writes directly can talk itself into anything on the next run. A proposal is stored `pending`,
which retrieval never reads (every read path filters `state = 'active'`), so it is invisible until
someone accepts it. Accepting runs the **normal** cognition path, so it supersedes what it
contradicts like any other write. Rejecting keeps the row, expired, with the decision in its
metadata — a judgement is evidence, and deleting it loses that.

### Context pack

```bash
POST /api/v1/context-pack
{ "query": "fix the invoice rounding", "paths": ["src/billing/**"],
  "kinds": ["convention", "incident"], "budget_tokens": 4000 }
```

One bounded answer instead of three retrieval calls. Runs hybrid retrieval, splits the result into
`memories` (what is true) and `incidents` (what went wrong), keeps only the kinds asked for and the
memories whose `metadata.paths` overlap the task's allowed paths, then cuts to the token budget —
highest-ranked first, so truncation drops the least relevant. `tokens_estimated` is what was kept
and `truncated` says whether anything was dropped: the budget is a ceiling, never a target.

### Multi-tenant clients

A client serving several tenants with one credential can select the tenant per request:

```bash
curl -H "X-Ecphoria-Tenant: billing-api" ...
```

A tenant-scoped token still wins — the header only chooses when the credential itself does not.
`POST /api/v1/admin/tenants { "name": "billing-api" }` confirms a tenant exists and that the
credential may write to it, before any data is sent.

The header also pins the tenant of **MCP** (`POST /mcp`): for every tool it is a hard scope that a
`tenant_id` argument cannot override, so an orchestrator holding one admin key (`<token>@:admin`,
no tenant) can give each caller exactly one project. The by-id operations — `GET`/`PATCH`/`DELETE
/memories/{id}`, `/history`, `/provenance`, `/feedback` and the MCP tools `update_memory`,
`delete_memory`, `memory_history`, `memory_provenance`, `memory_feedback` — act only when the
memory belongs to that tenant; another tenant's id answers `404` / `memory not found`, never
"forbidden", so its existence is not revealed. Without a tenant-bound credential or header, an MCP
by-id call falls back to its own `tenant_id` argument; with neither, it is unscoped (single-tenant
deployments). A key may also be bound to a tenant (`<token>@<tenant>:<role>`), which always wins.

### Provenance and feedback

```bash
GET  /api/v1/memories/{id}/provenance    # source events + supersession chain
POST /api/v1/memories/{id}/feedback      # { "verdict": "helpful" | "wrong" | "obsolete" }
GET  /api/v1/memories/watch              # WebSocket CDC stream
```

## Agent runtime

```bash
POST /api/v1/agents/run
{ "agent_id": "assistant", "question": "...", "max_turns": 8, "background": true }
```

`background: true` returns `202 Accepted` with a run id plus `status_url` and `trace_url` to poll.
Use it: the inline form runs the whole LLM↔tool loop inside the request, which exceeds the server's
30-second request timeout on any real multi-turn run.

```bash
GET  /api/v1/runs/{id}          # status, input, result, cursor
GET  /api/v1/runs/{id}/trace    # the journalled step-by-step trace
POST /api/v1/runs/{id}/cancel
POST /api/v1/runs/{id}/approve  # human-in-the-loop
```

## Cluster Endpoints

Available when `cluster.enabled = true`.

### Cluster Status

```
GET /cluster/status
```

Response:
```json
{
  "node_id": 1,
  "state": "Leader",
  "current_leader": 1,
  "current_term": 3,
  "last_log_index": 42,
  "last_applied": 42,
  "membership": "..."
}
```

### Leader Forwarding

A write (POST, PUT, DELETE) that arrives at a follower is **proxied to the leader**, and the
leader's response is returned unchanged. A client talking to a Service therefore never sees a
redirect it has to handle. The hop is marked so two followers cannot bounce a request between them
during an election, and `ecphoria_leader_forward_total{outcome}` counts it.

This requires `cluster.peer_http` (the Helm chart sets it). Without it, a follower answers:

```json
{
  "error": "not_leader",
  "leader_id": 1,
  "message": "This node is not the leader. Retry on the leader node, or configure cluster.peer_http…"
}
```

with status **307 and no `Location` header** — the node knows the leader's Raft address, not its
HTTP one, and inventing a URL would send clients somewhere that may not answer. An ordinary HTTP
client cannot follow that, so the caller must implement leader discovery itself.

GET requests (reads) are always served locally from the follower's engine for low-latency reads.

### Raft RPC Endpoints (Internal)

These are used for inter-node Raft communication and should not be called by clients:

- `POST /raft/append` — AppendEntries RPC
- `POST /raft/vote` — RequestVote RPC
- `POST /raft/snapshot` — InstallSnapshot RPC

## PostgreSQL Wire Protocol

Ecphoria speaks the PostgreSQL wire protocol on port 5432. Connect with any PostgreSQL client.

```bash
psql -h localhost -p 5432
```

Connection limit is configurable via `gateway.max_pg_connections` (default 256). Excess connections are rejected.

### Supported SQL

Only SELECT queries are allowed via the SQL validation layer:

```sql
-- Query events
SELECT * FROM episodic
WHERE source = 'app'
ORDER BY ts DESC
LIMIT 100;

-- Count events
SELECT count(*) FROM episodic WHERE source = 'app';

-- Filter by time range
SELECT * FROM episodic
WHERE ts >= '2026-01-01T00:00:00Z'::TIMESTAMPTZ
ORDER BY ts ASC;

-- Aggregate by source
SELECT source, count(*) as cnt
FROM episodic
GROUP BY source
ORDER BY cnt DESC;
```

## MCP (Model Context Protocol)

Ecphoria includes a built-in MCP server at `/mcp` using Streamable HTTP transport, advertising 28
tools. Any MCP client connects — see [Connect an editor](./connect-claude.md) for Claude Code,
OpenCode and Claude Desktop configuration.

`resources/read` and `prompts/get` are not implemented: resources and prompts are enumerable but not
fetchable.

### Configuration

Add to Claude Desktop, VS Code, Cursor, or any MCP client:

```json
{
  "mcpServers": {
    "ecphoria": {
      "url": "http://localhost:8432/mcp"
    }
  }
}
```

### Resources

| URI | Description |
|-----|-------------|
| `ecphoria://episodic` | Append-only event store |
| `ecphoria://semantic` | Vector embedding store |
| `ecphoria://state` | Agent key-value state |

### Tools

The MCP server advertises a broader tool set than shown here (query/ingest/search/state/embed, plus
sessions and the memory + graph tools). Call `tools/list` for the authoritative, current list.

| Tool | Description | Parameters |
|------|-------------|------------|
| `query` | Execute SQL query | `sql` (string) |
| `ingest` | Ingest events | `source` (string), `events` (array) |
| `search` | Semantic search | `text` (string), `k` (number) |
| `get_state` | Get agent state | `agent_id` (string), `key` (string) |
| `set_state` | Set agent state | `agent_id` (string), `key` (string), `value` (any) |
| `embed` | Compute embedding | `text` (string) |
| `add_memory` / `search_memory` / `get_memories` / `memory_history` / `delete_memory` / `remember` | Cognition memory tools | see `tools/list` |
| `link_memory` / `graph_neighbors` | Knowledge-graph tools | see `tools/list` |

### Prompts

| Prompt | Description |
|--------|-------------|
| `analyze_events` | Analyze recent events for a given source |
| `summarize_state` | Summarize current agent state |

## LLM Proxy

OpenAI-compatible endpoint with automatic RAG enrichment from episodic memory.

```
POST /v1/chat/completions
Content-Type: application/json
```

Request (same as OpenAI API):
```json
{
  "model": "claude-sonnet-4-20250514",
  "messages": [
    {"role": "user", "content": "What happened with customer u1?"}
  ]
}
```

Ecphoria automatically:
1. Extracts the last user message
2. Queries episodic memory for recent relevant events
3. Prepends context to the system prompt
4. Determines the LLM provider from the model name
5. Forwards the enriched request to the provider

Provider detection:
- `gpt-*`, `o1-*`, `o3-*` → OpenAI
- `claude-*` → Anthropic
- All others → Ollama (local inference)

## CLI Commands

```bash
ecphoria status                          # Server health check
ecphoria query "SELECT ..."              # Execute SQL (incl. SELECT ... FROM memories)
ecphoria ingest --source X --file Y      # Bulk ingest events from a JSON array / object / JSON Lines file
ecphoria export --entity ID              # GDPR data export
ecphoria export --to obsidian --path DIR # Export memories to an Obsidian vault
ecphoria import --from git --path REPO [--watch]      # Markdown from a repo, chunked, commit dates as valid-time
ecphoria import --from github --path owner/repo       # Backfill closed issues + PRs (GITHUB_TOKEN)
ecphoria import --from obsidian --path DIR [--watch]  # Import a vault (live sync with --watch)
ecphoria backup                          # Trigger a server-side backup (to the data dir)
ecphoria restore --path <dir>            # Restore from a server-local backup dir (DESTRUCTIVE)
```

See `ecphoria --help` for the full command set (retention, audit, tenant, memory, reindex, rebalance).

### Global Options

| Option | Env Var | Default | Description |
|--------|---------|---------|-------------|
| `--url` | `ECPHORIA_URL` | `http://localhost:8432` | Server URL |

## Error Responses

The REST API returns errors in one envelope; `code` is a stable UPPERCASE token to branch on,
`message` is for people, and `request_id` is the id to quote when reporting a problem:

```json
{
  "error": {
    "code": "VALIDATION_FAILED",
    "message": "what went wrong, every problem at once where there are several",
    "request_id": "c4f0…"
  }
}
```

The one exception is the leader-forwarding `not_leader` body (see
[Leader Forwarding](#leader-forwarding)), which predates the envelope.

HTTP status codes:
- `200` — Success
- `307` — A follower with no `cluster.peer_http` configured cannot proxy a write and answers `not_leader` with no `Location` (see Leader Forwarding)
- `400` — Bad request (malformed JSON, invalid parameters)
- `401` — Unauthorized (missing or invalid API key)
- `403` — Forbidden (insufficient permissions)
- `404` — Not found
- `408` — Request Timeout (query exceeded `query.timeout_ms`)
- `422` — Unprocessable entity (valid JSON, invalid semantics — a non-SELECT SQL query, or a
  memory that fails its tenant's governance rules: `code: VALIDATION_FAILED`, `message` listing
  every problem, see [facts.md](./facts.md))
- `500` — Internal server error
- `503` — Service Unavailable (no leader elected yet)
- `504` — Gateway Timeout: the request outlived its deadline. Body is the standard envelope with
  `code: REQUEST_TIMEOUT`. The default deadline is 30 s; document writes (`/documents/batch`,
  `/acl`, `/expire`, `/prune`) have their own, `gateway.documents_timeout_secs` (default 300 s).
  A timed-out write may still complete: re-send it, it is idempotent
