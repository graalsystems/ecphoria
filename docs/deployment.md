# Deployment Guide

## Deployment Modes

| Mode | Command | Best For |
|------|---------|----------|
| Docker | `docker run` | Development, single-node production |
| Docker Compose | `docker compose up` | Teams, development with full stack |
| Docker Compose Cluster | `docker compose -f deploy/docker-compose.cluster.yml up` | Local 3-node HA testing |
| Kubernetes | `helm install ecphoria deploy/helm/ecphoria/` | Production, high availability |
| Binary | `./ecphoria-server` | Embedded, custom deployments |

## Docker (Standalone)

```bash
docker run -d \
  --name ecphoria \
  -p 5432:5432 \
  -p 8432:8432 \
  -v ecphoria-data:/data \
  ghcr.io/graalsystems/ecphoria:latest
```

The Docker image includes a built-in HEALTHCHECK on the `/health` endpoint.

### Volumes

| Path | Purpose |
|------|---------|
| `/data` | All persistent data: DuckDB episodic database, USearch vector index, SQLite state DB |

### Ports

| Port | Protocol | Purpose |
|------|----------|---------|
| 5432 | TCP | PostgreSQL wire protocol |
| 8432 | HTTP | REST API, MCP server, LLM proxy, Prometheus metrics, health checks |
| 9432 | HTTP/2 | gRPC |
| 9433 | HTTP | Raft inter-node RPC (cluster mode only) |

## Docker Compose (Full Stack)

```bash
git clone https://github.com/graalsystems/ecphoria.git
cd ecphoria
docker compose up -d
```

Services:
- **ecphoria** — Context lake server
- **minio** — S3-compatible object storage (ports 9000, 9001)
- **minio-init** — One-shot bucket creation
- **ollama** — Local embedding model server (port 11434)

First-time setup for embeddings:

```bash
docker exec ecphoria-ollama-1 ollama pull nomic-embed-text
```

## Docker Compose (3-Node Cluster)

Test a Raft cluster locally:

```bash
docker compose -f deploy/docker-compose.cluster.yml up -d
```

This starts:
- **ecphoria-1** (node_id=1, leader candidate) on port 8432
- **ecphoria-2** (node_id=2) on port 8433
- **ecphoria-3** (node_id=3) on port 8434
- **ollama** — shared embedding server

Check cluster status:

```bash
curl http://localhost:8432/cluster/status
# {"node_id":1,"state":"Leader","current_leader":1,"current_term":1,...}
```

A write that lands on a follower is **forwarded to the leader** and the leader's answer is
returned, so a client behind a Service does not have to know or care which node it reached:

```bash
curl -X POST http://localhost:8433/api/v1/ingest -d '...'   # a follower
# 200 — served by the leader, proxied back
```

This needs `cluster.peer_http` (the Helm chart sets it), because Raft only knows a peer's *Raft*
address and that is not where its REST API lives. Without the mapping the follower answers a 307
naming the leader by id and **with no `Location`**, which no HTTP client can follow — behind a
Service, that means (N-1)/N of writes fail for an ordinary client:

```bash
# 307 {"error":"not_leader","leader_id":1,"message":"..."}
```

## Kubernetes (Helm)

### Quick Start

```bash
helm install ecphoria deploy/helm/ecphoria/ \
  --set replicaCount=3 \
  --set config.embedding.ollamaUrl=http://ollama:11434
```

### Architecture

The Helm chart deploys a StatefulSet with automatic cluster configuration:

```
StatefulSet (3 replicas)
  ecphoria-0 (node_id=1) ─┐
  ecphoria-1 (node_id=2) ─┤── Raft consensus via headless service DNS
  ecphoria-2 (node_id=3) ─┘

Service (ClusterIP)       → load-balanced client reads
Headless Service          → direct pod-to-pod Raft RPCs
PodDisruptionBudget       → min 2 pods during rolling updates
ServiceMonitor (optional) → Prometheus scraping
```

Each pod automatically:
1. Derives its `node_id` from the StatefulSet ordinal (ecphoria-0 → node_id=1)
2. Discovers peers via headless service DNS (`ecphoria-1.ecphoria-headless.namespace.svc.cluster.local:9433`)
3. Forms a Raft cluster and elects a leader

### Production Values

```yaml
# values-production.yaml
replicaCount: 3

image:
  repository: ghcr.io/graalsystems/ecphoria
  tag: "0.1.0"

config:
  storage:
    engine: local
  memory:
    episodic:
      dbPath: /data/episodic.duckdb
    semantic:
      indexDir: /data/vectors
    state:
      dbPath: /data/state.db
  gateway:
    authEnabled: true
    apiKeys:
      - "your-secret-api-key"
  cluster:
    enabled: true
  embedding:
    provider: ollama
    model: nomic-embed-text
    ollamaUrl: "http://ollama.default.svc.cluster.local:11434"

persistence:
  enabled: true
  storageClass: gp3
  size: 50Gi

resources:
  requests:
    cpu: "2"
    memory: "4Gi"
  limits:
    cpu: "4"
    memory: "8Gi"

serviceMonitor:
  enabled: true
  interval: 15s

podDisruptionBudget:
  enabled: true
  minAvailable: 2
```

Install:

```bash
helm install ecphoria deploy/helm/ecphoria/ -f values-production.yaml
```

### Helm Values Reference

| Value | Default | Description |
|-------|---------|-------------|
| `replicaCount` | `3` | Number of Ecphoria nodes |
| `image.repository` | `ghcr.io/graalsystems/ecphoria` | Docker image |
| `image.tag` | `latest` | Image tag |
| `config.cluster.enabled` | `true` | Enable Raft consensus |
| `config.memory.lexical.profile` / `languages` / `defaultLanguage` | `default` / `[fr, en]` / `""` | [Lexical profile](#multilingual-search) |
| `config.memory.cognition.dbPath` | `/data/memories.duckdb` | Explicit, so the cognition store never resolves against the read-only root |
| `config.embedding.dimension` / `queryPrefix` / `documentPrefix` | `768` / `""` / `""` | Embedding vector size and prefixes (`ECPHORIA_EMBEDDING__*`) |
| `config.gateway.tls.existingSecret` | `""` | Secret with `tls.crt` + `tls.key`: [Gateway TLS](#gateway-tls) |
| `config.gateway.requestTimeoutSecs` / `documentsTimeoutSecs` | `30` / `300` | HTTP deadlines |
| `config.gateway.authEnabled` | `false` | Enable API key auth |
| `config.gateway.apiKeys` | `[]` | List of valid API keys |
| `config.gateway.mcpEnabled` | `true` | Enable the MCP server |
| `config.gateway.llmProxyEnabled` | `false` | Enable the `/v1/*` LLM proxy |
| `config.gateway.allowInsecure` | `false` | Opt out of the secure-by-default guard |
| `config.gateway.oidc.enabled` | `false` | Enable OIDC (RS256/JWKS) auth |
| `config.gateway.jwtSecretExistingSecret` | `""` | Name of a Secret (key `jwt-secret`) for JWT HS256 |
| `config.embedding.provider` | `ollama` | Embedding provider (the *server* default is `none` = BM25-only; the chart sets `ollama`) |
| `config.embedding.ollamaUrl` | `http://ollama:11434` | Ollama server URL |
| `persistence.enabled` | `true` | Enable persistent volumes |
| `persistence.size` | `10Gi` | Volume size per node |
| `persistence.storageClass` | `""` | Storage class (default: cluster default) |
| `service.type` | `ClusterIP` | Service type |
| `serviceMonitor.enabled` | `false` | Enable Prometheus ServiceMonitor |
| `podDisruptionBudget.enabled` | `true` | Enable PDB |
| `podDisruptionBudget.minAvailable` | `2` | Minimum available pods |

> The chart also exposes the full set of advanced `config.gateway.*` tuning keys — `cdcSinkUrl`,
> `publishEnabled`/`publishTenant`, `webhookSecrets`/`webhookRequireSignature`, `rateLimitPerKey`,
> `corsOrigins`, `requireTenant`, `auditDbPath`, `maxPgConnections`, `llmCacheSimilarity`,
> `toolGatewayAllowPrivateNetworks`, and the `oidc.*` block. Each is optional (empty/`0`/`false` emits
> no env var) and maps 1:1 to the [Gateway — security & advanced](#gateway--security--advanced) env
> vars below. See `deploy/helm/ecphoria/values.yaml` for the complete list.

## Configuration Reference

Ecphoria loads configuration from three sources (in order of precedence):

1. **Built-in defaults** — sensible defaults for local development
2. **`ecphoria.toml`** — file in the working directory
3. **Environment variables** — prefixed with `ECPHORIA_`, nested with `__`

### Server

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `gateway.listen` | `ECPHORIA_GATEWAY__LISTEN` | `0.0.0.0:8432` | HTTP listen address |
| `gateway.pg_listen` | `ECPHORIA_GATEWAY__PG_LISTEN` | `0.0.0.0:5432` | PG wire listen address |
| `gateway.grpc_listen` | `ECPHORIA_GATEWAY__GRPC_LISTEN` | `0.0.0.0:9432` | gRPC listen address |
| `gateway.mcp_enabled` | `ECPHORIA_GATEWAY__MCP_ENABLED` | `true` | Enable MCP server |
| `gateway.llm_proxy_enabled` | `ECPHORIA_GATEWAY__LLM_PROXY_ENABLED` | `false` | Enable LLM proxy |
| `gateway.auth_enabled` | `ECPHORIA_GATEWAY__AUTH_ENABLED` | `false` | Enable API key authentication |
| `gateway.max_pg_connections` | `ECPHORIA_GATEWAY__MAX_PG_CONNECTIONS` | `256` | Max concurrent PG wire connections |
| `gateway.pg_handshake_timeout_secs` | `ECPHORIA_GATEWAY__PG_HANDSHAKE_TIMEOUT_SECS` | `10` | Seconds a PG connection may take to authenticate before it is closed. Bounds the cheapest denial there is — open `max_pg_connections` sockets and say nothing. Applies to the handshake only; 0 disables it |

### Gateway — security & advanced

All optional; empty / `0` / `false` means "off / use default". Comma-separated lists (`api_keys`,
`cors_origins`, `webhook_secrets`) accept either a TOML array or a single comma-joined string.

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `gateway.allow_insecure` | `ECPHORIA_GATEWAY__ALLOW_INSECURE` | `false` | Opt out of the secure-by-default guard (bind non-loopback without auth). Trusted networks only |
| `gateway.api_keys` | `ECPHORIA_GATEWAY__API_KEYS` | `[]` | Valid keys as `<secret>@<tenant>:<role>` or hashed `sha256:<hex>@<tenant>:<role>` |
| `gateway.jwt_secret` | `ECPHORIA_GATEWAY__JWT_SECRET` | | HS256 signing secret for JWT auth |
| `gateway.cors_origins` | `ECPHORIA_GATEWAY__CORS_ORIGINS` | `[]` | Allowed CORS origins (exact match) |
| `gateway.rate_limit_per_key` | `ECPHORIA_GATEWAY__RATE_LIMIT_PER_KEY` | `0` | Requests/sec per API key (0 = unlimited) |
| `gateway.audit_db_path` | `ECPHORIA_GATEWAY__AUDIT_DB_PATH` | | Durable audit-log SQLite path (e.g. `/data/audit.db`); empty = in-memory only |
| `gateway.require_tenant` | `ECPHORIA_GATEWAY__REQUIRE_TENANT` | `false` | Reject requests that resolve to no tenant |
| `gateway.webhook_secret` | `ECPHORIA_GATEWAY__WEBHOOK_SECRET` | | Single shared webhook HMAC secret (all sources) |
| `gateway.webhook_secrets` | `ECPHORIA_GATEWAY__WEBHOOK_SECRETS` | `[]` | Per-vendor secrets: `github=<hmac>`, `slack=<signing-secret>`, … |
| `gateway.webhook_require_signature` | `ECPHORIA_GATEWAY__WEBHOOK_REQUIRE_SIGNATURE` | `false` | Fail-closed: reject webhook sources with no configured secret |
| `gateway.llm_cache_similarity` | `ECPHORIA_GATEWAY__LLM_CACHE_SIMILARITY` | `false` | Semantic (vs exact-match) LLM-proxy response cache |
| `gateway.tool_gateway_allow_private_networks` | `ECPHORIA_GATEWAY__TOOL_GATEWAY_ALLOW_PRIVATE_NETWORKS` | `false` | Let the MCP tool-gateway reach RFC1918 addresses (disables the SSRF guard) |
| `gateway.cdc_sink_url` | `ECPHORIA_GATEWAY__CDC_SINK_URL` | | Outbound CDC: POST every memory + state change to this URL, each tagged with a `stream`/`event` (leader-gated in cluster mode) |
| `gateway.publish_enabled` | `ECPHORIA_GATEWAY__PUBLISH_ENABLED` | `false` | Serve UNAUTH read-only `/public` + `/public/memories` |
| `gateway.publish_tenant` | `ECPHORIA_GATEWAY__PUBLISH_TENANT` | `default` | Tenant whose `metadata.published=true` memories are exposed at `/public` |
| `gateway.oidc.enabled` | `ECPHORIA_GATEWAY__OIDC__ENABLED` | `false` | Enable OIDC (RS256/JWKS) auth |
| `gateway.oidc.issuer_url` | `ECPHORIA_GATEWAY__OIDC__ISSUER_URL` | | OIDC issuer URL |
| `gateway.oidc.jwks_uri` | `ECPHORIA_GATEWAY__OIDC__JWKS_URI` | | JWKS URI (defaults to `<issuer>/.well-known/jwks.json` if empty) |
| `gateway.oidc.audience` | `ECPHORIA_GATEWAY__OIDC__AUDIENCE` | | Expected `aud` claim |
| `gateway.oidc.role_claim` | `ECPHORIA_GATEWAY__OIDC__ROLE_CLAIM` | `roles` | JWT claim carrying RBAC roles |
| `gateway.tls.cert_path` / `key_path` | `ECPHORIA_GATEWAY__TLS__CERT_PATH` / `..__KEY_PATH` | | PEM cert+key: the HTTP port (8432: REST, MCP, proxy, `/health`, `/metrics`, Raft RPC routes) then serves **https only**; a plain-http client is refused. The gRPC port (9432) serves TLS with the same certificate and reload (h2 only), no clear-text fallback. Both or neither: one without the other refuses to start. See [Gateway TLS](#gateway-tls) |
| `gateway.request_timeout_secs` | `ECPHORIA_GATEWAY__REQUEST_TIMEOUT_SECS` | `30` | HTTP request deadline. A hit answers `504` with `{"error":{"code":"REQUEST_TIMEOUT"}}`; retrying is safe |
| `gateway.documents_timeout_secs` | `ECPHORIA_GATEWAY__DOCUMENTS_TIMEOUT_SECS` | `300` | Deadline for document **writes** (`POST /api/v1/documents`, `/batch`, `/acl`, `/expire`, `/prune`); `0` = the default (`300`). A re-sent batch is idempotent (unchanged sections are confirmed, not duplicated). In a cluster, a follower forwarding a write to the leader waits as long as the longer of the two deadlines |
| `gateway.pg_tls.cert_path` / `key_path` | `ECPHORIA_GATEWAY__PG_TLS__CERT_PATH` / `..__KEY_PATH` | | PEM cert+key enabling TLS on the PG-wire listener (encrypts the password = API key in transit) |

### Admin console theme

The embedded console at `/ui` is styled by the graal design system (`graal-standalone.css`, baked into the
binary; regenerate it with `scripts/sync-graal-css.sh`). It is dark by default; `data-mode="light"` on `<html>`
switches it. A deployment can give it its own look with a top-level `[ui]` section (not under `[gateway]`):

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `ui.theme_css` | `ECPHORIA_UI__THEME_CSS` | | Path to a CSS file built by `graal-theme build` (a `[data-theme="<id>"]` block). Read once at startup and served at `GET /ui/theme.css` (404 when unset); the page links it after the default stylesheet |
| `ui.theme_id` | `ECPHORIA_UI__THEME_ID` | | Theme id set as `data-theme` on `<html>` (`[A-Za-z0-9_-]`, max 64). Must match the block in `theme_css` |

A theme file that cannot be read, or an id with other characters, stops the server at startup. `/ui` and
`/ui/theme.css` are public like the page itself; the theme adds no script and no CSP.

### Storage

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `storage.data_dir` | `ECPHORIA_STORAGE__DATA_DIR` | `./data` | Local data directory |
| `storage.engine` | `ECPHORIA_STORAGE__ENGINE` | `local` | `local` or `s3` |
| `storage.s3.endpoint` | `ECPHORIA_STORAGE__S3__ENDPOINT` | | S3 endpoint URL |
| `storage.s3.bucket` | `ECPHORIA_STORAGE__S3__BUCKET` | `ecphoria` | S3 bucket name |
| `storage.s3.access_key` | `ECPHORIA_STORAGE__S3__ACCESS_KEY` | | S3 access key |
| `storage.s3.secret_key` | `ECPHORIA_STORAGE__S3__SECRET_KEY` | | S3 secret key |
| `storage.s3.region` | `ECPHORIA_STORAGE__S3__REGION` | `us-east-1` | S3 region |

### Memory

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `memory.episodic.db_path` | `ECPHORIA_MEMORY__EPISODIC__DB_PATH` | `./data/episodic.duckdb` | DuckDB path (`:memory:` or file path) |
| `memory.episodic.default_retention_days` | `ECPHORIA_MEMORY__EPISODIC__DEFAULT_RETENTION_DAYS` | `365` | Default event retention |
| `memory.semantic.index_dir` | `ECPHORIA_MEMORY__SEMANTIC__INDEX_DIR` | `./data/vectors` | Vector index directory |
| `memory.semantic.default_dimension` | `ECPHORIA_MEMORY__SEMANTIC__DEFAULT_DIMENSION` | `768` | Default vector dimensions |
| `memory.semantic.metric` | `ECPHORIA_MEMORY__SEMANTIC__METRIC` | `cosine` | Distance metric |
| `memory.state.db_path` | `ECPHORIA_MEMORY__STATE__DB_PATH` | `./data/state.db` | State DB file path |

### Memory — cognition (the bi-temporal `memories` layer)

The deterministic core (subject-based contradiction resolution, dedup, importance) is always on.
LLM fact extraction and graph auto-population are opt-in.

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `memory.cognition.db_path` | `ECPHORIA_MEMORY__COGNITION__DB_PATH` | `./data/memories.duckdb` | DuckDB path for the bi-temporal `memories` table |
| `memory.cognition.dedup_threshold` | `ECPHORIA_MEMORY__COGNITION__DEDUP_THRESHOLD` | `0.92` | Cosine similarity at/above which a new memory merges into an existing one |
| `memory.cognition.extraction` | `ECPHORIA_MEMORY__COGNITION__EXTRACTION` | `none` | `remember` fact extraction: `none` (store as-is) or `llm` |
| `memory.cognition.extraction_provider` | `ECPHORIA_MEMORY__COGNITION__EXTRACTION_PROVIDER` | `none` | LLM backend for extraction: `ollama` \| `openai` \| `none` |
| `memory.cognition.extraction_model` | `ECPHORIA_MEMORY__COGNITION__EXTRACTION_MODEL` | `llama3.2` | Model used for LLM extraction |
| `memory.cognition.default_importance` | `ECPHORIA_MEMORY__COGNITION__DEFAULT_IMPORTANCE` | `0.5` | Importance assigned to a new memory (0.0–1.0) |
| `memory.cognition.decay_half_life_days` | `ECPHORIA_MEMORY__COGNITION__DECAY_HALF_LIFE_DAYS` | `30` | Half-life (days) for time-decay of importance |
| `memory.cognition.forget_threshold` | `ECPHORIA_MEMORY__COGNITION__FORGET_THRESHOLD` | `0.05` | Memories whose decayed importance falls below this are forgotten |
| `memory.cognition.read_pool_size` | `ECPHORIA_MEMORY__COGNITION__READ_POOL_SIZE` | `8` | Read-connection count (query concurrency) |
| `memory.cognition.max_memories_per_scope` | `ECPHORIA_MEMORY__COGNITION__MAX_MEMORIES_PER_SCOPE` | `0` | Per-scope active-memory cap (0 = unlimited) |
| `memory.cognition.retrieval_scan_cap` | `ECPHORIA_MEMORY__COGNITION__RETRIEVAL_SCAN_CAP` | `2048` | Ranked candidates carried forward per query (BM25 + vector). **Not** a cap on how much of the corpus is searched — the lexical arm's FTS5 index covers the whole scope. Wider is better on the KB eval (`docs/benchmarks-kb.md`), and it is also **the** read-latency lever: 540 ms p95 at 2048 vs 24 ms at 512 on a 20k-memory corpus under 50 reads/s, with no measurable recall cost *at that size* (`docs/benchmarks-tranibor.md`). Measure your own corpus before narrowing it |
| `memory.cognition.retrieval_lexical_max_examined` | `ECPHORIA_MEMORY__COGNITION__RETRIEVAL_LEXICAL_MAX_EXAMINED` | `20000` | Work bound of the lexical arm for a caller whose ACL view is selective: the FTS5 index enumerates ranked matches best-first until it has found enough *permitted* ones, and gives up after examining this many (logged as a warning and counted in `ecphoria_lexical_acl_ceiling_total`). Irrelevant to a tenant without per-memory ACLs, and to admins. Raise it if that counter moves |
| `memory.cognition.retrieval_pool` | `ECPHORIA_MEMORY__COGNITION__RETRIEVAL_POOL` | `50` | Fused pool kept after RRF for blend + rerank |
| `memory.cognition.graph_expansion` | `ECPHORIA_MEMORY__COGNITION__GRAPH_EXPANSION` | `false` | Query-time knowledge-graph expansion in `memory_search` |
| `memory.cognition.auto_graph` | `ECPHORIA_MEMORY__COGNITION__AUTO_GRAPH` | `false` | Auto-populate graph edges from each added memory |
| `memory.cognition.retrieval_importance_weight` | `ECPHORIA_MEMORY__COGNITION__RETRIEVAL_IMPORTANCE_WEIGHT` | `0.3` | Importance weight in the retrieval blend (0 = pure relevance) |
| `memory.cognition.retrieval_recency_weight` | `ECPHORIA_MEMORY__COGNITION__RETRIEVAL_RECENCY_WEIGHT` | `0.2` | Recency weight (30-day half-life) in the retrieval blend |
| `memory.cognition.retrieval_vector_weight` | `ECPHORIA_MEMORY__COGNITION__RETRIEVAL_VECTOR_WEIGHT` | `1.0` | Weighted-RRF weight of the vector arm |
| `memory.cognition.retrieval_lexical_weight` | `ECPHORIA_MEMORY__COGNITION__RETRIEVAL_LEXICAL_WEIGHT` | `1.0` | Weighted-RRF weight of the lexical (BM25) arm |
| `memory.cognition.contradiction_review` | `ECPHORIA_MEMORY__COGNITION__CONTRADICTION_REVIEW` | `false` | HITL: contradictions queue for review instead of auto-superseding |
| `memory.cognition.decay_interval_secs` | `ECPHORIA_MEMORY__COGNITION__DECAY_INTERVAL_SECS` | `0` | Leader forgets decayed memories on this interval (0 = off) |

### Memory — vector index

The memory layer's HNSW index is **derived** from DuckDB, never a source of truth. It is saved
to `<memories.duckdb>.vectors/` (written under a temporary name and renamed, with a `header.json`
written last as the commit record) and loaded at boot, so a restart costs a verification and a
diff against the table instead of re-parsing every embedding. ACL and facet attributes are **not**
saved: boot re-derives them from the rows, so they cannot drift from the table.

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `memory.vector.scalar` | `ECPHORIA_MEMORY__VECTOR__SCALAR` | `f32` | Stored precision: `f32`, `f16` or `i8`. Changing it rebuilds the index at the next start (the header records it) |
| `memory.vector.persist` | `ECPHORIA_MEMORY__VECTOR__PERSIST` | `true` | Save and load the index |
| `memory.vector.dir` | `ECPHORIA_MEMORY__VECTOR__DIR` | `""` | Save directory; empty = next to the cognition database; `:memory:` disables |
| `memory.vector.save_interval_secs` | `ECPHORIA_MEMORY__VECTOR__SAVE_INTERVAL_SECS` | `300` | Periodic save when something changed (0 = on shutdown only) |
| `memory.vector.save_after_writes` | `ECPHORIA_MEMORY__VECTOR__SAVE_AFTER_WRITES` | `50000` | Also save after this many index writes |
| `memory.vector.replay_margin_secs` | `ECPHORIA_MEMORY__VECTOR__REPLAY_MARGIN_SECS` | `120` | Rows written this close to the save's watermark are re-read at boot (clock skew and in-flight writes) |
| `memory.vector.exact_scan_below` | `ECPHORIA_MEMORY__VECTOR__EXACT_SCAN_BELOW` | `5000` | A filtered vector search whose visible set is bounded by at most this many entries (the ACL sets the caller holds, or the containers it names) reads those vectors back and ranks them exactly instead of walking the graph. `0` = never. Counted in `ecphoria_vector_filtered_searches_total{path="exact"\|"graph"}` |

What happens at boot, in order: the header is checked (kind, format version, dimension, scalar,
metric, connectivity, file sizes, the graph's own metadata, no duplicate ids); **any** refusal is a
logged rebuild from DuckDB, never a crash. Then the index is reconciled against the table by keyset
paging: rows added after the save are inserted, rows expired or deleted are removed, rows whose
permissions or facets changed are updated in place, and rows rewritten within the replay margin are
re-read. A re-embedding (model change) invalidates the saved copy the first time it happens after a
save, so a crash before the next save rebuilds rather than serving stale vectors. A crash costs, at
worst, a rebuild; correctness never depends on the saved files.

The lexical (FTS5) index is kept across a **clean** restart when its fingerprint of the active rows
matches; a crash, a profile change or any divergence rebuilds it, 5 000 rows per transaction.

**One process per data directory.** The cognition database is opened by one process at a time. A
second process on the same directory, an unreadable file or a failed migration **stops the start**
with the reason in the log. Earlier versions fell back to an empty store in memory and went on: the
node answered as if the base were empty and emptied its on-disk indexes against it. The same holds
for every other store: the episodic (`episodic.duckdb`), state (`state.db`) and run (`runs.db`)
databases each refuse to start rather than serve an empty copy, with the path in an `error` log. Only
the two rebuildable indexes (the event vector index and the lexical index) fall back to an empty one;
that is logged at `error` and counted in `ecphoria_index_open_failures_total{index}`.

**During a bulk load.** A save writes the whole index of a scope and holds that scope's lock while
it does, so searches and writes on that scope wait for it. With the default
`save_after_writes = 50000`, a loader writing about a thousand sections a second triggers one every
minute or so, each larger than the last. The cost of that was not measured here. For an initial load
of millions of sections, raising `save_after_writes` (or setting it to `0` and relying on the
interval and the shutdown save) trades a longer reconcile after a crash for fewer saves.

**Clusters.** Each node keeps its own saved index. The Raft log and `last_applied` are persistent;
the engine reconciles its index against DuckDB at construction and Raft then replays the log
idempotently on top. Installing a snapshot clears and rebuilds the index. The Raft log format is
unchanged.

**Memory sizing.** Measured figures (synthetic corpus, 384 dimensions, see
[`benchmarks-kb.md`](benchmarks-kb.md#scale-and-acls-synthetic-corpus)); RSS after a cold start with the saved index:
| sections (384-d) | f32 | f16 | i8 |
|---|---|---|---|
| 200k | 599 MB | 436 MB | 375 MB |
| 1M | 2 744 MB | not run | not run |

That is about 2.7 MB of resident memory per 1 000 sections at f32 (plus up to 1.5x while ingesting),
and about 6 MB of disk per 1 000 sections (about half of it DuckDB, which keeps the embeddings as JSON text,
a quarter the vector file, a quarter the FTS5 index). Restart: 2.5 s (200k) and 21 s (1M) with the saved
index and nothing written since, against 123 s and 1 148 s without it. A bulk load immediately before a
restart makes the margin re-read the last two minutes of rows. Latency, recall and the caveats are in the
benchmark; it is a synthetic corpus and sizes the engine only.

### Memory — promotion (webhook events → memories)

Webhook deliveries land in the episodic store, which is SQL-queryable but invisible to
`search_memory`. Promotion additionally writes the events that mark a **durable outcome** as
memories, so closed tickets and resolved incidents are recallable alongside documentation. Off by
default — it changes what a corpus contains.

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `memory.promotion.enabled` | `ECPHORIA_MEMORY__PROMOTION__ENABLED` | `false` | Write matching webhook events as memories too |
| `memory.promotion.rules` | `ECPHORIA_MEMORY__PROMOTION__RULES` | closes/merges/resolutions | `"<vendor>:<event_type>"`; either side may be `*`, and a trailing `*` on the type matches by prefix (`github:pull_request.*`) |

Promoted memories use a deterministic subject (`acme/api#pr-42`), so provider redelivery resolves
as `Confirmed` rather than a duplicate, and a ticket that reopens and closes again supersedes
itself into a history. See `docs/knowledge-base.md`.

### Memory — query log

Records each search as an episodic event so retrieval quality can be measured against real
questions instead of hand-written ones. Off by default: a query is text a human typed, and on a
shared server recording it should be a deliberate decision.

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `memory.query_log.enabled` | `ECPHORIA_MEMORY__QUERY_LOG__ENABLED` | `false` | Record searches under source `ecphoria/query-log` |
| `memory.query_log.include_query` | `ECPHORIA_MEMORY__QUERY_LOG__INCLUDE_QUERY` | `true` | Include the query text. With this off the shape is still recorded (result counts, similarity, latency, whether anything matched) |

Records go through a bounded queue drained in batches, so a search pays a `try_send` rather than a
row insert; on overload records are dropped and counted (`ecphoria_query_log_dropped_total`) rather
than slowing the search. See `docs/benchmarks-kb.md` for the queries worth running against it.

### Embedding

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `embedding.provider` | `ECPHORIA_EMBEDDING__PROVIDER` | `none` | `ollama` \| `openai` \| `local` (in-process ONNX, build `--features embed-local`) \| `none`. The shipped `ecphoria.toml` sets `ollama`; the built-in default (no config file) is `none` |
| `embedding.model` | `ECPHORIA_EMBEDDING__MODEL` | `nomic-embed-text` | Model name |
| `embedding.dimension` | `ECPHORIA_EMBEDDING__DIMENSION` | `768` | Vector dimension |
| `embedding.query_prefix` / `document_prefix` | `ECPHORIA_EMBEDDING__QUERY_PREFIX` / `..__DOCUMENT_PREFIX` | derived | Text prepended before embedding a query / a stored passage. Unset = derived from the model name (e5 → `query: ` / `passage: `, nomic → `search_query: ` / `search_document: `); `""` = none |
| `embedding.batch_size` | `ECPHORIA_EMBEDDING__BATCH_SIZE` | `64` | Max texts per embedding API call |
| `embedding.ollama_url` | `ECPHORIA_EMBEDDING__OLLAMA_URL` | `http://localhost:11434` | Ollama server URL |
| `embedding.openai_api_key` | `ECPHORIA_EMBEDDING__OPENAI_API_KEY` | | OpenAI API key |

### Multilingual search

The lexical arm (BM25 over an FTS5 candidate index) has two profiles, `memory.lexical.profile`
(`ECPHORIA_MEMORY__LEXICAL__PROFILE`):

| | `default` | `multilingual` |
|--|--|--|
| FTS5 tokenizer | `porter unicode61 tokenchars '-_.'` (English stemming) | `unicode61 remove_diacritics 2 tokenchars '-_.'` (no stemming at index time) |
| Query | exact terms | exact terms OR'd with a prefix on the stem (`factur*`) |
| Second stage | English-minded scoring | per-language Snowball stem + stop words, accents folded identically to the tokenizer |
| Cost | none | a wider candidate set (prefix) which stage two narrows again |

```toml
[memory.lexical]
profile = "multilingual"
languages = ["fr", "en"]      # env: ECPHORIA_MEMORY__LEXICAL__LANGUAGES=fr,en
default_language = ""         # language of a row with no `doc_lang` facet
```

- A row is read in its `doc_lang` facet when it has one, else in `default_language`. With the empty
  default a row without a label is scored under **each** configured language and keeps its best
  score (max, never a sum). `"fr"` fixes one language; `"none"` disables stemming for unlabelled rows.
- Identifiers (anything with a digit, an inner `-_.`, or mixed case such as `ECPHORIA_X`) are never
  stemmed or prefixed: `PROJ-1234` finds `PROJ-1234`, not `PROJ-12345`.
- Stems shorter than three characters fall back to the surface form, and prefix expansion needs four,
  so `art` does not fan out to every word beginning with it.
- False friends: a stem is compared only with stems from the **same language's** stemmer, so a French
  `pain` is never stemmed by the English rules. True cognates (`signé`/`signed` share the stem `sign`)
  can still meet; the exact spelling ranks first.
- English text keeps working under `multilingual` (`en` is in the default `languages`).
- Not covered: languages outside `languages`; CJK (the tokenizer has no segmenter); the `default`
  profile's stage two is unchanged from before (a known English-stemmer mismatch, e.g. "slowly").

**Punctuation at the edge of a word.** In both profiles `.`, `-` and `_` are token characters only
*inside* a token. `facture.` at the end of a sentence, `(contrat`, `-fin` index as `facture`,
`contrat`, `fin`; `v1.2.3`, `PROJ-1234`, `a_b` are untouched. The query side and the second stage
apply the same rule.

**Upgrade note.** The lexical index is advisory. It is kept across a clean restart and rebuilt from the memory store
after a crash, a layout change or a profile change (see [Memory — vector index](#memory--vector-index)).
This version changes the index layout (edge punctuation, profile marker), so the **first boot after
upgrading rebuilds it** (a profile change does the same). The cost scales with the corpus, and
search answers from the rebuilt index only when it is done. Nothing is lost; no action is needed
beyond waiting for `/ready`.

#### Multilingual embeddings

The lexical profile does not make the *vector* arm multilingual; the embedding model does. For
French and English together use a multilingual model such as `multilingual-e5-*`:

```toml
[embedding]
provider = "openai_compatible"      # or "ollama" / "local"
model = "multilingual-e5-small"
dimension = 384                     # must match the model; changing it means re-embedding
# query_prefix / document_prefix are derived from an e5 model name: "query: " and "passage: ".
```

The dimension is fixed in the vector index: after changing model or dimension run
`POST /api/v1/admin/memory/reembed` (below). In the chart set `config.embedding.model`, `dimension`
and, for a model the server does not recognise, `queryPrefix` / `documentPrefix`.
The prefix behaviour is tested against a recording fake server. **No multilingual model was run**
for this documentation, so no retrieval-quality figure is claimed.

#### Re-embedding

`POST /api/v1/admin/memory/reembed` pages with a keyset cursor: send `{"limit": N}` (default 1000)
and repeat with the returned `next_cursor` until `complete` is `true`. (The earlier version replayed
the same head of the table on every call.) `ecphoria memory reembed` loops for you. An invalid cursor
is a `400 INVALID_CURSOR`.

### Gateway TLS

```toml
[gateway.tls]
cert_path = "/etc/ecphoria/tls/tls.crt"
key_path  = "/etc/ecphoria/tls/tls.key"
```

- The HTTP port serves TLS 1.2/1.3 (ALPN `h2`, `http/1.1`) with the same rustls stack as PG-wire TLS.
  Plain http to that port is refused (as is clear-text gRPC on 9432); `/health` and `/ready` are served over https, so probes need
  `scheme: HTTPS` (the chart does this).
- Both paths or neither. A missing, unreadable or mismatched pair **refuses to start** rather than
  fall back to clear text.
- The cert/key files are polled every 30 s; a renewed pair is picked up without a restart and a broken
  pair keeps the previous certificate. Graceful shutdown drains for up to 10 s.
- **gRPC (9432) uses the same certificate and the same reload.** With `gateway.tls` set the gRPC
  port serves TLS (ALPN `h2` only) from the same files; a renewed pair is picked up for new
  connections together with the HTTP port, and a plaintext gRPC client is refused (there is no
  clear-text fallback; a certificate that cannot be loaded refuses to start). Clients must use
  `https://` / a TLS channel and trust the certificate (name = one of its SANs). Without
  `gateway.tls`, gRPC stays plaintext h2c as before. The Raft RPC
  transport shares the HTTP port and so is encrypted, but peer identity is still the shared
  `cluster.secret`, not a client certificate.
- **Leader forwarding over TLS:** set `cluster.peer_http` entries to `https://…`. The follower trusts
  `cluster.peer_http_ca_path` if set, else the node's own `gateway.tls.cert_path` (a certificate
  that is its own root, with SANs naming every pod, is accepted even though it is a CA). The chart
  does this when `config.gateway.tls.existingSecret` is set.
- Chart: `config.gateway.tls.existingSecret` (keys `tls.crt` / `tls.key`, overridable with
  `certKey` / `keyKey`). The CronJob backup then uses `curl --cacert` on the mounted cert and the
  ServiceMonitor scrapes over https (`serviceMonitor.tlsInsecureSkipVerify` for a private CA).
  The chart was not rendered here (no `helm` binary); the CI `helm` job renders it.

### Query

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `query.max_rows` | `ECPHORIA_QUERY__MAX_ROWS` | `10000` | Max rows returned per query |
| `query.timeout_ms` | `ECPHORIA_QUERY__TIMEOUT_MS` | `30000` | Query timeout in milliseconds |

### Reranking (read-path, opt-in)

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `rerank.provider` | `ECPHORIA_RERANK__PROVIDER` | `none` | `none` (off) or `llm` (LLM relevance judge). A local cross-encoder is available via `--features rerank-local` |
| `rerank.backend` | `ECPHORIA_RERANK__BACKEND` | `ollama` | Completion backend for `provider = llm`: `ollama` or `openai` |
| `rerank.model` | `ECPHORIA_RERANK__MODEL` | `llama3.2` | Reranker model name |
| `rerank.candidates` | `ECPHORIA_RERANK__CANDIDATES` | `50` | Fused candidates to over-fetch and rerank before truncating to `k` |

### Runtime (agent-run ledger)

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `runtime.db_path` | `ECPHORIA_RUNTIME__DB_PATH` | `./data/runs.db` | SQLite path for the durable agent-run ledger |

### Governance (what a tenant may write)

Per tenant, off by default — see [facts.md](./facts.md).

| Setting | Env Var | Default |
|---------|---------|---------|
| `memory.governance.require_provenance` | `ECPHORIA_MEMORY__GOVERNANCE__REQUIRE_PROVENANCE` | `false` |
| `memory.governance.fact_validation` | `…__FACT_VALIDATION` | `off` (`warn` / `strict`) |
| `memory.governance.tenants.<id>.*` | `…__TENANTS__<ID>__REQUIRE_PROVENANCE` / `…__FACT_VALIDATION` | inherits the global value |

**A tenant id only survives the env round-trip if it is lowercase alphanumeric.** `acme-prod`
arrives as `acme_prod` and would govern a tenant that does not exist — the chart refuses to render
rather than mis-scope the rules; mount an `ecphoria.toml` for such a tenant.

### Backup

See [backup-restore.md](./backup-restore.md) for the runbook — what a backup contains, why the
manifest is written last, how to restore, and the drill that tells you your real RTO.

`POST /api/v1/admin/backup` writes under `<data_dir>/backups/`; `?target=s3` additionally ships it
to the configured bucket and verifies every object landed. On Kubernetes prefer the chart's
`backup.cronjob` over the in-process timer below: a Kubernetes job has a result and a history to
alert on, a timer has a log line.

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `backup.auto_enabled` | `ECPHORIA_BACKUP__AUTO_ENABLED` | `false` | Background S3 backups in the tiering task |
| `backup.interval_hours` | `ECPHORIA_BACKUP__INTERVAL_HOURS` | `24` | Hours between automatic backups |
| `backup.s3_prefix` | `ECPHORIA_BACKUP__S3_PREFIX` | `backups/` | Key prefix for S3 backups |
| `backup.max_backups` | `ECPHORIA_BACKUP__MAX_BACKUPS` | `7` | Local backup dirs to retain under `<data_dir>/backups` (0 = keep all) |

### Cluster

| Setting | Env Var | Default | Description |
|---------|---------|---------|-------------|
| `cluster.enabled` | `ECPHORIA_CLUSTER__ENABLED` | `false` | Enable Raft cluster mode |
| `cluster.node_id` | `ECPHORIA_CLUSTER__NODE_ID` | `1` | This node's Raft ID |
| `cluster.listen` | `ECPHORIA_CLUSTER__LISTEN` | `0.0.0.0:9433` | Raft RPC listen address |
| `cluster.peers` | `ECPHORIA_CLUSTER__PEERS` | `[]` | Comma-separated peer addresses |
| `cluster.peer_http` | `ECPHORIA_CLUSTER__PEER_HTTP` | `""` | `id@base-url` of each peer's **HTTP** gateway. With it, a follower forwards a write to the leader and returns its answer, so an ordinary client behind a Service just works. Without it, a follower answers `307` naming the leader by id and **with no `Location`** — which no HTTP client can follow, so (N-1)/N of writes fail unless the client implements leader discovery. The Helm chart sets it |
| `cluster.peer_http_ca_path` | `ECPHORIA_CLUSTER__PEER_HTTP_CA_PATH` | `""` | PEM bundle trusted when forwarding to an `https://` peer. Empty and gateway TLS on: the node trusts `gateway.tls.cert_path` itself, so ONE self-signed certificate mounted on every pod is enough. Read once at startup (a rotated CA needs a restart; the server certificate itself reloads) |

## Sharded operations (multi-Raft)

When `cluster.shards > 1`, each shard is an independent Raft group owning a disjoint slice of tenants
(consistent-hash routing). A few operator notes:

**Cluster-wide admin.** `POST /api/v1/admin/backup`, `/admin/reindex`, and `/admin/retention`
**scatter-gather** across all shards: one call runs the op on the receiving shard *and* fans out to
every peer shard, returning a per-shard breakdown:

```json
{
  "cluster": true,
  "partial": false,
  "shards": [
    { "shard": 0, "status": "ok", "result": { "deleted": 42 } },
    { "shard": 1, "status": "ok", "result": { "deleted": 17 } }
  ]
}
```

If any shard fails, the response is **HTTP 207 (Multi-Status)** with `"partial": true` and a
`"status": "error"` entry for that shard — never a silent `200`. Note that **backup remains N
per-shard artifacts** (each shard's data lives on its own pods); the response is the manifest of
where each landed. For scheduled jobs, run a CronJob per shard StatefulSet, or point each shard's
backup at its own S3 prefix.

**Reindex is paged.** `/admin/reindex` walks the unembedded backlog in pages (`page_size`, default
500, at most 10 000) for about 15 s, then answers with `"complete": false` and a `next_cursor`;
post it back as `{"cursor": "…"}` until `complete` is `true` (`ecphoria reindex` does this for
you). The cursor steps over events the embedding provider refuses, so a walk always ends — they
stay in `pending` for the next one. The lexical (FTS5) rebuild runs once, on the call that starts a
walk. In a sharded cluster the fan-out carries no cursor: each shard walks its own backlog for its
budget, and a shard that reports `"complete": false` is finished by calling it again.

**Protocol routing.** REST, MCP, and the LLM proxy are **transparently reverse-proxied** to a
tenant's owning shard, so the official SDKs (Go/Python/TS, all REST) and Claude/MCP clients need no
special handling. **gRPC and PostgreSQL-wire** are *reject-with-owner* instead: a raw client
connecting to the wrong shard for its tenant gets a clear error naming the owning shard's address and
must reconnect (never wrong data). For a transparent sharded PostgreSQL front, put a tenant-aware
pooler such as **pgcat** in front of the shard Services.

## Production Checklist

Security controls are summarized here; see [security.md](security.md) and
[threat-model.md](threat-model.md) for the full model.

**Security**
- [ ] **Auth**: `gateway.auth_enabled = true` with real credentials (or OIDC); `jwt_secret` ≥32 bytes.
      (Ecphoria refuses to start unauthenticated on a non-loopback bind unless `allow_insecure=true`.)
- [ ] **Hashed keys**: provide `api_keys` pre-hashed as `sha256:<hex>@tenant:role` (no plaintext at rest).
- [ ] **TLS**: set `gateway.tls` (REST **and** gRPC serve TLS, same certificate) or front them with a TLS-terminating proxy/Ingress. **PG wire (:5432) has no TLS** —
      keep it on loopback / a private subnet (its password is the API key).
- [ ] **Cluster secret**: set `ECPHORIA_CLUSTER__SECRET` on every node (multi-node).
- [ ] **Webhooks**: per-source `webhook_secrets` + `webhook_require_signature = true` (fail-closed).
- [ ] **Tool gateway**: leave `tool_gateway_allow_private_networks = false` unless downstream MCP
      servers live on a trusted private network.
- [ ] **Network**: NetworkPolicy so `:5432`/`:9432`/`:9433` are not publicly reachable.

**Reliability & ops**
- [ ] **Persistence**: Set `memory.episodic.db_path` to a file path (not `:memory:`)
- [ ] **Storage**: Configure persistent volumes for `/data` (encrypted volumes for data-at-rest)
- [ ] **Embedding**: Set up Ollama or configure OpenAI API key
- [ ] **Monitoring**: Enable ServiceMonitor or scrape `/metrics` with Prometheus
- [ ] **Cluster**: Enable `cluster.enabled = true` with 3+ replicas for HA
- [ ] **PDB**: Ensure PodDisruptionBudget is enabled for rolling updates
- [ ] **Backups**: Schedule regular backups of `/data`; run a **restore drill** (manifest verification)
- [ ] **Retention**: Configure `memory.episodic.default_retention_days`
- [ ] **Resources**: Allocate sufficient memory for vector indices (~4 bytes × dimensions × vectors)
- [ ] **Logging**: Set `RUST_LOG=info,ecphoria=debug` for production logging

## Health Checks

```bash
# HTTP health check
curl http://localhost:8432/health
# {"status":"ok","version":"0.1.0"}

# Cluster status (when cluster mode enabled)
curl http://localhost:8432/cluster/status
# {"node_id":1,"state":"Leader","current_leader":1,"current_term":2,...}

# Prometheus metrics
curl http://localhost:8432/metrics
# ecphoria_episodic_events_ingested_total 1234
# ecphoria_episodic_query_duration_seconds_bucket{le="0.01"} 567
# ...
```

For Docker, the built-in HEALTHCHECK uses `curl http://localhost:8432/health`.
For Kubernetes, liveness and readiness probes are configured in the Helm chart.

Notable series (all `ecphoria_`-prefixed) beyond the per-endpoint request/duration counters:

| Metric | Type | Description |
|--------|------|-------------|
| `ecphoria_rest_requests_total{endpoint}` | counter | Requests per REST endpoint |
| `ecphoria_rest_request_duration_seconds{endpoint}` | histogram | Latency per REST endpoint |
| `ecphoria_episodic_events_ingested_total` | counter | Episodic events appended |
| `ecphoria_webhook_rejected_total{reason}` | counter | Webhooks rejected (bad_signature / no_secret) |
| `ecphoria_attachments_uploaded_total` | counter | Attachment blobs uploaded |
| `ecphoria_attachment_bytes` | histogram | Uploaded attachment size distribution |
| `ecphoria_publish_cache_total{result}` | counter | `/public` scan cache hits vs misses |
| `ecphoria_publish_items` | histogram | Published-memory count per full `/public` scan |
| `ecphoria_templates_instantiated_total{template}` | counter | Memories created per built-in template |

### Distributed tracing (OTLP)

Metrics ship to Prometheus out of the box. For **traces**, build with the `otlp` feature and point
Ecphoria at an OTLP collector (Tempo, Jaeger, Grafana Agent, OpenTelemetry Collector). Spans export
over OTLP/HTTP in parallel with the Prometheus exporter.

```bash
cargo build --release -p ecphoria-server --features otlp
# Full traces endpoint (OTLP/HTTP defaults to :4318):
ECPHORIA_OTLP_ENDPOINT=http://otel-collector:4318/v1/traces ecphoria-server
```

When the feature is absent or `ECPHORIA_OTLP_ENDPOINT` is unset, only the fmt logger + Prometheus run
(zero overhead). The service reports as `service.name=ecphoria-server`.
