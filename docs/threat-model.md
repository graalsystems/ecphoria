# Ecphoria Threat Model

A 10-minute read for an architect evaluating Ecphoria: what it is trusted to hold, where the trust
boundaries are, what it **guarantees**, and — just as important — what it **does not**. Pairs with
[security.md](security.md) (the how-to for each control).

## What Ecphoria protects

Ecphoria stores an AI agent's memory for one or many tenants:

- **Episodic** events (DuckDB) — logs, actions, webhook payloads.
- **Semantic** vectors (USearch) — embeddings for similarity search.
- **State** (SQLite) — live agent key/value state.
- **Memories** (bi-temporal cognition) — distilled facts, their history, and a knowledge graph.
- **Runs** — durable agent executions, traces, HITL approvals.

**Assets:** (1) per-tenant data confidentiality & integrity; (2) Raft cluster integrity; (3) secrets
(API keys, JWT secret, provider keys, cluster secret).

## Trust boundaries

```
             ┌──────────────────────── UNTRUSTED ────────────────────────┐
  clients →  │ REST :8432   gRPC :9432   PG-wire :5432   MCP   LLM proxy  │
  vendors →  │ webhooks                                                   │
             └───────────────┬───────────────────────────────────────────┘
                             │  (A) authentication + RBAC + tenant scoping
             ┌───────────────▼──────────── TRUSTED (in-process) ─────────┐
             │ EcphoriaEngine: episodic · semantic · state · memories · runs│
             │  (B) SQL AST tenant-rewrite   (C) outbound SSRF guard      │
             └───────────────┬───────────────────────────────────────────┘
                             │  (D) Raft shared-secret auth (cleartext H2)
             ┌───────────────▼──────────── PEER NODES ───────────────────┐
             │ other Ecphoria replicas (same fleet)                         │
             └───────────────────────────────────────────────────────────┘
   outbound: embedding/LLM providers, downstream MCP servers  ← (C)
```

- **(A) Client → gateway.** Every `/api/v1/*`, `/mcp`, `/v1/chat/completions` request needs a Bearer
  token when `auth_enabled`. RBAC (admin/writer/reader/agent) and tenant scoping are derived from the
  token, not from request arguments — a client cannot widen its own scope. The server **refuses to
  start unauthenticated on a non-loopback bind** unless `allow_insecure=true`.
- **(B) Tenant isolation.** Read paths are rewritten to per-tenant views via the SQL AST; internal
  views can't be addressed by name. This rewriter is the isolation boundary — treated as
  security-critical.
- **(C) Engine → outbound.** The tool gateway resolves and range-checks every downstream URL before
  connecting (SSRF guard); embedding/LLM providers are operator-configured.
- **(D) Node → node.** Raft RPCs require a shared secret (constant-time checked). Transport is
  cleartext HTTP/2 — confidentiality relies on a mesh/mTLS or a private network.

## What Ecphoria guarantees

- **No unauthenticated public exposure by accident** — fail-closed startup guard.
- **Authn/authz** on REST **and** gRPC; `/admin/*` and `/cluster/*` are Admin-only.
- **Tenant isolation** on all read paths (SQL, memories, semantic, state, sessions), with regression
  tests in `tests/integration/tests/tenant_isolation.rs`.
- **Credential hygiene:** API keys hashed at rest (SHA-256) + constant-time compare; JWT secret
  minimum length enforced; `_FILE` secret mounting.
- **Deterministic replication:** non-deterministic work (embeddings, UUIDs, timestamps) runs once on
  the leader; only materialized rows go through Raft, so replicas converge (no failover divergence).
- **Bi-temporal integrity:** memory contradictions **and** semantic-dedup merges supersede (never
  hard-overwrite), so `history` / `as-of T` are exact on every write path.
- **Backup integrity:** manifest with SHA-256 checksums, verified before restore.
- **Prompt-injection containment:** retrieved memory is injected as delimited untrusted **user**-turn
  data, never as a system instruction; response cache scoped by (tenant, user, context).

## What Ecphoria does NOT guarantee (know these)

- **PG wire (:5432) is unauthenticated at the protocol layer** — the password *is* the API key, but
  there is **no TLS on that listener today**, so the key crosses the network in cleartext. Bind it to
  loopback / a private subnet, or front it with TLS. Do not expose :5432 publicly.
- **Raft transport is cleartext** (authenticated, not encrypted). Use a mesh/mTLS or private network
  for inter-node confidentiality.
- **Backups are not strictly point-in-time** across all four stores (no global write barrier). Fine
  for Raft restore (log replay); for standalone DR, quiesce writes or snapshot the volume.
- **No application-level encryption at rest** — the on-disk stores are plaintext files; the supported
  mechanism for data-at-rest confidentiality is **volume / disk encryption** (LUKS, encrypted EBS/PD
  with KMS, an encrypted `StorageClass`), the right layer for a self-hosted binary. See
  [security.md → Encryption at rest](security.md#encryption-at-rest) for the recipe.
- **Cross-scope sharing is opt-in and tenant-strict** — default scoping is exact-match isolation
  `(tenant,user,agent,session)`; a grant can additionally let one user read another user's memories
  **within the same tenant** (never across tenants). No team/role ACLs yet.
  There is no "share this memory with a team" primitive yet.
- **The semantic response cache is per-node** in a cluster — nodes may briefly serve answers built
  from slightly different memory states (bounded by TTL).
- **Prompt-injection is contained, not eliminated** — framing untrusted context caps its authority at
  user rank, but a model may still be influenced. Don't grant an agent capabilities its memory
  sources shouldn't be able to trigger.

- **A `service` key is a high-value secret.** It may assert any principals, so whoever holds it reads
  *as anyone*: every restricted section of its tenant, including those of `org:all`-excluded groups.
  Treat it like an admin read key: one per integration, kept in the integration's secret store,
  declared by digest (`sha256:<hex>@<tenant>:service`) so the platform never holds the secret, rotated
  on suspicion, and reachable only from the integration's network (NetworkPolicy). Ecphoria cannot
  verify that the principals it is told are the end user's.
- **A stolen writer key can widen ACLs.** `/documents/acl` and a document batch set audiences, so a
  `writer` key can make any section visible to everyone (`null`) or to a group it controls, and can
  expire or overwrite sections. It cannot *read* restricted sections back (writers assert no
  principals), but it can change what others read. Keep writer keys with the loader only.
- **Counts leak existence.** `GET /documents/stats` returns whole-tenant counts to `writer`,
  `service` and `admin` keys (restricted documents, source and container names included); a `reader`
  key sees only the counts of unrestricted documents.
- **Admin and SQL bypass the audience filter** (see [security.md](security.md#per-document-permissions)):
  a key with either holds the whole tenant.
- **Restart safety of derived indexes.** The saved vector index and the lexical index are advisory
  files next to the DuckDB file. Both are re-checked against the table at boot and every candidate is
  re-read from it before use, so a tampered or stale file can lose recall until a rebuild but cannot
  show a row the table does not allow; an attacker who can write the data directory can of course
  read the table itself.

<a name="memory-poisoning"></a>
## Attack chain to keep in mind: memory poisoning

The highest-leverage end-to-end attack is **indirect**:

```
forge/ingest an event  →  distilled into a "memory"  →  auto-RAG injects it  →  influences a
(webhook or writer)        (cognition layer)              (LLM proxy)             future completion
```

Controls along the chain: **webhook signature verification** (per vendor, fail-closed) stops forged
events at ingress; **tenant scoping** limits blast radius to one tenant; **untrusted-data framing** in
auto-RAG caps the injected content's authority; **RBAC** limits who can write at all. Enable all four
in production.

## Surfaces & controls (quick map)

| Surface | Boundary | Primary control |
|---|---|---|
| REST/MCP/proxy :8432 | (A) | Bearer auth + RBAC + tenant scope; fail-closed startup |
| gRPC :9432 | (A) | Bearer JWT + RBAC + tenant scope |
| PG wire :5432 | (A) | password=API key → tenant scope; **no TLS — keep private** |
| Webhooks | (A) | per-vendor HMAC signatures; `webhook_require_signature` |
| SQL execution | (B) | AST rewrite to per-tenant view; SELECT-only whitelist |
| Tool gateway (outbound) | (C) | SSRF range-check per call; no redirects |
| Raft :9433 | (D) | shared-secret auth; cleartext H2 (mesh/mTLS for confidentiality) |
| Auto-RAG (LLM proxy) | in-proc | untrusted-data framing; scoped response cache |
| Backup/restore | in-proc | manifest SHA-256 verification |

## Reporting

See the repository's security policy for coordinated disclosure. Do not file exploitable issues in
the public tracker.
