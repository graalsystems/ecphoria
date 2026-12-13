# Security & Hardening

This guide covers Ecphoria's security model and the knobs to harden a deployment. Ecphoria is built
for authorized, self-hosted use. It is **secure by default in the one way that matters most**: it
**refuses to start unauthenticated on a non-loopback interface** (bind loopback, enable auth, or set
`gateway.allow_insecure=true` to accept the risk explicitly). See [threat-model.md](threat-model.md)
for the trust boundaries and the guarantees Ecphoria does / does not make; **production deployments
must still enable the controls below.**

## Threat model in one line

Ecphoria holds an agent's memory (events, vectors, state, distilled memories) for one or many
tenants. The assets to protect are: (1) per-tenant data confidentiality/integrity, (2) the Raft
cluster's integrity, (3) secrets (JWT/API keys, provider keys).

## Authentication & authorization

- **Enable auth** (`gateway.auth_enabled = true`). Ecphoria then requires a Bearer token on
  `/api/v1/*`, `/mcp`, and `/v1/chat/completions`. It supports **API keys**, **JWT (HS256)**, and
  **OIDC (RS256/JWKS)**, with RBAC roles (admin/writer/reader/agent).
- **RBAC is enforced on both REST and gRPC.** A Reader token may read but not write on either
  protocol (writes → `403` on REST, `PermissionDenied` on gRPC); `/admin/*` requires the Admin role.
- **API keys can be scoped.** An `api_keys` entry may be `"<key>"` (Writer, no tenant — legacy),
  `"<key>@<tenant>"`, or `"<key>@<tenant>:<role>"`. The client always presents just the secret
  (the part before `@`); the tenant and role are bound to it server-side. Prefer JWT/OIDC for
  per-user tenancy; scoped API keys suit fixed service identities.
- **API keys are hashed at rest.** Keys are held only as SHA-256 digests and compared in constant
  time; a presented token never hits a timing-variable lookup. Provide keys pre-hashed as
  `"sha256:<64-hex>@<tenant>:<role>"` so **no plaintext credential sits in your config/secrets**
  (`KEY=$(openssl rand -hex 32); echo -n "$KEY" | sha256sum`). Plaintext entries still work (hashed
  at load).
- **Rate limiting** is a token bucket keyed per **(identity, tenant)** (`gateway.rate_limit_per_key`),
  so one noisy tenant on a shared key can't exhaust another's budget.
- **Fail-closed:** with `auth_enabled = true` but no api_keys/jwt_secret/OIDC configured, the server
  **refuses to start** (it will not silently run unauthenticated). A `jwt_secret` shorter than 32
  bytes is rejected.
- **PostgreSQL wire (:5432)** authenticates when `auth_enabled`: the **password is the API key / JWT**,
  validated against the same `AuthState` and scoped to the resolved tenant (auth disabled → no
  password step, dev only). Because the password crosses the wire, **enable TLS** (`[gateway.pg_tls]`
  `cert_path`/`key_path`) or keep :5432 on a private subnet / NetworkPolicy. Generate a dev cert with
  `scripts/gen-pg-tls.sh`; in production use a CA-issued cert (cert-manager) and **rotate** it —
  Ecphoria reads the cert at startup, so rotation is a rolling-restart concern: cert-manager renews the
  Secret + [Stakater Reloader](https://github.com/stakater/Reloader) (`reloader.stakater.com/auto:
  "true"`, exposed via the chart's `podAnnotations`) restarts the pods on change (same pattern as the
  Raft certs).
- **A PG connection has a handshake budget** (`gateway.pg_handshake_timeout_secs`, default 10s). A
  socket that opens and never authenticates used to hold one of `max_pg_connections` slots for as
  long as it stayed open — the cheapest denial there is: no credential, no traffic, just open
  sockets. The budget applies to the handshake only; an authenticated session runs as long as it
  likes.
- `/health`, `/ready`, `/metrics` are intentionally unauthenticated (probes / Prometheus scraping);
  restrict them with network policy.

## Multi-tenant isolation

Every read path is tenant-scoped when the caller presents a tenant-scoped JWT: SQL queries are
rewritten to a per-tenant view, `ecphoria_state()`/`ecphoria_search()` are namespaced/filtered, memory
get/delete/history are 404-on-mismatch, semantic search is tenant-filtered, and the LLM proxy scopes
memory-RAG by the authenticated tenant. gRPC RPCs are likewise tenant-scoped **and RBAC-enforced**.
Cross-tenant leak tests live in `tests/integration/tests/tenant_isolation.rs`.

The **audit log** records each request's tenant and client IP (`X-Forwarded-For`/`X-Real-IP`);
`GET /api/v1/admin/audit?tenant=<t>&since=<iso>` filters by tenant (and aggregates across shards).

**Denials are recorded too**, which was not true before 0.2: the log held only requests that got
through — which is to say, exactly the ones nobody asks about afterwards. It now records a rejected
token (`identity: invalid-token`), a request with no credential (`anonymous`), an RBAC refusal (403,
under the identity that tried), a rate-limit rejection (429), and a failed PG-wire password
(`method: PG`, `path: startup`). The presented token is **never** stored — an audit log is not a
place to accumulate other people's credentials, and a mistyped *valid* key would be the worst thing
to keep. The counter `ecphoria_auth_denials_total{protocol,status}` carries the same events for
alerting.

## Secrets

- Provider/API secrets support the **`_FILE` convention** (e.g. `ANTHROPIC_API_KEY_FILE`,
  `OPENAI_API_KEY_FILE`, and core secrets via `resolve_secret`) so you can mount Kubernetes/Docker
  secrets as files instead of plaintext env vars.
- `jwt_secret` and `api_keys` come from config/env; never commit them. Redacted in debug output.

## Webhook ingestion

Webhook signatures are verified **per vendor**, over the raw body, constant-time:

- **GitHub** (and unknown sources): `X-Hub-Signature-256: sha256=<hmac>`.
- **Slack**: `X-Slack-Signature: v0=<hmac>` over `v0:{ts}:{body}`, with a ±5-minute replay window on
  `X-Slack-Request-Timestamp`.
- **Sentry**: `Sentry-Hook-Signature: <hmac>` (raw hex).
- **PagerDuty**: `X-PagerDuty-Signature: v1=<hmac>[,…]` (any match passes).

Configure secrets per source (`gateway.webhook_secrets = ["github=…","slack=…"]`) and/or a global
`gateway.webhook_secret` fallback. Set `gateway.webhook_require_signature = true` to **fail closed** —
reject any webhook to a source with no configured secret. This matters because webhook events flow
into episodic memory → memory distillation → auto-RAG; an unauthenticated forger could otherwise
**poison memory** (see [threat-model.md](threat-model.md#memory-poisoning)).

## Prompt injection / auto-RAG

The LLM proxy retrieves memories/events and injects them into the completion. Retrieved content
originates from arbitrary prior ingestion and is therefore **untrusted**: it is injected into the
**user turn** inside a delimited `<ecphoria_retrieved_context>` block with a framing instruction to
treat it as data — **never** into the system message, so an ingested "ignore previous instructions…"
cannot gain instruction rank. The response cache is keyed by **(tenant, user, retrieved-context
fingerprint)**, so a RAG-augmented answer is never replayed across users or after the underlying
memories change; vector-similarity cache hits are opt-in (`gateway.llm_cache_similarity`).

## Per-document permissions

Every document section (and every memory) carries an optional audience, its **ACL**. Ecphoria
enforces it on every read path; *who a person is* stays the business of the calling integration.

**What a principal is.** An opaque string, compared exactly and case-sensitively. By convention
`user:<lowercased email>`, `group:<directory object id>`, `atlassian:<accountId>` and `org:all`, but
Ecphoria assigns them no meaning. A section is visible to a caller holding the principal set `P` iff
its ACL is `null` (unrestricted) or intersects `P`. An empty list `[]` is **not** `null`: it means
visible to nobody. A principal the source could not resolve stays an opaque string that matches
nobody. ACLs are stored once per distinct set (content-addressed `acl_set` id), so a corpus of
millions of sections with a few thousand distinct audiences costs a few thousand sets.

**Who may assert principals.** Only the `service` role (a read-only key meant for a server-side
integration, `<secret>@<tenant>:service`) and `admin`. They send the principals of the person they
act for in the body (`principals`) or the `X-Ecphoria-Principals` header (comma-separated; the body
wins). Any other role that sends principals, even an empty list, is answered **403
`PRINCIPALS_NOT_ALLOWED`**: a `reader`, `writer` or `agent` key can never widen its own view by
claiming `org:all`. More than 1 000 principals is a 400. The role is derived from the key, never
from the request.

**Fail-closed rules.**

- A caller that asserts no principals sees only unrestricted rows, on every read path.
- Exception, by design: `admin`, and any caller when auth is disabled (dev mode), **bypass** the
  filter *when they assert no principals*; asserting some (even `[]`) filters them like `service`.
- A section the caller may not see, or that the request's filters exclude, answers **404** like a
  section that does not exist: existence is not disclosed.
- The lexical and vector arms filter on the audience *inside* the search (SQL for FTS5,
  `filtered_search` for the HNSW graph) and every candidate is then re-read from DuckDB and checked
  again, so a stale index entry can cost a result slot but cannot show a row. A vector-index entry
  whose attributes are unknown is rejected, never treated as unrestricted. The audience therefore
  reaches no rerank prompt, no auto-RAG context and no excerpt.
- A write that states no audience inherits the audience of the row it confirms or replaces, so a
  plain memory write cannot widen a restricted section; only `/documents/acl` (or a document batch
  that states one) changes it.
- An API key with an unknown role string is rejected when the configuration loads.
- `service` keys may POST only `/documents/search`, `/documents/read` and the read-only tools of
  `/mcp`; `reader` keys only `/documents/search` and `/documents/read`, where they see unrestricted
  documents and nothing else. Both may `GET /documents/stats`.
- `GET /documents/stats` is not an audience-free count: `writer`, `service` and `admin` keys get the
  whole tenant's counts (`restricted` included), but a `reader` key, which asserts no principals,
  counts only the unrestricted documents. `restricted` is 0 for it and a source or container that
  holds only restricted documents does not appear in `by_source` / `by_container`.

**SQL and PG-wire.** SQL (`/query`, PG-wire, gRPC `Query`, the MCP `query` tool) cannot assert
principals. A non-admin caller sees there only rows with no ACL; an admin there is a bypass caller.
Do not hand a SQL-capable key to someone who must not read restricted sections.

**What bypasses the filter by design** (tenant-admin tooling, not retrieval):

- an `admin` key that asserts no principals (and every request when auth is disabled);
- `/admin/tenants/{t}/export` returns the whole tenant, restricted rows included;
- the outbound CDC sink (`/memories/watch` and sink forwarders) emits every change.

Treat each as holding the data of every audience in the tenant. An architecture test
(`auth/acl_guard.rs`) fails the build if a gateway handler reads without a view or uses
`AclView::Bypass` outside an allowlist.

**What is not claimed.** Ecphoria trusts the principals a `service` key asserts: it cannot tell that
the person is who the integration says. Permissions are as fresh as the last `/documents/acl` or
re-ingest; there is no inheritance and no per-field redaction. See the
[threat model](threat-model.md) for the keys that matter most.

## Tool gateway (SSRF)

Registering a downstream MCP server validates the URL shape; **each outbound tool call** then
resolves the host and rejects blocked address ranges (SSRF guard) *before* connecting, and does not
follow redirects. Loopback/private/CGNAT/ULA targets are blocked unless
`gateway.tool_gateway_allow_private_networks = true`; **link-local (incl. the 169.254.169.254 cloud-
metadata endpoint), unspecified and multicast are always blocked.**

## Backup integrity

`backup()` writes a `manifest.json` with per-artifact SHA-256 checksums, store counts, the Ecphoria
version and a capture timestamp; `restore_from_backup()` **verifies the checksums first** and
refuses a corrupted/truncated backup. Note the four store exports are not wrapped in a single global
write barrier, so a backup taken under concurrent writes may be fuzzy at the edges — for a strict
point-in-time image, quiesce writes or snapshot the data volume (Raft restore replays the log to a
consistent point regardless).

## Encryption at rest

Ecphoria's on-disk stores (DuckDB for episodic + memories, SQLite for state, the USearch vector index)
are **plaintext files**. The **supported, recommended mechanism for data-at-rest confidentiality is
volume / disk encryption** — the correct layer for a self-hosted single binary. It is transparent to
Ecphoria, covers *all* four stores uniformly (including backups on the same volume), and needs no
application changes. Application-level per-store encryption would be partial (DuckDB has no encryption
in the bundled version; rusqlite is not SQLCipher; USearch is raw) — we deliberately do **not** ship a
half-measure that would over-claim.

Configure it at the storage layer that hosts `ECPHORIA_STORAGE__DATA_DIR` (default `./data`):

- **Bare metal / VM:** put the data dir on a **LUKS**-encrypted volume
  (`cryptsetup luksFormat …` → `mkfs` → mount), key managed by your KMS / TPM / a passphrase unsealed
  at boot.
- **AWS:** an **encrypted EBS** volume (`Encrypted=true`, a CMK in **KMS**) for the data PVC/instance store.
- **GCP:** a **CMEK**-encrypted Persistent Disk; **Azure:** disk encryption with a Key Vault key.
- **Kubernetes:** a `StorageClass` whose provisioner encrypts (e.g. `ebs.csi.aws.com` with
  `encrypted: "true"` + `kmsKeyId`, or `pd.csi.storage.gke.io` with a CMEK). Point the chart's PVC at
  it via `persistence.storageClass`. Also set `securityContext.readOnlyRootFilesystem: true` so only
  the encrypted data mount is writable.

Secrets in transit (API keys over the network) are a separate concern — enable auth + TLS
(REST/gRPC ingress, PG-wire TLS, Raft mTLS/mesh) as covered above. Per-tenant envelope encryption
(app-level, KMS/age) is a possible future direction (see [ROADMAP](../ROADMAP.md)) but is out of scope
today — volume encryption is the right answer for the self-hosted deployment model.

## Supply chain

Release images are **signed with cosign (keyless, GitHub OIDC)** and carry a **SLSA build-provenance
attestation** plus an **SPDX SBOM** attestation (also attached to the GitHub Release). Verify before
deploying:

```bash
# Signature — issuer is GitHub Actions, identity is this repo's release workflow.
cosign verify ghcr.io/graalsystems/ecphoria:<tag> \
  --certificate-identity-regexp 'https://github.com/graalsystems/ecphoria/.github/workflows/release.yml@.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com

# SBOM attestation.
cosign verify-attestation --type spdxjson ghcr.io/graalsystems/ecphoria:<tag> \
  --certificate-identity-regexp 'https://github.com/graalsystems/ecphoria/.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com

# Build provenance (SLSA).
gh attestation verify oci://ghcr.io/graalsystems/ecphoria:<tag> --repo graalsystems/ecphoria
```

CI also runs `cargo-audit` (RUSTSEC advisories) and `cargo-deny` (license/ban policy) on every build.

## TLS on the HTTP port

`gateway.tls.cert_path` / `key_path` make the REST/MCP/proxy port serve https only, with the
certificate reloaded from disk when it changes. A half-configured pair refuses to start. The gRPC
port (9432) serves TLS with the same certificate and the same reload (ALPN `h2` only; a plaintext
gRPC client is refused, no fallback). The Raft RPC identity is unchanged (see below). Operational detail: `docs/deployment.md`, "Gateway TLS".

## Cluster (Raft) security

- **Inter-node authentication:** set `ECPHORIA_CLUSTER__SECRET` to require a shared Bearer token on
  every Raft RPC. A node without the token is rejected (constant-time check), so an unauthorized
  node cannot inject AppendEntries/Vote and corrupt the log/state machine. **Set this for any
  multi-node deployment.** It supports the **`_FILE` convention** (`ECPHORIA_CLUSTER__SECRET_FILE`),
  so you can mount it from a Kubernetes/Docker secret instead of a plaintext env var.
- **Encryption in transit:** the Raft gRPC transport is HTTP/2 cleartext. For confidentiality, run
  inter-node traffic over a **service mesh / mTLS** (Istio, Linkerd) or a private network. (App-level
  TLS is a future option; the shared secret above gives authentication today.)
- The Raft log + wire format are binary (MessagePack). On a version upgrade that changes the format,
  **wipe each node's Raft data dir** (the log rebuilds from the leader/snapshot).
- **Certificate rotation:** tonic builds its TLS config **once at startup**, so rotating the Raft
  certs is a **rolling-restart** concern, not in-process hot reload. Recommended: cert-manager renews
  the TLS Secret + [Stakater Reloader](https://github.com/stakater/Reloader) restarts the pods on
  Secret change. The chart exposes `podAnnotations` for this (set `reloader.stakater.com/auto: "true"`).

## Sharded mode (multi-shard write scaling)

- Writes route **by tenant** to the owning shard; a tenant's data lives entirely on one shard.
  **REST + MCP + the LLM proxy** are shard-routed at the gateway. **gRPC (:9432) and the PostgreSQL
  wire (:5432) are NOT shard-routed** — connect those clients to the owning shard's service directly
  (or route by tenant at a gRPC/L4-aware load balancer). Admin endpoints are served locally;
  `/admin/audit` aggregates across shards.
- The shard ring (`cluster.shards`) and per-shard URLs (`shard_base_urls`) must be **uniform across
  the fleet** so every pod hashes tenants to the same shard. The Helm chart sets these.

## Data lifecycle / compliance

- **Right to be forgotten:** `DELETE /api/v1/admin/tenants/{tenant_id}` (admin only) erases a
  tenant's data across **all** stores — episodic events + sessions, memories + their vectors, agent
  state, and event embeddings — returning a per-store summary.
- **Durable audit log:** set `gateway.audit_db_path` to a file path (default is file-backed) so the
  auth audit trail survives restarts. `:memory:`/empty = non-durable.
- **Retention:** per-source episodic retention + state TTL; memory decay-based forgetting.

## Resource limits

- Body limit 16 MB; per-batch ingest cap 10k events; SQL `query.max_rows` cap (default 10k), also
  applied to `memory_all`/`session_list`/`query_by_source` to prevent unbounded result sets.
- Connection limits on PG wire (semaphore) and a configurable DuckDB read pool
  (`...__READ_POOL_SIZE`). A PG connection that has not authenticated within
  `gateway.pg_handshake_timeout_secs` is closed, so a slot cannot be held by a silent socket.
- **The parsers that read untrusted input are property-tested**, because a panic on the ingest path
  is a denial of service: the webhook normalizers (every vendor, arbitrary JSON), the tenant SQL
  rewriter, the Markdown chunker, the fact validator and the JSON-Schema subset validator. The
  properties are "never panics", "deterministic", and — for the chunker — "every section keeps a
  unique, stable address". That last one has already caught a real bug: a document containing a
  blank heading addressed that section as the document itself, so a re-import silently kept one of
  the two sections and dropped the other.

## Deployment hardening checklist (Kubernetes)

- [ ] `auth_enabled=true` with real credentials (or OIDC); strong `jwt_secret` (≥32 bytes).
- [ ] API keys provided **pre-hashed** (`sha256:<hex>@tenant:role`) so no plaintext secret at rest.
- [ ] `ECPHORIA_CLUSTER__SECRET` set on every node (multi-node).
- [ ] Webhook secrets set per source (`webhook_secrets`) and `webhook_require_signature=true`.
- [ ] `tool_gateway_allow_private_networks` left **false** unless downstream MCP servers are on a
      trusted private network.
- [ ] Secrets mounted via `_FILE` / k8s Secrets, not plaintext env.
- [ ] `:5432` (PG wire) and `:9433` (Raft) NOT exposed publicly; NetworkPolicy restricting pod-to-pod
      and ingress. (PG wire carries the API key as the password — **needs TLS or a private network**.)
- [ ] Pod `securityContext`: `runAsNonRoot`, drop ALL capabilities, `readOnlyRootFilesystem` where
      possible; resource requests/limits set.
- [ ] mTLS via mesh for inter-node + client traffic (or TLS-terminating ingress).
- [ ] `allow_insecure` is **false** (default); the server refuses unauthenticated public binds.
- [ ] Durable `audit_db_path` on a PVC; CI runs the RUSTSEC `cargo-audit` job. Alert on
      `ecphoria_auth_denials_total` — a burst of 401s is the signal you want before the breach, not
      after it.
- [ ] Scheduled backups with a **result**: the chart's `backup.cronjob`, not only the in-process
      timer. Alert on the job's absence as well as its failure — a CronJob that stopped being
      scheduled produces no failed job at all (`docs/backup-restore.md`).
- [ ] Restore drills: confirm `restore_from_backup` passes manifest verification on your backups.
