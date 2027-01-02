//! Gateway server — starts all protocol listeners.

use std::sync::Arc;

use ecphoria_cluster::ClusterCoordinator;
use ecphoria_core::EcphoriaEngine;
use metrics_exporter_prometheus::PrometheusHandle;
use tokio::net::TcpListener;

use crate::Result;

/// Configuration for the gateway.
#[derive(Clone, serde::Deserialize)]
#[serde(default)]
pub struct GatewayConfig {
    pub listen: String,
    pub pg_listen: String,
    pub grpc_listen: String,
    pub mcp_enabled: bool,
    pub llm_proxy_enabled: bool,
    pub auth_enabled: bool,
    /// Explicit opt-out of the secure-by-default startup guard: allow serving WITHOUT
    /// authentication on non-loopback interfaces (trusted/isolated networks only).
    /// Off by default — an unauthenticated Ecphoria is an open read/write database.
    #[serde(default)]
    pub allow_insecure: bool,
    pub max_pg_connections: usize,
    /// Seconds a PG-wire connection may take to authenticate before it is closed.
    ///
    /// Bounds the one thing that costs an attacker nothing: opening `max_pg_connections` sockets
    /// and never speaking. Applies to the handshake only — an authenticated session then runs as
    /// long as it likes. 0 disables it (not recommended on an exposed port).
    #[serde(default = "default_pg_handshake_timeout_secs")]
    pub pg_handshake_timeout_secs: u64,
    /// API keys that are allowed to access the server (when auth_enabled = true).
    /// Entry forms: `<secret>`, `<secret>@<tenant>`, `<secret>@<tenant>:<role>`; the secret part
    /// may be `sha256:<64-hex>` (digest of the secret) so no plaintext credential sits at rest.
    /// Accepts a TOML array or a comma-separated string (`ECPHORIA_GATEWAY__API_KEYS="k1,k2"`).
    #[serde(default, deserialize_with = "de_string_or_seq")]
    pub api_keys: Vec<String>,
    /// HMAC-SHA256 secret for JWT token validation.
    #[serde(default)]
    pub jwt_secret: Option<String>,
    /// Allowed CORS origins. Empty = permissive (dev only).
    /// Accepts a TOML array or a comma-separated string (env var form).
    #[serde(default, deserialize_with = "de_string_or_seq")]
    pub cors_origins: Vec<String>,
    /// Maximum requests per second per API key (token bucket). 0 = unlimited.
    #[serde(default)]
    pub rate_limit_per_key: u32,
    /// OIDC configuration for federated SSO authentication.
    #[serde(default)]
    pub oidc: crate::auth::oidc::OidcConfig,
    /// Durable audit-log path (file-backed DuckDB). Empty/`:memory:` = in-memory (non-durable).
    #[serde(default)]
    pub audit_db_path: String,
    /// Global fallback HMAC secret for verifying incoming webhook signatures, applied to any
    /// source without a specific entry in `webhook_secrets`. When set, unsigned/mis-signed
    /// webhooks for that source are rejected.
    #[serde(default)]
    pub webhook_secret: Option<String>,
    /// Per-source webhook secrets as `source=secret` entries (e.g. `"github=...","slack=..."`).
    /// The signature *scheme* is chosen per vendor. Accepts a TOML array or a comma-separated
    /// string (env var form).
    #[serde(default, deserialize_with = "de_string_or_seq")]
    pub webhook_secrets: Vec<String>,
    /// Fail-closed webhooks: reject any webhook to a source that has no configured secret. Off by
    /// default (unsigned sources are accepted, for local dev); enable in production so a source
    /// can't forge events into episodic memory.
    #[serde(default)]
    pub webhook_require_signature: bool,
    /// When true, reject non-Admin credentials that carry no tenant (a bare API key or a token with
    /// no `tenant_id`). Off by default; enable for strict multi-tenant isolation.
    #[serde(default)]
    pub require_tenant: bool,
    /// LLM-proxy response cache: also serve vector-similarity matches (≥0.95), not just exact
    /// ones. Off by default — similarity-matching factual answers can conflate near-identical
    /// prompts ("balance of cust_42" vs "cust_43"). Hits are always scoped to
    /// (tenant, user, retrieved-context) either way.
    #[serde(default)]
    pub llm_cache_similarity: bool,
    /// MCP tool-gateway SSRF policy: allow outbound tool calls to loopback/private/CGNAT/ULA
    /// addresses. Off by default (block them). Enable for local dev or a trusted internal
    /// network where downstream MCP servers legitimately live on private IPs. The cloud-metadata
    /// endpoint and other link-local addresses are blocked regardless.
    #[serde(default)]
    pub tool_gateway_allow_private_networks: bool,
    /// Optional TLS for the PostgreSQL wire listener (:5432). When set, the PG password (= API
    /// key/JWT) is encrypted in transit. Strongly recommended if :5432 is reachable off-localhost.
    #[serde(default)]
    pub pg_tls: Option<crate::pg_wire::handler::PgTlsConfig>,
    /// Outbound CDC sink: when set, each memory lifecycle change (upserted/superseded/expired) and
    /// state change (set/deleted) is POSTed as JSON to this URL — each tagged with a `stream`
    /// (`memory`|`state`) + normalized `event` — to mirror them into a downstream system (search
    /// index, data warehouse, event bus). Empty = disabled. Delivery is best-effort at-least-once
    /// with bounded retry; the operator configures a trusted endpoint (no SSRF guard applies).
    #[serde(default)]
    pub cdc_sink_url: Option<String>,
    /// **Public read-only publish** (like Obsidian Publish): when true, exposes UNAUTHENTICATED
    /// read-only endpoints (`/public`, `/public/memories`) serving ONLY memories explicitly marked
    /// `metadata.published = true` for `publish_tenant`. Off by default — this deliberately exposes
    /// data to the internet, so it is opt-in and serves only the published subset.
    #[serde(default)]
    pub publish_enabled: bool,
    /// The tenant whose published memories are exposed when `publish_enabled` (default `"default"`).
    #[serde(default)]
    pub publish_tenant: Option<String>,
    /// Admin console theming (the top-level `[ui]` section, not `[gateway.ui]`; the server binary
    /// copies it here). See [`crate::rest::ui`].
    #[serde(skip)]
    pub ui: crate::rest::ui::UiConfig,
    /// TLS for the HTTP listener (REST, MCP, metrics, probes): `cert_path` and `key_path`, both or
    /// neither (`ECPHORIA_GATEWAY__TLS__CERT_PATH` / `ECPHORIA_GATEWAY__TLS__KEY_PATH`). One without
    /// the other refuses to start. The files are re-read when they change, so a rotated certificate
    /// is served without a restart. gRPC is not covered.
    #[serde(default)]
    pub tls: crate::tls::GatewayTlsConfig,
    /// Deadline of an ordinary HTTP request, in seconds (default 30). A request that outlives it is
    /// answered 504 `REQUEST_TIMEOUT`.
    #[serde(default = "default_request_timeout_secs")]
    pub request_timeout_secs: u64,
    /// Deadline of a document write (`POST /documents`, `/batch`, `/acl`, `/expire`, `/prune`), in
    /// seconds (default 300): a few hundred documents embedded by a remote provider do not fit in 30.
    #[serde(default = "default_documents_timeout_secs")]
    pub documents_timeout_secs: u64,
}

fn default_request_timeout_secs() -> u64 {
    30
}

fn default_documents_timeout_secs() -> u64 {
    300
}

impl std::fmt::Debug for GatewayConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayConfig")
            .field("listen", &self.listen)
            .field("pg_listen", &self.pg_listen)
            .field("grpc_listen", &self.grpc_listen)
            .field("mcp_enabled", &self.mcp_enabled)
            .field("llm_proxy_enabled", &self.llm_proxy_enabled)
            .field("auth_enabled", &self.auth_enabled)
            .field("allow_insecure", &self.allow_insecure)
            .field("max_pg_connections", &self.max_pg_connections)
            .field("pg_handshake_timeout_secs", &self.pg_handshake_timeout_secs)
            .field("api_keys", &format!("[{} keys]", self.api_keys.len()))
            .field("jwt_secret", &self.jwt_secret.as_ref().map(|_| "***"))
            .field("cors_origins", &self.cors_origins)
            .field("rate_limit_per_key", &self.rate_limit_per_key)
            .field("oidc_enabled", &self.oidc.enabled)
            .field("audit_db_path", &self.audit_db_path)
            .field("ui", &self.ui)
            .field("tls", &self.tls)
            .field("request_timeout_secs", &self.request_timeout_secs)
            .field("documents_timeout_secs", &self.documents_timeout_secs)
            .finish()
    }
}

/// Ten seconds: long enough for a TLS handshake plus a password round-trip over a slow link,
/// short enough that holding a connection slot costs something.
fn default_pg_handshake_timeout_secs() -> u64 {
    10
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            listen: "0.0.0.0:8432".into(),
            pg_listen: "0.0.0.0:5432".into(),
            grpc_listen: "0.0.0.0:9432".into(),
            mcp_enabled: true,
            llm_proxy_enabled: false,
            auth_enabled: false,
            allow_insecure: false,
            max_pg_connections: 256,
            pg_handshake_timeout_secs: default_pg_handshake_timeout_secs(),
            api_keys: vec![],
            jwt_secret: None,
            cors_origins: vec![],
            rate_limit_per_key: 0,
            oidc: crate::auth::oidc::OidcConfig::default(),
            audit_db_path: "./data/audit.duckdb".into(),
            webhook_secret: None,
            webhook_secrets: vec![],
            webhook_require_signature: false,
            require_tenant: false,
            llm_cache_similarity: false,
            tool_gateway_allow_private_networks: false,
            pg_tls: None,
            cdc_sink_url: None,
            publish_enabled: false,
            publish_tenant: None,
            ui: crate::rest::ui::UiConfig::default(),
            tls: crate::tls::GatewayTlsConfig::default(),
            request_timeout_secs: default_request_timeout_secs(),
            documents_timeout_secs: default_documents_timeout_secs(),
        }
    }
}

/// The reqwest client for pod-to-pod HTTP hops.
///
/// Trusts, besides the system roots, the PEM at `ca_path` when one is configured, else the
/// gateway's own certificate chain (so a fleet sharing one self-signed certificate works with no
/// extra setting). A file that cannot be read or parsed is a startup error: a silent fallback would
/// surface later as every forwarded write failing its handshake.
pub(crate) fn forwarding_client(
    ca_path: Option<&str>,
    gateway_tls: Option<&crate::tls::TlsPaths>,
    hop_timeout: std::time::Duration,
) -> Result<reqwest::Client> {
    // A write that has to cross one hop should fail rather than hang a client, but not sooner
    // than the leader would have answered it: the hop waits as long as the longest request
    // deadline, and this node's own deadline (per route) is what cuts a request short.
    let mut builder = reqwest::Client::builder().timeout(hop_timeout);
    let root_file: Option<std::path::PathBuf> = match (ca_path, gateway_tls) {
        (Some(p), _) => Some(p.into()),
        (None, Some(t)) => Some(t.cert.clone()),
        (None, None) => None,
    };
    if let Some(path) = root_file {
        let pem = std::fs::read(&path).map_err(|e| {
            crate::Error::Tls(format!(
                "reading the CA for peer HTTP forwarding '{}': {e}",
                path.display()
            ))
        })?;
        let config = crate::tls::client_config_trusting(&pem).map_err(|e| {
            crate::Error::Tls(format!(
                "the CA for peer HTTP forwarding '{}': {e}",
                path.display()
            ))
        })?;
        builder = builder.use_preconfigured_tls(config);
    }
    builder
        .build()
        .map_err(|e| crate::Error::Tls(format!("building the peer HTTP client: {e}")))
}

/// Whether a `host:port` bind address targets only the loopback interface. Anything that does
/// not parse as a loopback socket address (wildcards, hostnames, malformed input) is treated as
/// NON-loopback — the guard errs toward refusing exposure.
fn is_loopback_bind(addr: &str) -> bool {
    if let Ok(sa) = addr.parse::<std::net::SocketAddr>() {
        return sa.ip().is_loopback();
    }
    match addr.rsplit_once(':') {
        Some((host, _port)) => host == "localhost",
        None => false,
    }
}

/// Deserialize a string list from either a sequence (TOML array) or a comma-separated string
/// (env var form) — the `config` crate cannot turn a plain env string into a `Vec` on its own.
fn de_string_or_seq<'de, D>(deserializer: D) -> std::result::Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::{SeqAccess, Visitor};
    use std::fmt;

    struct StringOrSeq;
    impl<'de> Visitor<'de> for StringOrSeq {
        type Value = Vec<String>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a comma-separated string or a sequence of strings")
        }
        fn visit_str<E>(self, s: &str) -> std::result::Result<Self::Value, E> {
            Ok(s.split(',')
                .map(|x| x.trim().to_string())
                .filter(|x| !x.is_empty())
                .collect())
        }
        fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let mut out = Vec::new();
            while let Some(x) = seq.next_element::<String>()? {
                out.push(x);
            }
            Ok(out)
        }
    }
    deserializer.deserialize_any(StringOrSeq)
}

/// The gateway server — owns all protocol listeners.
pub struct GatewayServer {
    _engine: Arc<EcphoriaEngine>,
    _config: GatewayConfig,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    pg_handle: Option<crate::pg_wire::handler::PgWireHandle>,
    grpc_handle: Option<crate::grpc::service::GrpcHandle>,
    /// Where the HTTP listener is bound (the real port when `listen` asked for 0).
    http_addr: std::net::SocketAddr,
    /// Whether the HTTP listener serves TLS.
    http_tls: bool,
    /// The certificate-reload watcher, stopped on shutdown.
    tls_reload: Option<tokio::task::JoinHandle<()>>,
    /// The HTTP accept loop, awaited on shutdown so in-flight requests drain.
    http_task: Option<tokio::task::JoinHandle<()>>,
}

impl GatewayServer {
    /// Start all protocol listeners.
    ///
    /// If a `PrometheusHandle` is provided, a `/metrics` endpoint is exposed.
    pub async fn start(
        engine: Arc<EcphoriaEngine>,
        config: GatewayConfig,
        prometheus: Option<PrometheusHandle>,
        coordinator: Option<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
    ) -> Result<Self> {
        Self::start_with_modules(engine, config, prometheus, coordinator, Vec::new()).await
    }

    /// [`GatewayServer::start`] with add-on modules: each module's router is mounted at
    /// `/api/v1/modules/<name>`, behind the same layers as the built-in routes, and listed by
    /// `GET /health`. A module whose routes cannot be mounted fails the start before any listener
    /// is bound.
    pub async fn start_with_modules(
        engine: Arc<EcphoriaEngine>,
        config: GatewayConfig,
        prometheus: Option<PrometheusHandle>,
        coordinator: Option<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
        modules: Vec<crate::rest::ModuleRoutes>,
    ) -> Result<Self> {
        // A mistyped `[ui]` theme must stop the server, not silently serve the default look.
        crate::rest::ui::UiAssets::load(&config.ui).map_err(crate::Error::Rest)?;

        // ── Secure-by-default guard ──────────────────────────────────
        // A memory engine holds personal data by construction; an unauthenticated server
        // listening on a non-loopback interface is an open read/write database on the network.
        // Refuse that posture unless it is explicitly requested.
        if !config.auth_enabled {
            let exposed: Vec<&str> = [&config.listen, &config.pg_listen, &config.grpc_listen]
                .into_iter()
                .map(String::as_str)
                .filter(|a| !is_loopback_bind(a))
                .collect();
            if !exposed.is_empty() {
                if config.allow_insecure {
                    tracing::warn!(
                        addrs = ?exposed,
                        "INSECURE: serving WITHOUT authentication on non-loopback interfaces \
                         (allow_insecure=true) — anyone who can reach these ports can read and \
                         write all data"
                    );
                } else {
                    return Err(crate::Error::Auth(format!(
                        "refusing to start: auth_enabled=false while binding non-loopback \
                         interfaces ({}). Fix one of: (1) enable auth — [gateway] \
                         auth_enabled=true + api_keys (ECPHORIA_GATEWAY__AUTH_ENABLED=true, \
                         ECPHORIA_GATEWAY__API_KEYS=\"<key>\"); (2) bind loopback only, e.g. \
                         listen=\"127.0.0.1:8432\"; or (3) explicitly accept the risk on a \
                         trusted network: allow_insecure=true \
                         (ECPHORIA_GATEWAY__ALLOW_INSECURE=true).",
                        exposed.join(", ")
                    )));
                }
            }
        }

        // A typo'd role (`key@tenant:servce`) used to become `writer`. Refuse to start instead.
        crate::auth::middleware::validate_api_keys(&config.api_keys)
            .map_err(|e| crate::Error::Auth(format!("invalid gateway.api_keys: {e}")))?;

        // Half-configured TLS is refused before anything is bound: serving clear text because one
        // path was forgotten is exactly the failure to prevent.
        let tls_paths = config.tls.resolve()?;
        let tls_acceptor = match &tls_paths {
            Some(paths) => Some(crate::tls::SharedAcceptor::load(paths)?),
            None => None,
        };

        let listen_addr = config.listen.clone();

        // Fleet-shared cluster secret — authenticates the internal shard-forward rate-limit marker.
        let cluster_secret = match coordinator.as_ref() {
            Some(coord) => coord.read().await.secret(),
            None => None,
        };

        // Build REST router with engine state and optional auth
        let auth_state = if config.auth_enabled {
            let state = if config.oidc.enabled {
                crate::auth::middleware::AuthState::with_oidc(
                    config.api_keys.clone(),
                    config.jwt_secret.clone(),
                    config.oidc.clone(),
                    config.rate_limit_per_key,
                )
            } else {
                crate::auth::middleware::AuthState::new(
                    config.api_keys.clone(),
                    config.jwt_secret.clone(),
                    config.rate_limit_per_key,
                )
            };
            // Make the audit log durable (file-backed) for compliance; apply the tenant policy.
            let state = state
                .with_audit_path(&config.audit_db_path)
                .with_require_tenant(config.require_tenant)
                .with_shard_forward_secret(cluster_secret.clone());
            // Reject a weak JWT secret (HS256 needs ≥32 bytes of entropy).
            if let Some(secret) = &config.jwt_secret {
                if secret.len() < 32 {
                    return Err(crate::Error::Auth(format!(
                        "jwt_secret is too short ({} bytes); HS256 requires at least 32 bytes",
                        secret.len()
                    )));
                }
            }
            // Fail CLOSED: refuse to start unauthenticated when auth was explicitly requested,
            // rather than silently disabling it (a dangerous misconfiguration otherwise).
            if state.is_empty() {
                return Err(crate::Error::Auth(
                    "auth_enabled=true but no api_keys, jwt_secret, or OIDC configured — refusing \
                     to start (fail-closed). Configure a credential or set auth_enabled=false."
                        .into(),
                ));
            }
            tracing::info!(
                api_keys = config.api_keys.len(),
                jwt = config.jwt_secret.is_some(),
                oidc = config.oidc.enabled,
                rate_limit = config.rate_limit_per_key,
                "Authentication enabled"
            );
            Some(state)
        } else {
            None
        };

        // Build cluster state for leader-forwarding middleware. `peer_http` is what lets a
        // follower forward a write instead of answering a 307 the client cannot follow.
        // The client for the hops between pods (leader forwarding, shard routing). `https://` peer
        // URLs verify the peer's certificate against the system roots plus an extra root: the
        // configured `cluster.peer_http_ca_path`, else this gateway's own certificate (a fleet
        // that mounts one self-signed certificate on every pod needs no other setting).
        let forward_client = match coordinator.as_ref() {
            Some(coord) => {
                let ca = coord.read().await.peer_http_ca_path();
                let hop = crate::rest::routes::RequestTimeouts::from_config(&config).longest();
                forwarding_client(ca.as_deref(), tls_paths.as_ref(), hop)?
            }
            None => reqwest::Client::new(),
        };

        let cluster_state = match coordinator.as_ref() {
            Some(coord) => {
                let peer_http = coord.read().await.peer_http();
                if peer_http.is_empty() {
                    tracing::warn!(
                        "cluster.peer_http is not set — followers will answer writes with a 307 \
                         naming the leader by id, which an ordinary HTTP client cannot follow. \
                         Behind a Service that means (N-1)/N of writes fail for such a client."
                    );
                }
                Some(crate::cluster::leader_forward::ClusterState::with_client(
                    coord.clone(),
                    peer_http,
                    forward_client.clone(),
                ))
            }
            None => None,
        };

        // Build shard-routing state from the cluster config (the router gates on shards > 1).
        let shard_state = match coordinator.as_ref() {
            Some(coord) => {
                let c = coord.read().await;
                Some(crate::cluster::shard_route::ShardRoutingState {
                    router: std::sync::Arc::new(c.shard_router()),
                    my_shard: c.shard_index(),
                    base_urls: std::sync::Arc::new(c.shard_base_urls()),
                    http: forward_client.clone(),
                    forward_secret: cluster_secret.clone().map(std::sync::Arc::new),
                })
            }
            None => None,
        };

        // gRPC + PG wire share the same auth state (tenant scoping + token validation) and shard routing.
        let grpc_auth = auth_state.clone();
        let grpc_shard = shard_state.clone();
        let pg_auth = auth_state.clone();
        let pg_shard = shard_state.clone();
        // Auth for the cluster admin routes (they are mounted after the global layers below, so
        // they need auth applied explicitly rather than inheriting it).
        let raft_auth = auth_state.clone();

        let mut app = crate::rest::router_with_engine_auth_and_modules(
            engine.clone(),
            auth_state,
            cluster_state,
            shard_state,
            &config,
            modules,
        )
        .map_err(|e| crate::Error::Rest(e.to_string()))?;

        if let Some(handle) = prometheus {
            app = app.route(
                "/metrics",
                axum::routing::get(move || {
                    let h = handle.clone();
                    async move { h.render() }
                }),
            );
        }

        // Mount cluster admin endpoints if cluster mode is active. The hot-path Raft RPCs
        // (AppendEntries/Vote/InstallSnapshot) are served over gRPC by the coordinator on the
        // Raft port — only the low-traffic admin routes live on the HTTP app.
        if let Some(ref coord) = coordinator {
            let coord_read = coord.read().await;
            if let Some(raft_instance) = coord_read.raft() {
                let mut raft_router =
                    crate::cluster::raft_routes::raft_router(Arc::new(raft_instance.clone()));
                // These routes change Raft cluster membership — they must NEVER be reachable
                // unauthenticated. Because the router is merged after the global layers, apply auth
                // here explicitly; `require_auth` gates `/cluster/*` on the Admin role (see
                // auth::middleware). When auth is disabled they stay open (dev posture, same as the
                // rest of the API) — bind :8432 to a trusted network in that case.
                if let Some(state) = raft_auth {
                    raft_router = raft_router.route_layer(axum::middleware::from_fn_with_state(
                        state,
                        crate::auth::middleware::require_auth,
                    ));
                }
                app = app.merge(raft_router);
                tracing::info!("Cluster admin endpoints mounted (/cluster/status, /cluster/*)");
            }
        }

        // Bind TCP listener
        let listener = TcpListener::bind(&listen_addr)
            .await
            .map_err(|e| crate::Error::Bind(format!("failed to bind {listen_addr}: {e}")))?;

        let local_addr = listener
            .local_addr()
            .map_err(|e| crate::Error::Bind(e.to_string()))?;

        tracing::info!(%local_addr, tls = tls_acceptor.is_some(), "HTTP server listening");

        // Spawn HTTP server with graceful shutdown
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let http_tls = tls_acceptor.is_some();
        let grpc_tls = tls_acceptor.clone();
        let mut tls_reload = None;
        let http_task = match tls_acceptor {
            Some(acceptor) => {
                if let Some(paths) = tls_paths.clone() {
                    tls_reload = Some(crate::tls::spawn_reload(
                        acceptor.clone(),
                        paths,
                        crate::tls::RELOAD_POLL,
                    ));
                }
                tokio::spawn(crate::tls::serve(listener, app, acceptor, async {
                    let _ = shutdown_rx.await;
                }))
            }
            None => tokio::spawn(async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .ok();
            }),
        };

        // Start PG wire protocol server
        let pg_addr = config.pg_listen.clone();
        let max_pg = config.max_pg_connections;
        let pg_handle = match crate::pg_wire::handler::start_pg_wire(
            &pg_addr,
            engine.clone(),
            max_pg,
            pg_auth,
            pg_shard,
            config.pg_tls.clone(),
            // 0 = no budget; anything else is a handshake deadline.
            std::time::Duration::from_secs(if config.pg_handshake_timeout_secs == 0 {
                u64::MAX / 2
            } else {
                config.pg_handshake_timeout_secs
            }),
        )
        .await
        {
            Ok(handle) => Some(handle),
            Err(e) => {
                tracing::warn!(%pg_addr, error = %e, "failed to start PG wire server (non-fatal)");
                None
            }
        };

        // Start gRPC server
        let grpc_addr = config.grpc_listen.clone();
        let grpc_handle = match crate::grpc::service::start_grpc(
            &grpc_addr,
            engine.clone(),
            grpc_auth,
            grpc_shard,
            grpc_tls,
        )
        .await
        {
            Ok(handle) => Some(handle),
            Err(e) => {
                tracing::warn!(%grpc_addr, error = %e, "failed to start gRPC server (non-fatal)");
                None
            }
        };

        // Outbound CDC sink: mirror memory + state changes to a downstream system (leader-gated).
        if let Some(sink_url) = config.cdc_sink_url.clone().filter(|u| !u.is_empty()) {
            crate::cdc::spawn(engine.clone(), sink_url, coordinator.clone());
        }

        Ok(Self {
            _engine: engine,
            _config: config,
            shutdown_tx: Some(shutdown_tx),
            pg_handle,
            grpc_handle,
            http_addr: local_addr,
            http_tls,
            tls_reload,
            http_task: Some(http_task),
        })
    }

    /// The address the HTTP listener is bound to (useful when `listen` used port 0).
    pub fn http_addr(&self) -> std::net::SocketAddr {
        self.http_addr
    }

    /// Whether the HTTP listener serves TLS.
    pub fn http_tls(&self) -> bool {
        self.http_tls
    }

    /// Gracefully shut down all listeners.
    ///
    /// Signals HTTP, PG wire, and gRPC servers to stop accepting new connections,
    /// then waits up to 10 seconds for in-flight connections to drain.
    pub async fn shutdown(mut self) -> Result<()> {
        let drain_timeout = std::time::Duration::from_secs(10);

        // Signal HTTP server
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.tls_reload.take() {
            h.abort();
        }
        if let Some(h) = self.http_task.take() {
            if tokio::time::timeout(drain_timeout, h).await.is_err() {
                tracing::warn!("HTTP server still draining after {drain_timeout:?}");
            }
        }

        // Signal gRPC server (uses tonic's graceful shutdown)
        if let Some(handle) = self.grpc_handle.take() {
            handle.shutdown();
        }

        // Drain PG wire connections with timeout
        if let Some(handle) = self.pg_handle.take() {
            handle.shutdown(drain_timeout).await;
        }

        tracing::info!("Gateway shut down");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn gateway_lifecycle() {
        let engine = Arc::new(
            EcphoriaEngine::new(ecphoria_core::CoreConfig::in_memory())
                .await
                .unwrap(),
        );
        // Use port 0 so OS picks a free port
        let config = GatewayConfig {
            listen: "127.0.0.1:0".into(),
            pg_listen: "127.0.0.1:0".into(),
            grpc_listen: "127.0.0.1:0".into(),
            ..Default::default()
        };
        let gateway = GatewayServer::start(
            engine,
            config,
            None,
            None::<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
        )
        .await
        .unwrap();
        gateway.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn unauthenticated_public_bind_refuses_to_start() {
        let engine = Arc::new(
            EcphoriaEngine::new(ecphoria_core::CoreConfig::in_memory())
                .await
                .unwrap(),
        );
        // auth off + a wildcard bind = an open database on the network → must fail.
        let config = GatewayConfig {
            listen: "0.0.0.0:0".into(),
            pg_listen: "127.0.0.1:0".into(),
            grpc_listen: "127.0.0.1:0".into(),
            ..Default::default()
        };
        let result = GatewayServer::start(
            engine,
            config,
            None,
            None::<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
        )
        .await;
        assert!(result.is_err(), "insecure public bind must be refused");
    }

    #[tokio::test]
    async fn allow_insecure_overrides_the_public_bind_guard() {
        let engine = Arc::new(
            EcphoriaEngine::new(ecphoria_core::CoreConfig::in_memory())
                .await
                .unwrap(),
        );
        let config = GatewayConfig {
            listen: "0.0.0.0:0".into(),
            pg_listen: "127.0.0.1:0".into(),
            grpc_listen: "127.0.0.1:0".into(),
            allow_insecure: true,
            ..Default::default()
        };
        let gateway = GatewayServer::start(
            engine,
            config,
            None,
            None::<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
        )
        .await
        .expect("explicit allow_insecure must start (with a loud warning)");
        gateway.shutdown().await.unwrap();
    }

    #[test]
    fn loopback_bind_detection() {
        assert!(is_loopback_bind("127.0.0.1:8432"));
        assert!(is_loopback_bind("127.1.2.3:1"));
        assert!(is_loopback_bind("[::1]:9432"));
        assert!(is_loopback_bind("localhost:5432"));
        assert!(!is_loopback_bind("0.0.0.0:8432"));
        assert!(!is_loopback_bind("[::]:8432"));
        assert!(!is_loopback_bind("192.168.1.10:5432"));
        assert!(!is_loopback_bind("example.com:80"));
        assert!(!is_loopback_bind("garbage"));
    }

    #[test]
    fn api_keys_deserialize_from_comma_string() {
        // The env-var shape: ECPHORIA_GATEWAY__API_KEYS="k1@acme,k2@beta:reader".
        let config: GatewayConfig =
            toml::from_str(r#"api_keys = "k1@acme, k2@beta:reader""#).unwrap();
        assert_eq!(config.api_keys, vec!["k1@acme", "k2@beta:reader"]);
    }

    #[tokio::test]
    async fn auth_enabled_without_credentials_fails_closed() {
        let engine = Arc::new(
            EcphoriaEngine::new(ecphoria_core::CoreConfig::in_memory())
                .await
                .unwrap(),
        );
        let config = GatewayConfig {
            listen: "127.0.0.1:0".into(),
            auth_enabled: true, // but no api_keys / jwt_secret / OIDC
            ..Default::default()
        };
        let result = GatewayServer::start(
            engine,
            config,
            None,
            None::<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
        )
        .await;
        assert!(result.is_err(), "must refuse to start (fail-closed)");
    }

    #[tokio::test]
    async fn api_key_with_unknown_role_refuses_to_start() {
        let engine = Arc::new(
            EcphoriaEngine::new(ecphoria_core::CoreConfig::in_memory())
                .await
                .unwrap(),
        );
        let config = GatewayConfig {
            listen: "127.0.0.1:0".into(),
            auth_enabled: true,
            api_keys: vec!["sk_ok@acme:reader".into(), "sk_typo@acme:servce".into()],
            ..Default::default()
        };
        let err = GatewayServer::start(
            engine,
            config,
            None,
            None::<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
        )
        .await
        .err()
        .expect("must refuse to start")
        .to_string();
        assert!(
            err.contains("api_keys[1]") && err.contains("servce"),
            "{err}"
        );
        assert!(!err.contains("sk_typo"), "the secret must not leak: {err}");
    }

    #[tokio::test]
    async fn weak_jwt_secret_is_rejected() {
        let engine = Arc::new(
            EcphoriaEngine::new(ecphoria_core::CoreConfig::in_memory())
                .await
                .unwrap(),
        );
        let config = GatewayConfig {
            listen: "127.0.0.1:0".into(),
            auth_enabled: true,
            jwt_secret: Some("short".into()), // < 32 bytes
            ..Default::default()
        };
        let result = GatewayServer::start(
            engine,
            config,
            None,
            None::<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
        )
        .await;
        assert!(result.is_err(), "weak jwt_secret must be rejected");
    }

    #[test]
    fn default_gateway_config() {
        let config = GatewayConfig::default();
        assert_eq!(config.listen, "0.0.0.0:8432");
        assert_eq!(config.pg_listen, "0.0.0.0:5432");
        assert!(config.mcp_enabled);
        assert!(!config.llm_proxy_enabled);
        assert!(!config.auth_enabled);
    }

    #[test]
    fn gateway_config_deserialize_from_toml() {
        let toml_str = r#"
            listen = "127.0.0.1:9000"
            pg_listen = "127.0.0.1:5433"
            mcp_enabled = false
            auth_enabled = true
        "#;
        let config: GatewayConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.listen, "127.0.0.1:9000");
        assert!(!config.mcp_enabled);
        assert!(config.auth_enabled);
    }

    #[test]
    fn gateway_config_partial_deserialize() {
        let config: GatewayConfig = toml::from_str("").unwrap();
        assert_eq!(config.listen, "0.0.0.0:8432");
        assert!(config.mcp_enabled);
    }
}
