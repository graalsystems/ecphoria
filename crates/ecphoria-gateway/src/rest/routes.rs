//! REST API route definitions.

use std::sync::Arc;
use std::time::Duration;

use super::handlers;
use axum::extract::{DefaultBodyLimit, Request};
use axum::http::header::HeaderName;
use axum::middleware::Next;
use axum::response::Response;
use axum::Router;
use ecphoria_cluster::ClusterCoordinator;
use ecphoria_core::EcphoriaEngine;
use tokio::sync::RwLock;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

/// Maximum request body size (16 MB).
const MAX_BODY_SIZE: usize = 16 * 1024 * 1024;

static X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

/// Shared handle for cluster coordinator access from health/ready endpoints.
#[derive(Clone)]
pub struct ClusterHandle(pub Arc<RwLock<ClusterCoordinator>>);

/// Build a minimal REST API router (no engine state — for basic testing).
pub fn router() -> Router {
    // Minimal router needs a default engine for health checks
    Router::new()
        .route(
            "/api/v1/query",
            axum::routing::post(handlers::query_no_engine),
        )
        .route(
            "/api/v1/ingest",
            axum::routing::post(handlers::ingest_no_engine),
        )
        .route(
            "/api/v1/search",
            axum::routing::post(handlers::search_no_engine),
        )
}

/// Build the full REST API router with engine state and production middleware.
///
/// If `auth_state` is provided, all `/api/v1/*` routes require authentication.
pub fn router_with_engine(engine: Arc<EcphoriaEngine>) -> Router {
    router_with_engine_and_auth(
        engine,
        None,
        None,
        None,
        &crate::server::GatewayConfig::default(),
    )
}

/// The modules mounted on this router, for `GET /health`.
#[derive(Clone)]
pub struct ModuleList(pub Arc<Vec<super::models::ModuleInfo>>);

/// Build the full REST API router with optional auth, cluster, and shard-routing middleware.
pub fn router_with_engine_and_auth(
    engine: Arc<EcphoriaEngine>,
    auth_state: Option<crate::auth::middleware::AuthState>,
    cluster_state: Option<crate::cluster::leader_forward::ClusterState>,
    shard_state: Option<crate::cluster::shard_route::ShardRoutingState>,
    config: &crate::server::GatewayConfig,
) -> Router {
    router_with_engine_auth_and_modules(
        engine,
        auth_state,
        cluster_state,
        shard_state,
        config,
        Vec::new(),
    )
    .expect("mounting no module cannot fail")
}

/// [`router_with_engine_and_auth`] with add-on module routers mounted at
/// `/api/v1/modules/<name>`, inside the layered `/api/v1` router (see [`super::modules`]).
pub fn router_with_engine_auth_and_modules(
    engine: Arc<EcphoriaEngine>,
    auth_state: Option<crate::auth::middleware::AuthState>,
    cluster_state: Option<crate::cluster::leader_forward::ClusterState>,
    shard_state: Option<crate::cluster::shard_route::ShardRoutingState>,
    config: &crate::server::GatewayConfig,
    modules: Vec<super::modules::ModuleRoutes>,
) -> Result<Router, super::modules::ModuleMountError> {
    let module_list: Vec<super::models::ModuleInfo> = modules
        .iter()
        .map(|m| super::models::ModuleInfo {
            name: m.name.clone(),
            version: m.version.clone(),
        })
        .collect();
    // Public routes (no auth required) — health/ready need engine state
    let cluster_handle = cluster_state
        .as_ref()
        .map(|cs| ClusterHandle(cs.coordinator.clone()));

    let mut health_routes = Router::new()
        .route("/health", axum::routing::get(handlers::health))
        .route("/ready", axum::routing::get(handlers::ready))
        // Self-contained admin console (public; authenticates to the API with an operator-supplied key).
        .route("/ui", axum::routing::get(super::ui::admin_ui))
        // The deployment theme (`[ui] theme_css`): public like the page itself, 404 when unset.
        .route("/ui/theme.css", axum::routing::get(super::ui::theme_css))
        .route(
            "/",
            axum::routing::get(|| async { axum::response::Redirect::permanent("/ui") }),
        )
        .layer(axum::Extension(Arc::new(
            super::ui::UiAssets::from_config_lenient(&config.ui),
        )))
        .with_state(engine.clone());

    // Opt-in public read-only publish (unauthenticated). Only mounted when explicitly enabled; the
    // handlers serve ONLY memories marked `metadata.published = true` for the configured tenant.
    if config.publish_enabled {
        let tenant = config
            .publish_tenant
            .clone()
            .unwrap_or_else(|| "default".to_string());
        tracing::warn!(
            %tenant,
            "PUBLIC PUBLISH ENABLED: /public and /public/memories serve published memories WITHOUT auth"
        );
        let public = Router::new()
            .route("/public", axum::routing::get(handlers::public_index))
            .route(
                "/public/memories",
                axum::routing::get(handlers::public_memories),
            )
            .layer(axum::Extension(handlers::PublishState::new(tenant)))
            .with_state(engine.clone());
        health_routes = health_routes.merge(public);
    }

    // If cluster mode, provide the coordinator as an optional extension
    if let Some(handle) = cluster_handle {
        health_routes = health_routes.layer(axum::Extension(handle));
    }

    if !module_list.is_empty() {
        health_routes = health_routes.layer(axum::Extension(ModuleList(Arc::new(module_list))));
    }

    let mut app = health_routes;

    // Protected API routes
    let api_routes = Router::new()
        .route("/query", axum::routing::post(handlers::query))
        .route("/ingest", axum::routing::post(handlers::ingest))
        .route("/webhook/{source}", axum::routing::post(handlers::webhook))
        .route("/search", axum::routing::post(handlers::search))
        .route(
            "/state/{agent_id}/{key}",
            axum::routing::get(handlers::state_get).put(handlers::state_set),
        )
        .route(
            "/embed-and-search",
            axum::routing::post(handlers::embed_and_search),
        )
        .route(
            "/schema/sources",
            axum::routing::get(handlers::schema_sources),
        )
        .route(
            "/schema/agents",
            axum::routing::get(handlers::schema_agents),
        )
        .route(
            "/schema/memory-scopes",
            axum::routing::get(handlers::schema_memory_scopes),
        )
        .route(
            "/admin/retention",
            axum::routing::post(handlers::enforce_retention),
        )
        .route(
            "/admin/retention/policies",
            axum::routing::get(handlers::retention_policies).put(handlers::retention_policies),
        )
        .route(
            "/admin/tenants",
            axum::routing::post(handlers::create_tenant),
        )
        .route("/admin/backup", axum::routing::post(handlers::backup))
        .route("/admin/restore", axum::routing::post(handlers::restore))
        .route("/admin/reindex", axum::routing::post(handlers::reindex))
        .route(
            "/admin/tenants/{tenant}/export",
            axum::routing::get(handlers::export_tenant),
        )
        .route(
            "/admin/tenants/{tenant}/import",
            axum::routing::post(handlers::import_tenant),
        )
        .route("/admin/rebalance", axum::routing::post(handlers::rebalance))
        .route(
            "/admin/tenants/{tenant_id}",
            axum::routing::delete(handlers::delete_tenant),
        )
        .route(
            "/admin/users/{user_id}",
            axum::routing::delete(handlers::delete_user),
        )
        .route("/admin/audit", axum::routing::get(handlers::audit_query))
        .route(
            "/state/{agent_id}/watch",
            axum::routing::get(handlers::state_watch),
        )
        .route(
            "/memories",
            // `?status=pending` proposes instead of writing — same body, different authority.
            axum::routing::post(handlers::memory_add_or_propose).get(handlers::memory_list),
        )
        .route(
            "/memories/by-external-id",
            axum::routing::put(handlers::memory_upsert_by_external_id),
        )
        .route("/context-pack", axum::routing::post(handlers::context_pack))
        .route("/pending", axum::routing::get(handlers::pending_list))
        .route(
            "/pending/{id}/accept",
            axum::routing::post(handlers::pending_accept),
        )
        .route(
            "/pending/{id}/reject",
            axum::routing::post(handlers::pending_reject),
        )
        .route(
            "/memories/batch",
            axum::routing::post(handlers::memory_add_batch),
        )
        .route("/documents", axum::routing::post(handlers::document_ingest))
        .route(
            "/documents/prune",
            axum::routing::post(handlers::document_prune),
        )
        .route(
            "/documents/batch",
            axum::routing::post(handlers::documents_batch),
        )
        .route(
            "/documents/acl",
            axum::routing::post(handlers::documents_acl),
        )
        .route(
            "/documents/expire",
            axum::routing::post(handlers::documents_expire),
        )
        .route(
            "/documents/search",
            axum::routing::post(handlers::documents_search),
        )
        .route(
            "/documents/read",
            axum::routing::post(handlers::documents_read),
        )
        .route(
            "/documents/stats",
            axum::routing::get(handlers::documents_stats),
        )
        // Static segment must be registered alongside `/memories/{id}` — axum prefers the literal.
        .route(
            "/memories/history",
            axum::routing::get(handlers::memory_history_by_subject),
        )
        .route(
            "/memories/search",
            axum::routing::post(handlers::memory_search),
        )
        .route(
            "/memories/{id}",
            axum::routing::get(handlers::memory_get)
                .patch(handlers::memory_update)
                .delete(handlers::memory_delete),
        )
        .route(
            "/memories/{id}/history",
            axum::routing::get(handlers::memory_history),
        )
        .route(
            "/memories/{id}/provenance",
            axum::routing::get(handlers::memory_provenance),
        )
        .route(
            "/memories/{id}/feedback",
            axum::routing::post(handlers::memory_feedback),
        )
        .route(
            "/memories/watch",
            axum::routing::get(handlers::memory_watch),
        )
        .route(
            "/memories/contradictions",
            axum::routing::get(handlers::memory_contradictions),
        )
        .route(
            "/memories/contradictions/resolve",
            axum::routing::post(handlers::memory_resolve_contradiction),
        )
        .route(
            "/admin/memory/decay",
            axum::routing::post(handlers::memory_decay),
        )
        .route(
            "/admin/memory/reembed",
            axum::routing::post(handlers::memory_reembed),
        )
        .route(
            "/admin/memory/consolidate",
            axum::routing::post(handlers::memory_consolidate),
        )
        .route(
            "/admin/memory/consolidate-similar",
            axum::routing::post(handlers::memory_consolidate_similar),
        )
        .route(
            "/semantic/upsert",
            axum::routing::post(handlers::semantic_upsert),
        )
        .route(
            "/semantic/search",
            axum::routing::post(handlers::semantic_modal_search),
        )
        .route(
            "/memories/grants",
            axum::routing::post(handlers::grant_create).get(handlers::grant_list),
        )
        .route(
            "/memories/grants/{id}",
            axum::routing::delete(handlers::grant_revoke),
        )
        .route("/memories/link", axum::routing::post(handlers::memory_link))
        .route(
            "/memories/graph",
            axum::routing::get(handlers::memory_graph),
        )
        .route(
            "/memories/edges",
            axum::routing::get(handlers::memory_edges),
        )
        .route(
            "/memories/graph/centrality",
            axum::routing::get(handlers::graph_centrality),
        )
        .route(
            "/memories/graph/path",
            axum::routing::get(handlers::graph_path),
        )
        .route(
            "/memories/graph/communities",
            axum::routing::get(handlers::graph_communities),
        )
        .route(
            "/memory-templates",
            axum::routing::get(handlers::memory_templates),
        )
        .route(
            "/memories/from-template",
            axum::routing::post(handlers::memory_from_template),
        )
        .route(
            "/attachments",
            axum::routing::post(handlers::attachment_upload).get(handlers::attachment_list),
        )
        .route(
            "/attachments/search-image",
            axum::routing::post(handlers::attachment_search_image),
        )
        .route(
            "/attachments/{id}",
            axum::routing::get(handlers::attachment_download).delete(handlers::attachment_delete),
        )
        .route("/sessions", axum::routing::post(handlers::session_start))
        .route(
            "/sessions/{session_id}/end",
            axum::routing::post(handlers::session_end),
        )
        .route(
            "/sessions/{session_id}/recall",
            axum::routing::get(handlers::session_recall),
        )
        .route(
            "/sessions/{session_id}/distill",
            axum::routing::post(handlers::session_distill),
        );

    // Agent routes join the chain before the state is attached — see `agent_routes`.
    let mut api_routes = agent_routes(api_routes).with_state(engine.clone());

    // Add-on modules join before any layer below, so the tenant, leader-forward, shard-route and
    // auth layers wrap every path under their prefix.
    api_routes = super::modules::mount_modules(api_routes, modules)?;

    // Keep a handle so MCP + LLM-proxy routes can be authenticated too.
    let protocol_auth = auth_state.clone();

    // `X-Ecphoria-Tenant` → request extension, for clients that serve several tenants with one key.
    api_routes = api_routes.layer(axum::middleware::from_fn(handlers::tenant_header_layer));

    // Expose the webhook signature verifier (per-source secrets + vendor schemes) to the handler.
    api_routes = api_routes.layer(axum::Extension(handlers::WebhookVerifier::from_config(
        config.webhook_secret.clone(),
        &config.webhook_secrets,
        config.webhook_require_signature,
    )));

    // The downstream tool catalog exists so an agent can call out; without the agent
    // runtime there is nothing to call out *from*, and one fewer outbound HTTP client.
    #[cfg(feature = "agentic")]
    {
        // MCP tool-gateway: a governed registry of downstream MCP servers agents can call. Also injected
        // into the engine so the agent loop can invoke registered tools via `TOOL call`.
        let tool_gateway = std::sync::Arc::new(crate::rest::tool_gateway::ToolGateway::new(
            config.tool_gateway_allow_private_networks,
        ));
        // Repopulate the in-memory catalog from the durable copy, so a restart (or a follower that
        // never served the original `POST /tools`) has the same tool surface as the node that
        // registered them.
        {
            let gw = tool_gateway.clone();
            let eng = engine.clone();
            tokio::spawn(async move {
                match eng.tool_server_list().await {
                    Ok(servers) if !servers.is_empty() => {
                        let n = servers.len();
                        for (name, url) in servers {
                            if let Err(e) = gw.register(name.clone(), url) {
                                tracing::warn!(error = %e, %name, "persisted tool server is invalid");
                            }
                        }
                        tracing::info!(servers = n, "restored downstream MCP tool catalog");
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "failed to restore tool catalog"),
                }
            });
        }
        engine.set_tool_executor(tool_gateway.clone());
        api_routes = api_routes.layer(axum::Extension(tool_gateway));
    }

    // Coordinator handle for write replication (also handed to the MCP protocol routes below).
    let coordinator = cluster_state.as_ref().map(|cs| cs.coordinator.clone());

    // Keep a copy of the shard-routing state for the MCP/LLM protocol routes (below).
    let shard_state_protocol = shard_state.clone();

    // Middleware execution order (request flows outer→inner): auth → shard-route → leader-forward →
    // handler. In axum the LAST-applied route_layer is the OUTERMOST (runs first), so apply them in
    // reverse: leader-forward first (innermost), then shard-route, then auth last (outermost).
    // Auth must run before shard-route because shard-route reads the tenant from `AuthContext`.

    // 1. Leader-forwarding (innermost) — applied first.
    if let Some(cluster_state) = cluster_state {
        api_routes = api_routes.layer(axum::Extension(cluster_state.coordinator.clone()));
        api_routes = api_routes.route_layer(axum::middleware::from_fn_with_state(
            cluster_state,
            crate::cluster::leader_forward::require_leader_for_writes,
        ));
    }

    // 2. Shard routing (middle) — only when actually sharded; routes each request to its tenant's shard.
    if let Some(shard_state) = shard_state {
        if shard_state.router.shards() > 1 {
            // Also expose the state to handlers that scatter-gather across shards (e.g. admin audit).
            api_routes = api_routes.layer(axum::Extension(shard_state.clone()));
            api_routes = api_routes.route_layer(axum::middleware::from_fn_with_state(
                shard_state,
                crate::cluster::shard_route::route_to_owning_shard,
            ));
        }
    }

    // 3. Auth (outermost) — applied last, so it runs first and populates AuthContext for shard routing.
    if let Some(state) = auth_state {
        if let Some(audit_log) = state.audit_log() {
            api_routes = api_routes.layer(axum::Extension(audit_log.clone()));
        }
        api_routes = api_routes.route_layer(axum::middleware::from_fn_with_state(
            state,
            crate::auth::middleware::require_auth,
        ));
    }

    app = app.nest("/api/v1", api_routes);

    // MCP & LLM proxy (use engine state, resolved separately).
    //
    // Both are gated on their config flags. They were previously mounted unconditionally, so
    // `mcp_enabled = false` / `llm_proxy_enabled = false` silently did nothing — an operator who
    // turned the LLM proxy off to reduce attack surface still had it listening.
    let mut protocol_routes = Router::new();
    if config.mcp_enabled {
        protocol_routes = protocol_routes.route(
            "/mcp",
            axum::routing::post(crate::mcp::transport::handle_mcp)
                .get(crate::mcp::transport::handle_mcp_sse),
        );
    } else {
        tracing::info!("MCP server disabled (gateway.mcp_enabled = false)");
    }
    #[cfg(feature = "llm-proxy")]
    if config.llm_proxy_enabled {
        protocol_routes = protocol_routes
            .route(
                "/v1/chat/completions",
                axum::routing::post(crate::llm_proxy::router::chat_completions),
            )
            .route(
                "/v1/embeddings",
                axum::routing::post(crate::llm_proxy::router::embeddings),
            )
            .route(
                "/v1/messages",
                axum::routing::post(crate::llm_proxy::router::messages),
            );
    } else {
        tracing::info!("LLM proxy disabled (gateway.llm_proxy_enabled = false)");
    }
    let mut protocol_routes = protocol_routes.with_state(engine);
    // `X-Ecphoria-Tenant` pins the tenant of every MCP tool call (see `handle_mcp`), exactly as it
    // does for REST: the orchestrator holds one key and states the project per request.
    protocol_routes =
        protocol_routes.layer(axum::middleware::from_fn(handlers::tenant_header_layer));
    // Response-cache mode for the proxy (exact-match by default; similarity is opt-in).
    #[cfg(feature = "llm-proxy")]
    {
        protocol_routes = protocol_routes.layer(axum::Extension(
            crate::llm_proxy::router::LlmCacheSimilarity(config.llm_cache_similarity),
        ));
    }

    // MCP write tools replicate through Raft in cluster mode (MCP isn't leader-forwarded, so the
    // handler checks leadership itself).
    if let Some(coord) = coordinator {
        protocol_routes = protocol_routes.layer(axum::Extension(coord));
    }

    // Shard routing for MCP/LLM (inner) — register before auth so execution is auth → shard-route →
    // handler. A tenant's MCP writes route to its shard (same Raft group as its REST writes).
    if let Some(shard_state) = shard_state_protocol {
        if shard_state.router.shards() > 1 {
            protocol_routes = protocol_routes.route_layer(axum::middleware::from_fn_with_state(
                shard_state,
                crate::cluster::shard_route::route_to_owning_shard,
            ));
        }
    }

    // When auth is enabled, MCP and the LLM proxy require a Bearer token too
    // (clients like Claude Code / OpenAI SDKs send `Authorization: Bearer <token>`).
    if let Some(state) = protocol_auth {
        protocol_routes = protocol_routes.route_layer(axum::middleware::from_fn_with_state(
            state,
            crate::auth::middleware::require_auth,
        ));
    }

    app = app.merge(protocol_routes);

    // CORS: explicit origins if configured, restrictive when auth enabled, otherwise permissive (dev only)
    let cors = if !config.cors_origins.is_empty() {
        let origins: Vec<axum::http::HeaderValue> = config
            .cors_origins
            .iter()
            .filter_map(|o| o.parse().ok())
            .collect();
        CorsLayer::new()
            .allow_origin(origins)
            .allow_methods([
                axum::http::Method::GET,
                axum::http::Method::POST,
                axum::http::Method::PUT,
                axum::http::Method::DELETE,
                axum::http::Method::OPTIONS,
            ])
            .allow_headers([
                axum::http::header::AUTHORIZATION,
                axum::http::header::CONTENT_TYPE,
                axum::http::header::ACCEPT,
            ])
            .allow_credentials(true)
    } else if config.auth_enabled {
        // Auth enabled but no explicit origins: restrict to same-origin for safety
        tracing::warn!(
            "auth_enabled=true but no cors_origins configured — CORS restricted to same-origin"
        );
        CorsLayer::new()
            .allow_methods([
                axum::http::Method::GET,
                axum::http::Method::POST,
                axum::http::Method::PUT,
                axum::http::Method::DELETE,
                axum::http::Method::OPTIONS,
            ])
            .allow_headers([
                axum::http::header::AUTHORIZATION,
                axum::http::header::CONTENT_TYPE,
                axum::http::header::ACCEPT,
            ])
    } else {
        CorsLayer::permissive()
    };

    // Global middleware stack (applied bottom-up)
    Ok(with_request_timeouts(
        app.layer(axum::middleware::from_fn(request_id_middleware))
            .layer(DefaultBodyLimit::max(MAX_BODY_SIZE)),
        RequestTimeouts::from_config(config),
    )
    .layer(TraceLayer::new_for_http())
    .layer(cors))
}

/// The two request deadlines (`gateway.request_timeout_secs`, `gateway.documents_timeout_secs`).
#[derive(Clone, Copy, Debug)]
pub struct RequestTimeouts {
    /// Every route except the document writes.
    pub default: Duration,
    /// `POST /documents`, `/documents/batch`, `/documents/acl`, `/documents/expire`,
    /// `/documents/prune`: a loader sends hundreds of documents at a time and the embedding
    /// provider may be remote.
    pub documents: Duration,
}

impl RequestTimeouts {
    pub fn from_config(config: &crate::server::GatewayConfig) -> Self {
        // 0 would answer 504 to everything; treat it as "use the default".
        let secs = |v: u64, d: u64| Duration::from_secs(if v == 0 { d } else { v });
        Self {
            default: secs(config.request_timeout_secs, 30),
            documents: secs(config.documents_timeout_secs, 300),
        }
    }

    /// The longest deadline any route has: what a hop to another node (leader forwarding, shard
    /// routing) must be allowed to wait, or a forwarded document batch would be cut at the short
    /// deadline while the leader is still working on it.
    pub fn longest(&self) -> Duration {
        self.default.max(self.documents)
    }

    fn for_path(&self, method: &axum::http::Method, path: &str) -> Duration {
        let is_document_write = method == axum::http::Method::POST
            && matches!(
                path.trim_end_matches('/'),
                "/api/v1/documents"
                    | "/api/v1/documents/batch"
                    | "/api/v1/documents/acl"
                    | "/api/v1/documents/expire"
                    | "/api/v1/documents/prune"
            );
        if is_document_write {
            self.documents
        } else {
            self.default
        }
    }
}

/// Apply the two request deadlines to `app`.
pub fn with_request_timeouts(app: Router, timeouts: RequestTimeouts) -> Router {
    app.layer(axum::middleware::from_fn_with_state(
        timeouts,
        request_timeout_middleware,
    ))
}

/// Answer **504** with a JSON error (`REQUEST_TIMEOUT`) when a request outlives its deadline.
///
/// Replaces a bare `TimeoutLayer`, which answered 504 with an empty body and one deadline for
/// everything. The body says what a loader needs to know: the request may have been partly
/// applied, and sending it again is safe (an unchanged section writes nothing).
async fn request_timeout_middleware(
    axum::extract::State(timeouts): axum::extract::State<RequestTimeouts>,
    req: Request,
    next: Next,
) -> Response {
    let limit = timeouts.for_path(req.method(), req.uri().path());
    let request_id = req
        .headers()
        .get(&X_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    match tokio::time::timeout(limit, next.run(req)).await {
        Ok(resp) => resp,
        Err(_) => {
            metrics::counter!("ecphoria_http_request_timeouts_total").increment(1);
            let mut resp = handlers::api_error(
                axum::http::StatusCode::GATEWAY_TIMEOUT,
                "REQUEST_TIMEOUT",
                format!(
                    "the request did not finish within {} s and was abandoned; it may have been \
                     partly applied. Retrying is safe: writes are idempotent (an unchanged \
                     document section writes nothing). Send fewer documents per call, or raise \
                     gateway.request_timeout_secs / gateway.documents_timeout_secs",
                    limit.as_secs()
                ),
            );
            if let Some(id) = request_id.and_then(|v| v.parse().ok()) {
                resp.headers_mut().insert(X_REQUEST_ID.clone(), id);
            }
            resp
        }
    }
}

/// Middleware that reads or generates an `X-Request-Id` header and includes it in the response.
///
/// If the client sends an `X-Request-Id`, it is preserved. Otherwise a UUID v4 is generated.
/// The request ID is also injected into the current tracing span for log correlation.
async fn request_id_middleware(req: Request, next: Next) -> Response {
    let request_id = req
        .headers()
        .get(&X_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    tracing::Span::current().record("request_id", &request_id);

    let mut response = next.run(req).await;
    if let Ok(val) = request_id.parse() {
        response.headers_mut().insert(X_REQUEST_ID.clone(), val);
    }
    response
}

/// Runs, agents, tools and triggers — the routes that only mean something when the server can
/// actually run an agent.
///
/// A separate function rather than a `#[cfg]` inside the builder chain: gating one arm of a method
/// chain is not expressible, and a memory-only build should simply not have these paths. They
/// answer 404 there, which is the honest answer — the capability is absent, not broken.
#[cfg(feature = "agentic")]
fn agent_routes(
    router: Router<std::sync::Arc<EcphoriaEngine>>,
) -> Router<std::sync::Arc<EcphoriaEngine>> {
    router
        .route(
            "/runs",
            axum::routing::post(handlers::run_create).get(handlers::run_list),
        )
        .route("/runs/{id}", axum::routing::get(handlers::run_get))
        .route("/runs/{id}/trace", axum::routing::get(handlers::run_trace))
        .route(
            "/runs/{id}/cancel",
            axum::routing::post(handlers::run_cancel),
        )
        .route(
            "/runs/{id}/request-approval",
            axum::routing::post(handlers::run_request_approval),
        )
        .route(
            "/runs/{id}/approve",
            axum::routing::post(handlers::run_approve),
        )
        .route(
            "/runs/{id}/resume",
            axum::routing::post(handlers::run_resume),
        )
        .route(
            "/agents/run",
            axum::routing::post(handlers::run_agent_endpoint),
        )
        .route(
            "/tools",
            axum::routing::post(handlers::register_tool).get(handlers::list_tools),
        )
        .route(
            "/tools/{server}/call",
            axum::routing::post(handlers::call_tool),
        )
        .route(
            "/triggers",
            axum::routing::post(handlers::trigger_register).get(handlers::trigger_list),
        )
}

#[cfg(not(feature = "agentic"))]
fn agent_routes(
    router: Router<std::sync::Arc<EcphoriaEngine>>,
) -> Router<std::sync::Arc<EcphoriaEngine>> {
    router
}

#[cfg(test)]
mod publish_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request as HttpRequest, StatusCode};
    use tower::ServiceExt;

    async fn seed_engine() -> Arc<EcphoriaEngine> {
        let mut c = ecphoria_core::CoreConfig::in_memory();
        c.memory.episodic.db_path = ":memory:".into();
        c.memory.state.db_path = ":memory:".into();
        c.memory.cognition.db_path = ":memory:".into();
        c.runtime.db_path = ":memory:".into();
        let engine = Arc::new(EcphoriaEngine::new(c).await.unwrap());
        use ecphoria_core::memory::cognition::{MemoryInput, MemoryScope};
        let mut published = MemoryInput::new(MemoryScope::tenant("default"), "public fact");
        published.metadata = serde_json::json!({ "published": true });
        engine.memory_add(published).await.unwrap();
        engine
            .memory_add(MemoryInput::new(
                MemoryScope::tenant("default"),
                "private fact",
            ))
            .await
            .unwrap();
        engine
    }

    #[tokio::test]
    async fn public_publish_disabled_by_default_is_404() {
        let app = router_with_engine(seed_engine().await);
        let resp = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/public/memories")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    async fn get(app: &Router, uri: &str) -> (StatusCode, Option<String>, String) {
        let resp = app
            .clone()
            .oneshot(HttpRequest::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let ct = resp
            .headers()
            .get("content-type")
            .map(|v| v.to_str().unwrap().to_string());
        let body = axum::body::to_bytes(resp.into_body(), 4 << 20)
            .await
            .unwrap();
        (status, ct, String::from_utf8_lossy(&body).into_owned())
    }

    #[tokio::test]
    async fn ui_theme_route_is_404_unless_configured() {
        let app = router_with_engine(seed_engine().await);
        let (st, _, _) = get(&app, "/ui/theme.css").await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        let (st, ct, page) = get(&app, "/ui").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ct.as_deref(), Some("text/html; charset=utf-8"));
        assert!(page.contains("--g-background"), "graal css is in the page");
        assert!(
            !page.contains("data-theme="),
            "no data-theme when unconfigured"
        );
        assert!(!page.contains("/ui/theme.css"));
    }

    #[tokio::test]
    async fn ui_theme_route_serves_the_configured_file() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("theme.css");
        let css = "[data-theme=\"acme\"]{--g-primary:oklch(0.6 0.2 30)}\n";
        std::fs::write(&f, css).unwrap();
        let cfg = crate::server::GatewayConfig {
            // Auth on: the page and its theme stay public, like `/ui` itself.
            auth_enabled: true,
            ui: super::super::ui::UiConfig {
                theme_css: Some(f.to_string_lossy().into_owned()),
                theme_id: Some("acme".into()),
            },
            ..Default::default()
        };
        let auth = crate::auth::middleware::AuthState::new(vec!["k".into()], None, 0);
        let app = router_with_engine_and_auth(seed_engine().await, Some(auth), None, None, &cfg);
        let (st, ct, body) = get(&app, "/ui/theme.css").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ct.as_deref(), Some("text/css; charset=utf-8"));
        assert_eq!(body, css);
        let (_, _, page) = get(&app, "/ui").await;
        assert!(page.contains("<html lang=\"en\" data-theme=\"acme\">"));
        assert!(page.contains("href=\"/ui/theme.css\""));
        // Neither route adds a CSP (nor widens one): the page relies on none.
        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/ui/theme.css")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(resp.headers().get("content-security-policy").is_none());
    }

    #[tokio::test]
    async fn public_publish_serves_only_published_subset() {
        let cfg = crate::server::GatewayConfig {
            publish_enabled: true,
            publish_tenant: Some("default".into()),
            ..Default::default()
        };
        let app = router_with_engine_and_auth(seed_engine().await, None, None, None, &cfg);

        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/public/memories")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["count"], 1, "only the published memory is exposed");
        let s = String::from_utf8_lossy(&body);
        assert!(s.contains("public fact"));
        assert!(
            !s.contains("private fact"),
            "private memory must never be public"
        );

        // The HTML view is served too.
        let html = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/public")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(html.status(), StatusCode::OK);
    }
}

#[cfg(test)]
mod reindex_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request as HttpRequest, StatusCode};
    use tower::ServiceExt;

    async fn engine_with_events(n: usize) -> Arc<EcphoriaEngine> {
        let mut c = ecphoria_core::CoreConfig::in_memory();
        c.memory.episodic.db_path = ":memory:".into();
        c.memory.state.db_path = ":memory:".into();
        c.memory.cognition.db_path = ":memory:".into();
        c.runtime.db_path = ":memory:".into();
        let engine = Arc::new(EcphoriaEngine::new(c).await.unwrap());
        let events = (0..n)
            .map(|i| {
                ecphoria_core::memory::episodic::Event::new("s", "e", serde_json::json!({ "i": i }))
            })
            .collect();
        engine.ingest(events).await.unwrap();
        engine
    }

    async fn post(app: &Router, body: Body) -> (StatusCode, serde_json::Value) {
        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .method("POST")
                    .uri("/api/v1/admin/reindex")
                    .header("content-type", "application/json")
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    /// A body-less call (older clients, the cluster scatter) walks the whole backlog and says so.
    #[tokio::test]
    async fn reindex_without_a_body_walks_to_the_end() {
        let app = router_with_engine(engine_with_events(3).await);
        let (status, v) = post(&app, Body::empty()).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v["scanned"], 3);
        assert_eq!(v["complete"], true);
        assert!(v["next_cursor"].is_null());
        assert!(
            v.get("lexical_indexed").is_some(),
            "a walk's first call rebuilds FTS"
        );
    }

    /// The cursor resumes where the previous call stopped, and a resumed call does not rebuild
    /// the lexical index again.
    #[tokio::test]
    async fn reindex_cursor_resumes_a_walk() {
        // Small pages: one call still walks all of them while it is within its time budget.
        let app = router_with_engine(engine_with_events(5).await);
        let (status, first) = post(&app, Body::from(r#"{"page_size": 2}"#)).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(first["scanned"], 5);
        assert_eq!(first["pages"], 3);
        assert_eq!(first["complete"], true);

        // Resume from a cursor taken after the first two events: exactly the last three remain.
        let engine = engine_with_events(5).await;
        let page = engine.reindex_unembedded_page(None, 2).await.unwrap();
        let cursor = page.next.expect("a full page has a successor").to_string();
        let app = router_with_engine(engine);
        let (status, rest) = post(
            &app,
            Body::from(serde_json::json!({ "cursor": cursor, "page_size": 2 }).to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{rest}");
        assert_eq!(rest["scanned"], 3);
        assert_eq!(rest["complete"], true);
        assert!(rest.get("lexical_indexed").is_none());
    }

    #[tokio::test]
    async fn reindex_rejects_a_forged_cursor_and_unknown_fields() {
        let app = router_with_engine(engine_with_events(1).await);
        let (status, v) = post(&app, Body::from(r#"{"cursor": "not-a-cursor"}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{v}");
        assert_eq!(v["error"]["code"], "INVALID_CURSOR");
        let (status, _) = post(&app, Body::from(r#"{"limit": 10}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}
