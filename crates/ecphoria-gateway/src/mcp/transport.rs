//! MCP transport — Streamable HTTP (JSON-RPC 2.0) at `/mcp`.
//!
//! Implements the Model Context Protocol (MCP) server endpoint:
//! - **POST `/mcp`** — clients send JSON-RPC requests, receive JSON-RPC responses. The
//!   `initialize` response carries an `Mcp-Session-Id` header (Streamable HTTP session).
//! - **GET `/mcp`** — opens a server→client SSE stream. Ecphoria is a stateless tool server
//!   (no server-initiated messages), so this is an idle keep-alive stream; its presence lets
//!   Streamable-HTTP clients (e.g. Claude Desktop) connect natively rather than via `mcp-remote`.
//!
//! See `docs/connect-claude.md`.

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use futures::stream::Stream;

use crate::auth::middleware::AuthContext;
use crate::auth::principals::{
    resolve_view, resolve_view_for_memory, scrub_hits, scrub_memories, sql_view, PrincipalsHeader,
};
use crate::rest::handlers::{echo_added, echo_memory, effective_tenant, TenantHeader};
use ecphoria_cluster::raft::types::{AppRequest, AppResponse};
use ecphoria_cluster::ClusterCoordinator;
use ecphoria_core::memory::acl::{AclView, SearchFilter};
use ecphoria_core::memory::cognition::{MemoryInput, MemoryScope};
use ecphoria_core::EcphoriaEngine;
use tokio::sync::RwLock;

/// MCP JSON-RPC request envelope.
#[derive(Debug, serde::Deserialize)]
pub struct McpRequest {
    pub jsonrpc: String,
    pub id: Option<serde_json::Value>,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Value,
}

/// MCP JSON-RPC response envelope.
#[derive(Debug, serde::Serialize)]
pub struct McpResponse {
    pub jsonrpc: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<McpError>,
}

#[derive(Debug, serde::Serialize)]
pub struct McpError {
    pub code: i32,
    pub message: String,
}

impl McpResponse {
    fn success(id: Option<serde_json::Value>, result: serde_json::Value) -> Self {
        Self {
            jsonrpc: "2.0".into(),
            id,
            result: Some(result),
            error: None,
        }
    }

    fn error(id: Option<serde_json::Value>, code: i32, message: String) -> Self {
        Self {
            jsonrpc: "2.0".into(),
            id,
            result: None,
            error: Some(McpError { code, message }),
        }
    }
}

/// Open a server→client SSE stream (Streamable HTTP `GET /mcp`).
///
/// Ecphoria sends no server-initiated messages, so this is an idle keep-alive stream — it exists
/// so Streamable-HTTP clients that probe `GET` get a valid `text/event-stream` instead of 405.
pub async fn handle_mcp_sse() -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let stream = futures::stream::pending::<Result<Event, Infallible>>();
    Sse::new(stream).keep_alive(KeepAlive::default())
}

/// Handle MCP JSON-RPC requests (Streamable HTTP `POST /mcp`).
pub async fn handle_mcp(
    State(engine): State<Arc<EcphoriaEngine>>,
    cluster: Option<Extension<Arc<RwLock<ClusterCoordinator>>>>,
    auth: Option<Extension<AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Json(req): Json<McpRequest>,
) -> Response {
    // A JSON-RPC notification (no `id`, e.g. `notifications/initialized`) gets no JSON-RPC
    // response. Streamable HTTP answers an accepted notification with `202 Accepted` and an empty
    // body; strict clients (rmcp, used by goose) reject a 200 with a body and fall back to an OAuth
    // flow, which stalls their start. Ecphoria has no notification with an effect, so accept them all.
    if req.id.is_none() {
        return StatusCode::ACCEPTED.into_response();
    }
    let id = req.id.clone();
    let is_initialize = req.method == "initialize";

    // Bind every tool call to ONE tenant, fixed by the transport and never by the model-supplied
    // arguments. Precedence, strictest first: the credential's own tenant (a tenant-bound key or
    // token), then the `X-Ecphoria-Tenant` header (lets a caller that holds a single admin key for
    // several projects — an orchestrator — pin the tenant per request), else `None`
    // (unscoped/"default", the legacy behaviour when auth is off or the key carries no tenant).
    // When set, it is a HARD scope for every tool: a `tenant_id` argument cannot override it.
    let tenant: Option<String> = effective_tenant(&auth, &tenant_header);

    let response = match req.method.as_str() {
        "initialize" => McpResponse::success(
            id,
            serde_json::json!({
                "protocolVersion": "2025-03-26",
                "capabilities": {
                    "tools": { "listChanged": false },
                    "resources": { "listChanged": false },
                },
                "serverInfo": {
                    "name": "ecphoria",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            }),
        ),

        "tools/list" => {
            let tools = super::tools::list_tools();
            let tool_defs: Vec<serde_json::Value> = tools
                .iter()
                .map(|t| {
                    serde_json::json!({
                        "name": t.name,
                        "description": t.description,
                        "inputSchema": t.input_schema,
                    })
                })
                .collect();
            McpResponse::success(id, serde_json::json!({ "tools": tool_defs }))
        }

        "tools/call" => {
            let tool_name = req
                .params
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let args = req.params.get("arguments").cloned().unwrap_or_default();
            let coord = cluster.as_ref().map(|Extension(c)| c.clone());
            let caller = Caller {
                auth: auth.as_ref().map(|Extension(c)| c),
                header: principals.as_deref(),
            };
            match call_tool_as(&engine, coord, tenant.as_deref(), &caller, tool_name, &args).await {
                Ok(result) => McpResponse::success(
                    id,
                    serde_json::json!({
                        "content": [{"type": "text", "text": result.to_string()}]
                    }),
                ),
                Err(e) => McpResponse::error(id, -32000, e),
            }
        }

        "resources/list" => {
            let resources = super::resources::list_resources();
            let res_defs: Vec<serde_json::Value> = resources
                .iter()
                .map(|r| {
                    serde_json::json!({
                        "uri": r.uri,
                        "name": r.name,
                        "description": r.description,
                    })
                })
                .collect();
            McpResponse::success(id, serde_json::json!({ "resources": res_defs }))
        }

        "prompts/list" => {
            let prompts = super::prompts::list_prompts();
            let prompt_defs: Vec<serde_json::Value> = prompts
                .iter()
                .map(|p| {
                    serde_json::json!({
                        "name": p.name,
                        "description": p.description,
                    })
                })
                .collect();
            McpResponse::success(id, serde_json::json!({ "prompts": prompt_defs }))
        }

        "ping" => McpResponse::success(id, serde_json::json!({})),

        _ => McpResponse::error(id, -32601, format!("method not found: {}", req.method)),
    };

    if is_initialize {
        // Hand the client a session id to echo on subsequent requests (Streamable HTTP).
        let session_id = uuid::Uuid::new_v4().to_string();
        ([("Mcp-Session-Id", session_id)], Json(response)).into_response()
    } else {
        Json(response).into_response()
    }
}

/// Build a memory scope from MCP tool arguments (tenant/user/agent/session).
fn scope_from_args(args: &serde_json::Value) -> MemoryScope {
    let s = |k: &str| args.get(k).and_then(|v| v.as_str()).map(|x| x.to_string());
    MemoryScope {
        tenant_id: s("tenant_id").unwrap_or_else(|| "default".into()),
        user_id: s("user_id"),
        agent_id: s("agent_id"),
        session_id: s("session_id"),
    }
}

/// Like [`scope_from_args`] but forces the tenant to the authenticated one when present, so a
/// client-supplied `tenant_id` argument can never widen the scope to another tenant's memories.
fn scoped_for(args: &serde_json::Value, tenant: Option<&str>) -> MemoryScope {
    let mut scope = scope_from_args(args);
    if let Some(t) = tenant {
        scope.tenant_id = t.to_string();
    }
    scope
}

/// Tenant a by-id tool (`memory_history`, `update_memory`, `delete_memory`, `memory_provenance`,
/// `memory_feedback`) is confined to: the transport's tenant (credential or `X-Ecphoria-Tenant`),
/// else the call's own `tenant_id` argument. A memory id is a global handle, so without a tenant it
/// would act across tenants; a caller that names its tenant gets "memory not found" for an id that
/// belongs to another one.
fn by_id_tenant<'a>(args: &'a serde_json::Value, tenant: Option<&'a str>) -> Option<&'a str> {
    tenant.or_else(|| {
        args.get("tenant_id")
            .and_then(|v| v.as_str())
            .filter(|t| !t.is_empty())
    })
}

/// Replicate a write through the Raft log via the leader. MCP isn't leader-forwarded, so a write
/// that reaches a follower surfaces a clear "retry on the leader" message.
async fn mcp_cluster_write(
    coord: &Arc<RwLock<ClusterCoordinator>>,
    ar: AppRequest,
) -> Result<AppResponse, String> {
    coord.read().await.client_write(ar).await.map_err(|e| {
        let msg = e.to_string();
        if msg.contains("ForwardToLeader") || msg.to_lowercase().contains("not leader") {
            format!("not the cluster leader — retry on the leader node ({msg})")
        } else {
            msg
        }
    })
}

/// Who is calling a tool: what the gateway knows from the request, handed to every tool so the
/// view of the caller is resolved by the one rule ([`resolve_view`]) and not re-invented per tool.
pub(crate) struct Caller<'a> {
    /// The credential's role and tenant; `None` when auth is disabled (dev mode).
    pub auth: Option<&'a AuthContext>,
    /// The raw `X-Ecphoria-Principals` header, if the request carried one.
    pub header: Option<&'a str>,
}

impl Caller<'_> {
    /// The principals a tool call asserts in its arguments (`principals`: an array of strings).
    fn arg_principals(args: &serde_json::Value) -> Result<Option<Vec<String>>, String> {
        match args.get("principals") {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::Array(items)) => items
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .ok_or_else(|| "'principals' must be an array of strings".to_string())
                })
                .collect::<Result<Vec<_>, _>>()
                .map(Some),
            Some(_) => Err("'principals' must be an array of strings".to_string()),
        }
    }

    /// The view over `tenant`'s memories for a tool call.
    fn view(
        &self,
        engine: &EcphoriaEngine,
        tenant: &str,
        args: &serde_json::Value,
    ) -> Result<AclView, String> {
        let body = Self::arg_principals(args)?;
        resolve_view(engine, self.auth, tenant, self.header, body.as_deref())
            .map_err(|e| e.to_string())
    }

    /// The view for a tool that names one memory by id (the tenant may be unknown).
    async fn view_for_id(
        &self,
        engine: &EcphoriaEngine,
        tenant: Option<&str>,
        id: uuid::Uuid,
        args: &serde_json::Value,
    ) -> Result<AclView, String> {
        let body = Self::arg_principals(args)?;
        resolve_view_for_memory(engine, self.auth, tenant, id, self.header, body.as_deref())
            .await
            .map_err(|e| e.to_string())
    }
}

/// Test entry point: a call with no credential and no principals (dev mode, an unrestricted
/// caller). Production code always goes through [`call_tool_as`] with the request's [`Caller`].
#[cfg(test)]
async fn call_tool(
    engine: &EcphoriaEngine,
    cluster: Option<Arc<RwLock<ClusterCoordinator>>>,
    tenant: Option<&str>,
    name: &str,
    args: &serde_json::Value,
) -> Result<serde_json::Value, String> {
    let caller = Caller {
        auth: None,
        header: None,
    };
    call_tool_as(engine, cluster, tenant, &caller, name, args).await
}

/// The tools a read-only key (`service`, and `reader` should one ever reach `/mcp`) may call: the
/// reads that take the caller's view, so what they return is filtered by the principals the key
/// asserted. Every other tool — SQL, events, state, sessions, every write — is refused.
///
/// Not on the list on purpose: `query` (SQL cannot assert principals, and reads episodic events
/// that carry no ACL), `search` (semantic search over event vectors, no ACL), `get_state`,
/// `embed`, `recall_session`.
pub(crate) const READ_ONLY_TOOLS: &[&str] = &[
    "search_documents",
    "read_document",
    "context_pack",
    "search_memory",
    "get_memories",
    "memory_history",
    "memory_provenance",
    "memory_scopes",
    "list_contradictions",
    "graph_neighbors",
    "graph_centrality",
    "graph_path",
    "graph_communities",
];

/// The `filters` argument of the document tools (same shape as the REST routes).
fn document_filters(
    args: &serde_json::Value,
) -> Result<ecphoria_core::engine::DocumentFilters, String> {
    match args.get("filters") {
        None | Some(serde_json::Value::Null) => Ok(Default::default()),
        Some(v) => serde_json::from_value::<crate::rest::handlers::FiltersIn>(v.clone())
            .map(Into::into)
            .map_err(|e| format!("invalid 'filters': {e}")),
    }
}

async fn call_tool_as(
    engine: &EcphoriaEngine,
    cluster: Option<Arc<RwLock<ClusterCoordinator>>>,
    tenant: Option<&str>,
    caller: &Caller<'_>,
    name: &str,
    args: &serde_json::Value,
) -> Result<serde_json::Value, String> {
    use crate::auth::middleware::Role;
    if matches!(
        caller.auth.map(|c| &c.role),
        Some(Role::Service | Role::Reader)
    ) && !READ_ONLY_TOOLS.contains(&name)
    {
        return Err(format!(
            "tool '{name}' is not available to a read-only key (service or reader keys may call: {})",
            READ_ONLY_TOOLS.join(", ")
        ));
    }
    match name {
        "search_documents" => {
            let query = args
                .get("query")
                .and_then(|v| v.as_str())
                .filter(|q| !q.trim().is_empty())
                .ok_or("missing 'query' parameter")?;
            let project = args
                .get("project")
                .and_then(|v| v.as_str())
                .filter(|p| !p.trim().is_empty())
                .ok_or("missing 'project' parameter")?;
            let k = args.get("k").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
            let filters = document_filters(args)?;
            // Documents live in the tenant-wide scope, whatever user/agent the arguments name.
            let scope = MemoryScope::tenant(scoped_for(args, tenant).tenant_id);
            let view = caller.view(engine, &scope.tenant_id, args)?;
            engine
                .document_search(&scope, project, query, k, &view, &filters)
                .await
                .map(|found| serde_json::to_value(found).unwrap_or_default())
                .map_err(|e| e.to_string())
        }

        "read_document" => {
            let project = args
                .get("project")
                .and_then(|v| v.as_str())
                .filter(|p| !p.trim().is_empty())
                .ok_or("missing 'project' parameter")?;
            let path = args
                .get("path")
                .and_then(|v| v.as_str())
                .filter(|p| !p.trim().is_empty())
                .ok_or("missing 'path' parameter")?;
            let section = args.get("section").and_then(|v| v.as_str());
            let filters = document_filters(args)?;
            let scope = MemoryScope::tenant(scoped_for(args, tenant).tenant_id);
            let view = caller.view(engine, &scope.tenant_id, args)?;
            match engine
                .document_read(&scope, project, path, section, &view, &filters)
                .await
                .map_err(|e| e.to_string())?
            {
                Some(doc) => Ok(serde_json::to_value(doc).unwrap_or_default()),
                // Invisible and absent are one answer.
                None => Err("document not found".into()),
            }
        }

        "context_pack" => {
            let mut req: crate::rest::models::ContextPackRequest =
                serde_json::from_value(args.clone())
                    .map_err(|e| format!("invalid arguments: {e}"))?;
            if req.query.trim().is_empty() {
                return Err("missing 'query' parameter".into());
            }
            req.principals = None; // read through the caller's view below, not a second time
            let scope = scoped_for(args, tenant);
            let view = caller.view(engine, &scope.tenant_id, args)?;
            crate::rest::handlers::build_context_pack(engine, &scope, &view, &req)
                .await
                .map_err(|e| e.to_string())
        }

        "query" => {
            let sql = args
                .get("sql")
                .and_then(|v| v.as_str())
                .ok_or("missing 'sql' parameter")?;
            // SQL cannot assert principals: non-admins read rows without an ACL.
            let view = sql_view(caller.auth);
            let rows = match tenant {
                Some(t) => engine.query_sql_for_tenant_with_view(sql, t, &view).await,
                None => engine.query_sql_with_view(sql, &view).await,
            }
            .map_err(|e| e.to_string())?;
            let count = rows.len();
            Ok(serde_json::json!({"rows": rows, "count": count}))
        }

        "ingest" => {
            let source = args
                .get("source")
                .and_then(|v| v.as_str())
                .ok_or("missing 'source' parameter")?;
            let events_json = args
                .get("events")
                .and_then(|v| v.as_array())
                .ok_or("missing 'events' parameter")?;

            let events: Vec<ecphoria_core::memory::episodic::Event> = events_json
                .iter()
                .map(|payload| ecphoria_core::memory::episodic::Event {
                    id: uuid::Uuid::new_v4(),
                    source: source.to_string(),
                    event_type: payload
                        .get("event_type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown")
                        .to_string(),
                    payload: payload.clone(),
                    timestamp: chrono::Utc::now(),
                    parent_id: None,
                    trace_id: None,
                    tags: vec![],
                    idempotency_key: None,
                })
                .collect();

            if let Some(coord) = &cluster {
                let n = match mcp_cluster_write(
                    coord,
                    AppRequest::Ingest {
                        events,
                        tenant: tenant.map(|t| t.to_string()),
                    },
                )
                .await?
                {
                    AppResponse::Ingested(n) => n,
                    _ => 0,
                };
                return Ok(serde_json::json!({ "ingested": n }));
            }
            match tenant {
                Some(t) => {
                    let tc = ecphoria_core::config::TenantContext::new(t.to_string());
                    engine.ingest_for_tenant(events, &tc).await
                }
                None => engine.ingest(events).await,
            }
            .map(|count| serde_json::json!({ "ingested": count }))
            .map_err(|e| e.to_string())
        }

        "get_state" => {
            let agent_id = args
                .get("agent_id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'agent_id'")?;
            let key = args
                .get("key")
                .and_then(|v| v.as_str())
                .ok_or("missing 'key'")?;
            let entry = match tenant {
                Some(t) => engine.state_get_for_tenant(t, agent_id, key).await,
                None => engine.state_get(agent_id, key).await,
            }
            .map_err(|e| e.to_string())?;
            Ok(match entry {
                Some(e) => serde_json::json!({
                    "agent_id": e.agent_id,
                    "key": e.key,
                    "value": e.value,
                    "version": e.version,
                }),
                None => serde_json::json!({"error": "not found"}),
            })
        }

        "set_state" => {
            let agent_id = args
                .get("agent_id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'agent_id'")?;
            let key = args
                .get("key")
                .and_then(|v| v.as_str())
                .ok_or("missing 'key'")?;
            let value = args.get("value").cloned().ok_or("missing 'value'")?;
            if let Some(coord) = &cluster {
                let v = match mcp_cluster_write(
                    coord,
                    AppRequest::StateSet {
                        agent_id: agent_id.to_string(),
                        key: key.to_string(),
                        value,
                        tenant: tenant.map(|t| t.to_string()),
                    },
                )
                .await?
                {
                    AppResponse::StateVersion(v) => v,
                    _ => 0,
                };
                return Ok(serde_json::json!({ "version": v }));
            }
            match tenant {
                Some(t) => engine.state_set_for_tenant(t, agent_id, key, value).await,
                None => engine.state_set(agent_id, key, value).await,
            }
            .map(|version| serde_json::json!({ "version": version }))
            .map_err(|e| e.to_string())
        }

        "search" => {
            let text = args
                .get("text")
                .and_then(|v| v.as_str())
                .ok_or("missing 'text' parameter")?;
            let k = args.get("k").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
            let results = match tenant {
                Some(t) => {
                    engine
                        .embed_and_search_for_tenant(text, k, t, None, None)
                        .await
                }
                None => engine.embed_and_search(text, k, None, None).await,
            }
            .map_err(|e| e.to_string())?;
            let items: Vec<serde_json::Value> = results
                .iter()
                .map(|r| {
                    serde_json::json!({
                        "id": r.entry.id.to_string(),
                        "content": r.entry.content,
                        "metadata": r.entry.metadata,
                        "score": r.score,
                    })
                })
                .collect();
            Ok(serde_json::json!({"results": items, "count": items.len()}))
        }

        "embed" => {
            let text = args
                .get("text")
                .and_then(|v| v.as_str())
                .ok_or("missing 'text' parameter")?;
            engine
                .embed_text(text)
                .await
                .map(|vector| serde_json::json!({"embedding": vector, "dimension": vector.len()}))
                .map_err(|e| e.to_string())
        }

        "start_session" => {
            let session_id = args
                .get("session_id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'session_id'")?;
            let agent_id = args
                .get("agent_id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'agent_id'")?;
            let parent = args.get("parent_session_id").and_then(|v| v.as_str());
            match tenant {
                Some(t) => {
                    engine
                        .session_start_for_tenant(session_id, agent_id, parent, None, t)
                        .await
                }
                None => {
                    engine
                        .session_start(session_id, agent_id, parent, None)
                        .await
                }
            }
            .map(|()| serde_json::json!({"session_id": session_id, "status": "started"}))
            .map_err(|e| e.to_string())
        }

        "end_session" => {
            let session_id = args
                .get("session_id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'session_id'")?;
            let summary = args.get("summary").and_then(|v| v.as_str());
            match tenant {
                Some(t) => engine
                    .session_end_for_tenant(session_id, summary, t)
                    .await
                    .map(|_| ()),
                None => engine.session_end(session_id, summary).await,
            }
            .map(|()| serde_json::json!({"session_id": session_id, "status": "ended"}))
            .map_err(|e| e.to_string())
        }

        "recall_session" => {
            let session_id = args
                .get("session_id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'session_id'")?;
            let events = match tenant {
                Some(t) => engine.session_recall_for_tenant(session_id, t).await,
                None => engine.session_recall(session_id).await,
            }
            .map_err(|e| e.to_string())?;
            Ok(serde_json::json!({
                "session_id": session_id,
                "events": events,
                "count": events.len(),
            }))
        }

        "add_memory" => {
            let content = args
                .get("content")
                .and_then(|v| v.as_str())
                .ok_or("missing 'content' parameter")?;
            let input = MemoryInput {
                scope: scoped_for(args, tenant),
                subject: args
                    .get("subject")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                content: content.to_string(),
                importance: args
                    .get("importance")
                    .and_then(|v| v.as_f64())
                    .map(|f| f as f32),
                source_event_ids: vec![],
                metadata: serde_json::json!({}),
                mem_type: args
                    .get("mem_type")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                valid_from: None,
                project: args
                    .get("project")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                acl: None,
                facets: Default::default(),
            };
            // A write that merges into a row the caller cannot read must not hand that row back.
            let view = caller.view(engine, &input.scope.tenant_id, args)?;
            if let Some(coord) = &cluster {
                // Run cognition on the leader, replicate the materialized rows through the log.
                let (result, rows) = engine.memory_plan(input).await.map_err(|e| e.to_string())?;
                mcp_cluster_write(coord, AppRequest::MemoryUpsert { rows }).await?;
                return Ok(echo_added(&view, result));
            }
            engine
                .memory_add(input)
                .await
                .map(|added| echo_added(&view, added))
                .map_err(|e| e.to_string())
        }

        "search_memory" => {
            let query = args
                .get("query")
                .and_then(|v| v.as_str())
                .ok_or("missing 'query' parameter")?;
            let k = args.get("k").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
            let project = args.get("project").and_then(|v| v.as_str());
            let min_similarity = args
                .get("min_similarity")
                .and_then(|v| v.as_f64())
                .map(|f| f as f32);
            let scope = scoped_for(args, tenant);
            let view = caller.view(engine, &scope.tenant_id, args)?;
            let filter = SearchFilter {
                project: project.map(str::to_string),
                ..Default::default()
            };
            engine
                .memory_search_with_view(query, &scope, k, &filter, min_similarity, &view)
                .await
                .map(|mut hits| {
                    scrub_hits(&view, &mut hits);
                    serde_json::json!({"results": hits, "count": hits.len()})
                })
                .map_err(|e| e.to_string())
        }

        "get_memories" => {
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(50) as usize;
            let offset = args.get("offset").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
            let ts = |k: &str| {
                args.get(k)
                    .and_then(|v| v.as_str())
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|d| d.with_timezone(&chrono::Utc))
            };
            let filter = ecphoria_core::memory::cognition::MemoryFilter {
                mem_type: args
                    .get("mem_type")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                min_importance: args
                    .get("min_importance")
                    .and_then(|v| v.as_f64())
                    .map(|f| f as f32),
                updated_after: ts("updated_after"),
                updated_before: ts("updated_before"),
                metadata: match (
                    args.get("metadata_key").and_then(|v| v.as_str()),
                    args.get("metadata_value").and_then(|v| v.as_str()),
                ) {
                    (Some(k), Some(v)) => Some((k.to_string(), v.to_string())),
                    _ => None,
                },
            };
            let scope = scoped_for(args, tenant);
            let view = caller.view(engine, &scope.tenant_id, args)?;
            engine
                .memory_list_with_view(&scope, limit, offset, &filter, &view)
                .await
                .map(|mut mems| {
                    scrub_memories(&view, &mut mems);
                    serde_json::json!({"memories": mems, "count": mems.len(), "limit": limit, "offset": offset})
                })
                .map_err(|e| e.to_string())
        }

        "memory_history" => {
            let tenant = by_id_tenant(args, tenant);
            let id = args
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'id' parameter")?;
            let uuid = uuid::Uuid::parse_str(id).map_err(|_| "invalid 'id'".to_string())?;
            // Fetch tenant-scoped so a cross-tenant id — or a row this caller may not read — reads
            // as "not found".
            let view = caller.view_for_id(engine, tenant, uuid, args).await?;
            let mem = engine
                .memory_get_with_view(uuid, tenant, &view)
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "memory not found".to_string())?;
            match mem.subject.clone() {
                Some(subject) => engine
                    .memory_history_with_view(&mem.scope, &subject, &view)
                    .await
                    .map(|mut h| {
                        scrub_memories(&view, &mut h);
                        serde_json::json!({"subject": subject, "history": h, "count": h.len()})
                    })
                    .map_err(|e| e.to_string()),
                None => Ok(serde_json::json!({"history": [echo_memory(&view, mem)], "count": 1})),
            }
        }

        "delete_memory" => {
            let tenant = by_id_tenant(args, tenant);
            let id = args
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'id' parameter")?;
            let uuid = uuid::Uuid::parse_str(id).map_err(|_| "invalid 'id'".to_string())?;
            if let Some(coord) = &cluster {
                // Only replicate a delete for a memory the tenant actually owns.
                if let Some(t) = tenant {
                    // (Bypass: a writer may delete a row it cannot read; the look-up only
                    // answers "is it this tenant's", never returns the row.)
                    if engine
                        .memory_get_with_view(uuid, Some(t), &AclView::Bypass)
                        .await
                        .map_err(|e| e.to_string())?
                        .is_none()
                    {
                        return Err("memory not found".to_string());
                    }
                }
                mcp_cluster_write(coord, AppRequest::MemoryDelete { id: uuid }).await?;
                return Ok(serde_json::json!({ "id": id, "deleted": true }));
            }
            let deleted = match tenant {
                Some(t) => engine.memory_delete_scoped(uuid, t).await,
                None => engine.memory_delete(uuid).await.map(|()| true),
            }
            .map_err(|e| e.to_string())?;
            // Scoped: an id that is not this tenant's reads exactly like one that does not exist
            // (and like the cluster branch above), so a caller cannot probe other tenants' ids.
            if !deleted && tenant.is_some() {
                return Err("memory not found".to_string());
            }
            Ok(serde_json::json!({"id": id, "deleted": deleted}))
        }

        "update_memory" => {
            let tenant = by_id_tenant(args, tenant);
            let id = args
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'id' parameter")?;
            let uuid = uuid::Uuid::parse_str(id).map_err(|_| "invalid 'id'".to_string())?;
            let patch = ecphoria_core::memory::cognition::MemoryPatch {
                content: args
                    .get("content")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                importance: args
                    .get("importance")
                    .and_then(|v| v.as_f64())
                    .map(|f| f as f32),
                mem_type: args
                    .get("mem_type")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string()),
                metadata: args.get("metadata").cloned(),
            };
            if patch.is_empty() {
                return Err(
                    "provide at least one of content/importance/mem_type/metadata".to_string(),
                );
            }
            // A writer may correct a row it cannot read; it just gets no content back.
            let view = caller.view_for_id(engine, tenant, uuid, args).await?;
            if let Some(coord) = &cluster {
                // Materialize on the leader, replicate the row through the log (like add_memory).
                let (updated, rows) = engine
                    .memory_update_plan(uuid, patch, tenant)
                    .await
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| "memory not found".to_string())?;
                mcp_cluster_write(coord, AppRequest::MemoryUpsert { rows }).await?;
                return Ok(echo_memory(&view, updated));
            }
            engine
                .memory_update(uuid, patch, tenant)
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "memory not found".to_string())
                .map(|m| echo_memory(&view, m))
        }

        "memory_scopes" => engine
            .memory_scopes_with_view(
                tenant,
                &caller.view(engine, tenant.unwrap_or("default"), args)?,
            )
            .await
            .map(|scopes| serde_json::json!({"scopes": scopes, "count": scopes.len()}))
            .map_err(|e| e.to_string()),

        "remember" => {
            let text = args
                .get("text")
                .and_then(|v| v.as_str())
                .ok_or("missing 'text' parameter")?;
            let scope = scoped_for(args, tenant);
            let view = caller.view(engine, &scope.tenant_id, args)?;
            // Cluster mode: run extraction+cognition on the leader, replicate each distilled fact's
            // rows through the Raft log so followers converge (was previously a local-only write).
            if let Some(coord) = &cluster {
                let plans = engine
                    .memory_remember_plan(text, &scope)
                    .await
                    .map_err(|e| e.to_string())?;
                let mut added = Vec::with_capacity(plans.len());
                for (result, rows) in plans {
                    mcp_cluster_write(coord, AppRequest::MemoryUpsert { rows }).await?;
                    added.push(echo_added(&view, result));
                }
                return Ok(serde_json::json!({"remembered": added.len(), "memories": added}));
            }
            engine
                .memory_remember(text, &scope)
                .await
                .map(|added| {
                    let added: Vec<_> = added.into_iter().map(|a| echo_added(&view, a)).collect();
                    serde_json::json!({"remembered": added.len(), "memories": added})
                })
                .map_err(|e| e.to_string())
        }

        "link_memory" => {
            let src = args
                .get("src")
                .and_then(|v| v.as_str())
                .ok_or("missing 'src' parameter")?;
            let relation = args
                .get("relation")
                .and_then(|v| v.as_str())
                .ok_or("missing 'relation' parameter")?;
            let dst = args
                .get("dst")
                .and_then(|v| v.as_str())
                .ok_or("missing 'dst' parameter")?;
            let supersede = args
                .get("supersede")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let t = tenant.unwrap_or("default");
            // Cluster mode: mint the edge id on the leader and replicate it (and the functional
            // supersede) through the Raft log, mirroring the REST handler so followers converge.
            if let Some(coord) = &cluster {
                let at = chrono::Utc::now();
                let id = uuid::Uuid::new_v4();
                if supersede {
                    mcp_cluster_write(
                        coord,
                        AppRequest::GraphSupersede {
                            tenant: Some(t.to_string()),
                            src: src.to_string(),
                            relation: relation.to_string(),
                            at,
                            by: Some(id),
                        },
                    )
                    .await?;
                }
                let edge = ecphoria_core::memory::cognition::Edge {
                    id,
                    src: src.to_string(),
                    relation: relation.to_string(),
                    dst: dst.to_string(),
                    weight: 1.0,
                    source_memory_id: None,
                    valid_from: Some(at),
                    ..Default::default()
                };
                mcp_cluster_write(
                    coord,
                    AppRequest::GraphAddEdge {
                        tenant: Some(t.to_string()),
                        edge,
                    },
                )
                .await?;
                return Ok(serde_json::json!({ "status": "ok" }));
            }
            let result = if supersede {
                engine
                    .memory_link_functional(t, src, relation, dst, None)
                    .await
            } else {
                engine.memory_link(t, src, relation, dst, None).await
            };
            result
                .map(|()| serde_json::json!({ "status": "ok" }))
                .map_err(|e| e.to_string())
        }

        "graph_neighbors" => {
            let entity = args
                .get("entity")
                .and_then(|v| v.as_str())
                .ok_or("missing 'entity' parameter")?;
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(50) as usize;
            let depth = args.get("depth").and_then(|v| v.as_u64()).unwrap_or(1);
            let t = tenant.unwrap_or("default");
            let view = caller.view(engine, t, args)?;
            let edges = if depth > 1 {
                engine
                    .memory_subgraph_with_view(t, entity, depth as usize, limit, &view)
                    .await
            } else {
                engine
                    .memory_neighbors_with_view(t, entity, limit, &view)
                    .await
            }
            .map_err(|e| e.to_string())?;
            Ok(serde_json::json!({ "entity": entity, "edges": edges, "count": edges.len() }))
        }

        "memory_provenance" => {
            let tenant = by_id_tenant(args, tenant);
            let id = args
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'id' parameter")?;
            let uuid = uuid::Uuid::parse_str(id).map_err(|_| "invalid 'id'".to_string())?;
            let view = caller.view_for_id(engine, tenant, uuid, args).await?;
            engine
                .memory_provenance_with_view(uuid, tenant, &view)
                .await
                .map_err(|e| e.to_string())?
                .map(|mut p| {
                    crate::auth::principals::scrub_memory(&view, &mut p.memory);
                    scrub_memories(&view, &mut p.history);
                    serde_json::to_value(p).unwrap_or_default()
                })
                .ok_or_else(|| "memory not found".to_string())
        }

        "list_contradictions" => {
            let scope = scoped_for(args, tenant);
            let view = caller.view(engine, &scope.tenant_id, args)?;
            engine
                .memory_contradictions_with_view(&scope, &view)
                .await
                .map(|mut g| {
                    for group in &mut g {
                        scrub_memories(&view, &mut group.memories);
                    }
                    serde_json::json!({ "contradictions": g, "count": g.len() })
                })
                .map_err(|e| e.to_string())
        }

        "memory_feedback" => {
            let tenant = by_id_tenant(args, tenant);
            let id = args
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or("missing 'id' parameter")?;
            let uuid = uuid::Uuid::parse_str(id).map_err(|_| "invalid 'id'".to_string())?;
            let verdict = args
                .get("verdict")
                .and_then(|v| v.as_str())
                .and_then(ecphoria_core::MemoryFeedback::from_str_loose)
                .ok_or("verdict must be one of helpful|wrong|obsolete")?;
            let Some((_mem, action)) = engine
                .memory_feedback_plan(uuid, tenant, verdict)
                .await
                .map_err(|e| e.to_string())?
            else {
                return Err("memory not found".to_string());
            };
            if let Some(coord) = &cluster {
                match action {
                    ecphoria_core::FeedbackAction::Reinforce(rows) => {
                        mcp_cluster_write(coord, AppRequest::MemoryUpsert { rows }).await?;
                    }
                    ecphoria_core::FeedbackAction::Retire(ids) => {
                        mcp_cluster_write(coord, AppRequest::MemoryExpire { ids }).await?;
                    }
                }
                return Ok(serde_json::json!({ "id": id, "applied": true }));
            }
            engine
                .memory_feedback_apply(action)
                .await
                .map_err(|e| e.to_string())?;
            Ok(serde_json::json!({ "id": id, "applied": true }))
        }

        "graph_centrality" => {
            let as_of = parse_as_of_arg(args);
            let t = tenant.unwrap_or("default");
            let view = caller.view(engine, t, args)?;
            let mut nodes = engine
                .graph_centrality_with_view(t, as_of, &view)
                .await
                .map_err(|e| e.to_string())?;
            if let Some(l) = args.get("limit").and_then(|v| v.as_u64()) {
                nodes.truncate(l as usize);
            }
            Ok(serde_json::json!({ "nodes": nodes, "count": nodes.len() }))
        }

        "graph_path" => {
            let src = args
                .get("src")
                .and_then(|v| v.as_str())
                .ok_or("missing 'src' parameter")?;
            let dst = args
                .get("dst")
                .and_then(|v| v.as_str())
                .ok_or("missing 'dst' parameter")?;
            let t = tenant.unwrap_or("default");
            let view = caller.view(engine, t, args)?;
            let path = engine
                .graph_path_with_view(t, src, dst, parse_as_of_arg(args), &view)
                .await
                .map_err(|e| e.to_string())?;
            Ok(
                serde_json::json!({ "src": src, "dst": dst, "path": path, "reachable": path.is_some() }),
            )
        }

        "graph_communities" => {
            let t = tenant.unwrap_or("default");
            let view = caller.view(engine, t, args)?;
            let comms = engine
                .graph_communities_with_view(t, parse_as_of_arg(args), &view)
                .await
                .map_err(|e| e.to_string())?;
            Ok(serde_json::json!({ "communities": comms, "count": comms.len() }))
        }

        _ => Err(format!("unknown tool: {name}")),
    }
}

/// Parse the optional `as_of` (RFC3339) argument for the graph-analytics tools.
fn parse_as_of_arg(args: &serde_json::Value) -> Option<chrono::DateTime<chrono::Utc>> {
    args.get("as_of")
        .and_then(|v| v.as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&chrono::Utc))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn engine() -> Arc<EcphoriaEngine> {
        let mut c = ecphoria_core::CoreConfig::in_memory();
        c.memory.episodic.db_path = ":memory:".into();
        c.memory.state.db_path = ":memory:".into();
        c.memory.cognition.db_path = ":memory:".into();
        Arc::new(EcphoriaEngine::new(c).await.unwrap())
    }

    #[tokio::test]
    async fn initialize_issues_session_id() {
        let req = McpRequest {
            jsonrpc: "2.0".into(),
            id: Some(serde_json::json!(1)),
            method: "initialize".into(),
            params: serde_json::json!({}),
        };
        let resp = handle_mcp(
            State(engine().await),
            None,
            None,
            None,
            PrincipalsHeader::default(),
            Json(req),
        )
        .await;
        assert!(resp.headers().get("Mcp-Session-Id").is_some());
    }

    #[tokio::test]
    async fn non_initialize_has_no_session_id() {
        let req = McpRequest {
            jsonrpc: "2.0".into(),
            id: Some(serde_json::json!(2)),
            method: "ping".into(),
            params: serde_json::json!({}),
        };
        let resp = handle_mcp(
            State(engine().await),
            None,
            None,
            None,
            PrincipalsHeader::default(),
            Json(req),
        )
        .await;
        assert!(resp.headers().get("Mcp-Session-Id").is_none());
    }

    #[tokio::test]
    async fn mcp_graph_analytics_and_feedback_tools() {
        let e = engine().await;
        let add = call_tool(
            &e,
            None,
            Some("t"),
            "add_memory",
            &serde_json::json!({"content":"Alice works at Acme","subject":"alice.job"}),
        )
        .await
        .unwrap();
        let id = add["memory"]["id"].as_str().unwrap().to_string();

        for (s, d) in [("Alice", "Acme"), ("Bob", "Acme")] {
            call_tool(
                &e,
                None,
                Some("t"),
                "link_memory",
                &serde_json::json!({"src": s, "relation":"works_at", "dst": d}),
            )
            .await
            .unwrap();
        }

        // graph_centrality ranks the entities.
        let cent = call_tool(
            &e,
            None,
            Some("t"),
            "graph_centrality",
            &serde_json::json!({}),
        )
        .await
        .unwrap();
        assert!(cent["count"].as_u64().unwrap() >= 3);
        // graph_path finds Alice → Acme.
        let path = call_tool(
            &e,
            None,
            Some("t"),
            "graph_path",
            &serde_json::json!({"src":"Alice","dst":"Acme"}),
        )
        .await
        .unwrap();
        assert_eq!(path["reachable"], true);
        // graph_communities returns clusters.
        assert!(
            call_tool(
                &e,
                None,
                Some("t"),
                "graph_communities",
                &serde_json::json!({})
            )
            .await
            .unwrap()["count"]
                .as_u64()
                .unwrap()
                >= 1
        );

        // provenance + feedback on the memory.
        assert!(call_tool(
            &e,
            None,
            Some("t"),
            "memory_provenance",
            &serde_json::json!({"id": id}),
        )
        .await
        .is_ok());
        let fb = call_tool(
            &e,
            None,
            Some("t"),
            "memory_feedback",
            &serde_json::json!({"id": id, "verdict":"helpful"}),
        )
        .await
        .unwrap();
        assert_eq!(fb["applied"], true);
    }

    #[tokio::test]
    async fn mcp_tool_calls_are_tenant_scoped() {
        // Regression test: MCP tool calls must be bound to the authenticated tenant, so one tenant
        // cannot read another's data via the `query` tool (or by naming a `tenant_id` in args).
        let e = engine().await;
        let ingest_args = serde_json::json!({
            "source": "test",
            "events": [{"event_type": "note", "msg": "secret-of-a"}],
        });
        // Tenant A ingests one event.
        call_tool(&e, None, Some("tenant-a"), "ingest", &ingest_args)
            .await
            .unwrap();

        let query = serde_json::json!({"sql": "SELECT * FROM episodic"});
        // Tenant B must see zero rows (isolation) …
        let res_b = call_tool(&e, None, Some("tenant-b"), "query", &query)
            .await
            .unwrap();
        assert_eq!(res_b["count"], 0, "tenant B must not see tenant A's events");
        // … while tenant A sees its own event.
        let res_a = call_tool(&e, None, Some("tenant-a"), "query", &query)
            .await
            .unwrap();
        assert_eq!(res_a["count"], 1, "tenant A must see its own event");

        // A client-supplied tenant_id argument on a memory write cannot widen scope: the memory is
        // stored under the authenticated tenant, so the other tenant's search can't find it.
        let add = serde_json::json!({"content": "b likes green", "tenant_id": "tenant-a"});
        call_tool(&e, None, Some("tenant-b"), "add_memory", &add)
            .await
            .unwrap();
        let search = serde_json::json!({"query": "green"});
        let seen_by_a = call_tool(&e, None, Some("tenant-a"), "search_memory", &search)
            .await
            .unwrap();
        assert_eq!(
            seen_by_a["count"], 0,
            "tenant A must not see tenant B's memory even though the arg named tenant-a"
        );
    }

    #[tokio::test]
    async fn sse_stream_is_event_stream() {
        let resp = handle_mcp_sse().await.into_response();
        let ct = resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(ct.starts_with("text/event-stream"));
    }
}
