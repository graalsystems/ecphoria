//! Memory & cognition REST handlers — CRUD, search, grants, contradictions, consolidation,
//! semantic upsert/search, and knowledge-graph edges (split from handlers.rs).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::{Extension, Json};
use ecphoria_core::EcphoriaEngine;

use crate::rest::models::*;

use ecphoria_core::memory::acl::SearchFilter;

use crate::auth::principals::{scrub_hits, scrub_memories, scrub_memory, PrincipalsHeader};

use super::{
    api_error, api_ok, cluster_write_error, echo_memory, effective_tenant, memory_error,
    parse_as_of, scope_with_header, view_for_memory, view_of, TenantHeader,
};

/// `POST /api/v1/memories` — write a memory, or **propose** one with `?status=pending`.
///
/// One route, two authorities: a client that may decide writes; a client that may only suggest
/// adds `?status=pending` and lands in the review queue. Splitting them into two paths would let
/// a caller reach the deciding one by changing a URL; splitting them by *permission* is the
/// deployment's job, and this keeps the request body identical either way.
pub async fn memory_add_or_propose(
    state: State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    axum::extract::Query(params): axum::extract::Query<MemoryAddParams>,
    body: Json<MemoryAddRequest>,
) -> Response {
    if params.status.as_deref() == Some("pending") {
        return memory_propose(state, auth, tenant_header, principals, body).await;
    }
    memory_add(state, auth, tenant_header, principals, cluster, body).await
}

/// Add a memory through the cognition pipeline (dedup / contradiction / importance).
///
/// POST /api/v1/memories { "content": "...", "subject": "...", "user_id": "..." }
pub async fn memory_add(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    Json(req): Json<MemoryAddRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_add").increment(1);

    if req.content.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "content is required".into(),
        );
    }

    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let input = ecphoria_core::memory::cognition::MemoryInput {
        scope,
        subject: req.subject,
        content: req.content,
        importance: req.importance,
        source_event_ids: vec![],
        metadata: req.metadata.unwrap_or_else(|| serde_json::json!({})),
        mem_type: req.mem_type,
        valid_from: req.valid_from,
        project: req.project,
        acl: None,
        facets: Default::default(),
    };

    // What the caller gets back is what it may read: a write that confirms or merges into an
    // existing row it cannot see must not hand that row back.
    let view = match view_of(&engine, &auth, &input.scope.tenant_id, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };

    // Cluster mode: run cognition on the leader to materialize the change-set, then replicate it
    // through the Raft log (never apply directly off-leader). Followers replay identical rows.
    if let Some(Extension(coord)) = cluster {
        let (result, rows) = match engine.memory_plan(input).await {
            Ok(pair) => pair,
            Err(e) => return memory_error(e),
        };
        let coord = coord.read().await;
        let ar = ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows };
        return match coord.client_write(ar).await {
            Ok(_) => api_ok(echo_added(&view, result)),
            Err(e) => cluster_write_error(e),
        };
    }

    match engine.memory_add(input).await {
        Ok(added) => api_ok(echo_added(&view, added)),
        Err(e) => memory_error(e),
    }
}

/// Maximum memories per bulk request — mirrors `MAX_INGEST_EVENTS` on the episodic path.
const MAX_BATCH_MEMORIES: usize = 10_000;

/// Ingest one Markdown document as independently-addressed sections.
///
/// POST /api/v1/documents { "path": "docs/runbook.md", "content": "# ...", "valid_from": "..." }
///
/// Chunking happens server-side deliberately: the removal sweep has to compare against what is
/// already stored, so a client cannot do it correctly on its own. Re-posting the same `path`
/// supersedes the sections whose text changed, confirms the rest, and expires any that vanished —
/// so a `--watch` loop or a CI job can just re-post the file and get a correct timeline.
///
/// `valid_from` should be the commit date that produced this version. Without it the bi-temporal
/// axis records when the importer ran rather than when the documentation changed.
pub async fn document_ingest(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    Json(req): Json<DocumentIngestRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "document_ingest").increment(1);

    if req.path.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "path is required".into(),
        );
    }
    if req.content.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "content is required".into(),
        );
    }

    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let mut opts = ecphoria_core::ingest::chunk::ChunkOptions::default();
    if let Some(n) = req.target_chars.filter(|n| *n > 0) {
        opts.target_chars = n;
        opts.max_chars = opts.max_chars.max(n * 2);
    }

    match engine
        .document_ingest(
            ecphoria_core::engine::DocumentIngest {
                path: &req.path,
                content: &req.content,
                metadata: req
                    .metadata
                    .clone()
                    .unwrap_or_else(|| serde_json::json!({})),
                valid_from: req.valid_from,
                project: req.project.as_deref(),
            },
            &scope,
            &opts,
        )
        .await
    {
        Ok(r) => api_ok(serde_json::to_value(r).unwrap_or_default()),
        Err(e) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "DOCUMENT_ERROR",
            e.to_string(),
        ),
    }
}

/// Expire documents that vanished from a source repository.
///
/// POST /api/v1/documents/prune { "project": "platform", "keep_paths": ["platform/README.md", …] }
///
/// The per-document sweep in `POST /documents` only removes *sections* of a file it was given; a
/// file deleted from the repository is simply never mentioned again, and silence cannot be told
/// from "not imported this run". An importer that knows the full set closes that loop.
pub async fn document_prune(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    Json(req): Json<DocumentPruneRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "document_prune").increment(1);
    if req.project.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "project is required".into(),
        );
    }
    // An empty keep list would expire the project's entire documentation. That is almost certainly
    // a client bug (a failed enumeration), not an intent, so refuse it rather than obey it.
    if req.keep_paths.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "keep_paths must not be empty — refusing to expire an entire project".into(),
        );
    }
    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    match engine
        .document_prune(&scope, &req.project, &req.keep_paths)
        .await
    {
        Ok(expired) => api_ok(serde_json::json!({ "project": req.project, "expired": expired })),
        Err(e) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "DOCUMENT_ERROR",
            e.to_string(),
        ),
    }
}

/// Add many memories in one request — the bulk-import path for a document corpus.
///
/// POST /api/v1/memories/batch { "memories": [ {...}, {...} ] }
///
/// Same cognition as `POST /memories` applied in order, but batched I/O: embeddings are computed
/// in provider-sized chunks and rows are written through the DuckDB Appender rather than one
/// `INSERT` each (~4.8× faster end-to-end, measured in `docs/benchmarks-kb.md`).
///
/// **Cluster mode falls back to per-memory replication.** Each memory is planned and written to
/// the Raft log individually, exactly as the single-memory endpoint does, so followers replay an
/// identical change-set. Correct, but without the batching speedup — bulk corpus imports should
/// target a single-node deployment or accept the slower path.
pub async fn memory_add_batch(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    Json(req): Json<MemoryBatchAddRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_add_batch")
        .increment(1);

    if req.memories.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "memories must not be empty".into(),
        );
    }
    if req.memories.len() > MAX_BATCH_MEMORIES {
        return api_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "BATCH_TOO_LARGE",
            format!(
                "{} memories exceeds the {MAX_BATCH_MEMORIES} limit",
                req.memories.len()
            ),
        );
    }
    if let Some(i) = req
        .memories
        .iter()
        .position(|m| m.content.trim().is_empty())
    {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            format!("memories[{i}].content is required"),
        );
    }

    let inputs: Vec<ecphoria_core::memory::cognition::MemoryInput> = req
        .memories
        .into_iter()
        .map(|m| ecphoria_core::memory::cognition::MemoryInput {
            scope: scope_with_header(
                &auth,
                &tenant_header,
                m.tenant_id.as_deref(),
                m.user_id.as_deref(),
                m.agent_id.as_deref(),
                m.session_id.as_deref(),
            ),
            subject: m.subject,
            content: m.content,
            importance: m.importance,
            source_event_ids: vec![],
            metadata: m.metadata.unwrap_or_else(|| serde_json::json!({})),
            mem_type: m.mem_type,
            valid_from: None,
            project: m.project,
            acl: None,
            facets: Default::default(),
        })
        .collect();

    if let Some(Extension(coord)) = cluster {
        let coord = coord.read().await;
        let mut results = Vec::with_capacity(inputs.len());
        for input in inputs {
            let (result, rows) = match engine.memory_plan(input).await {
                Ok(pair) => pair,
                Err(e) => return memory_error(e),
            };
            let ar = ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows };
            if let Err(e) = coord.client_write(ar).await {
                return cluster_write_error(e);
            }
            results.push(result);
        }
        return api_ok(serde_json::json!({
            "added": results.len(),
            "memories": results,
        }));
    }

    match engine.memory_add_batch(inputs).await {
        Ok(added) => api_ok(serde_json::json!({
            "added": added.len(),
            "memories": added,
        })),
        Err(e) => memory_error(e),
    }
}

/// Search memories within a scope (semantic when embeddings exist, else recency).
///
/// POST /api/v1/memories/search { "query": "...", "user_id": "...", "k": 5 }
pub async fn memory_search(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Json(req): Json<MemorySearchRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_search").increment(1);

    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let view = match view_of(
        &engine,
        &auth,
        &scope.tenant_id,
        &principals,
        req.principals.as_deref(),
    ) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let filter = match search_filter(&req) {
        Ok(f) => f,
        Err(r) => return r,
    };
    let result = if req.shared {
        engine
            .memory_search_shared_with_view(&req.query, &scope, req.k, &filter, &view)
            .await
    } else {
        engine
            .memory_search_with_view(
                &req.query,
                &scope,
                req.k,
                &filter,
                req.min_similarity,
                &view,
            )
            .await
    };
    match result {
        Ok(mut hits) => {
            scrub_hits(&view, &mut hits);
            api_ok(serde_json::json!({ "results": hits, "count": hits.len() }))
        }
        Err(e) => memory_error(e),
    }
}

/// The [`SearchFilter`] a search request asks for (project + document facets).
#[allow(clippy::result_large_err)] // `Response` is what every handler returns on refusal.
fn search_filter(req: &MemorySearchRequest) -> std::result::Result<SearchFilter, Response> {
    fn parse(
        name: &str,
        v: &Option<String>,
    ) -> std::result::Result<Option<chrono::DateTime<chrono::Utc>>, String> {
        match v {
            None => Ok(None),
            Some(s) => chrono::DateTime::parse_from_rfc3339(s)
                .map(|d| Some(d.with_timezone(&chrono::Utc)))
                .map_err(|_| format!("{name} must be an RFC 3339 timestamp")),
        }
    }
    let bad = |msg: String| api_error(StatusCode::BAD_REQUEST, "INVALID_FILTER", msg);
    Ok(SearchFilter {
        project: req.project.clone(),
        sources: req.sources.clone(),
        containers: req.containers.clone(),
        langs: req.langs.clone(),
        modified_after: parse("modified_after", &req.modified_after).map_err(bad)?,
        modified_before: parse("modified_before", &req.modified_before).map_err(bad)?,
        path_prefix: req.path_prefix.clone(),
    })
}

/// A write's result for a caller whose view may not permit the row it landed on.
pub(crate) fn echo_added(
    view: &ecphoria_core::memory::acl::AclView,
    added: impl serde::Serialize,
) -> serde_json::Value {
    let mut value = serde_json::to_value(added).unwrap_or_default();
    if let Some(obj) = value.as_object_mut() {
        if let Some(raw) = obj.remove("memory") {
            let echoed =
                match serde_json::from_value::<ecphoria_core::memory::cognition::Memory>(raw) {
                    Ok(m) => echo_memory(view, m),
                    Err(_) => serde_json::Value::Null,
                };
            obj.insert("memory".into(), echoed);
        }
    }
    value
}

/// POST /api/v1/memories/grants — grant a user read access to another user's memories (tenant from
/// the token). GET (?grantee=U) lists a user's grants; DELETE /grants/{id} revokes one.
pub async fn grant_create(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    Json(req): Json<MemoryGrantRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "grant_create").increment(1);
    // A grant lets one user read another's memories, so it is an administrative act. Without this
    // check any Writer or Agent key could grant itself access to anybody's memories. (Auth
    // disabled = dev mode = trusted, like every other check here.)
    if let Some(Extension(ctx)) = &auth {
        if !ctx.role.allows_admin_path() {
            return api_error(
                StatusCode::FORBIDDEN,
                "ADMIN_REQUIRED",
                "creating a memory grant requires the admin role".into(),
            );
        }
    }
    let tenant = auth
        .as_ref()
        .and_then(|Extension(c)| c.tenant_id.clone())
        .unwrap_or_else(|| "default".into());
    match engine
        .grant_share(&tenant, &req.grantee_user_id, &req.grantor_user_id)
        .await
    {
        Ok(id) => api_ok(serde_json::json!({ "id": id.to_string(), "status": "granted" })),
        Err(e) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "GRANT_ERROR",
            e.to_string(),
        ),
    }
}

pub async fn grant_list(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    axum::extract::Query(params): axum::extract::Query<GrantListParams>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "grant_list").increment(1);
    let tenant = auth
        .as_ref()
        .and_then(|Extension(c)| c.tenant_id.clone())
        .unwrap_or_else(|| "default".into());
    match engine.list_grants(&tenant, &params.grantee).await {
        Ok(grants) => api_ok(serde_json::json!({ "grants": grants, "count": grants.len() })),
        Err(e) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "GRANT_ERROR",
            e.to_string(),
        ),
    }
}

pub async fn grant_revoke(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    Path(id): Path<String>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "grant_revoke").increment(1);
    let tenant = auth
        .as_ref()
        .and_then(|Extension(c)| c.tenant_id.clone())
        .unwrap_or_else(|| "default".into());
    let uuid = match uuid::Uuid::parse_str(&id) {
        Ok(u) => u,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ID",
                "grant id must be a UUID".into(),
            )
        }
    };
    match engine.revoke_grant(&tenant, uuid).await {
        Ok(removed) => api_ok(serde_json::json!({ "id": id, "revoked": removed })),
        Err(e) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "GRANT_ERROR",
            e.to_string(),
        ),
    }
}

/// List active memories in a scope.
///
/// GET /api/v1/memories?user_id=alice&limit=50
pub async fn memory_list(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    axum::extract::Query(params): axum::extract::Query<MemoryListParams>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_list").increment(1);

    let scope = scope_with_header(
        &auth,
        &tenant_header,
        params.tenant_id.as_deref(),
        params.user_id.as_deref(),
        params.agent_id.as_deref(),
        params.session_id.as_deref(),
    );
    let filter = ecphoria_core::memory::cognition::MemoryFilter {
        mem_type: params.mem_type.clone(),
        min_importance: params.min_importance,
        updated_after: parse_as_of(params.updated_after.as_deref()),
        updated_before: parse_as_of(params.updated_before.as_deref()),
        metadata: match (params.metadata_key.clone(), params.metadata_value.clone()) {
            (Some(k), Some(v)) => Some((k, v)),
            _ => None,
        },
    };
    let view = match view_of(&engine, &auth, &scope.tenant_id, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine
        .memory_list_with_view(&scope, params.limit, params.offset, &filter, &view)
        .await
    {
        Ok(mut mems) => {
            scrub_memories(&view, &mut mems);
            api_ok(serde_json::json!({
            "memories": mems,
            "count": mems.len(),
            "limit": params.limit,
            "offset": params.offset,
            }))
        }
        Err(e) => memory_error(e),
    }
}

/// Get a single memory by id (scoped to the caller's tenant).
pub async fn memory_get(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Path(id): Path<String>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_get").increment(1);
    let uuid = match uuid::Uuid::parse_str(&id) {
        Ok(u) => u,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ID",
                format!("'{id}' is not a valid memory id"),
            )
        }
    };
    let tenant = effective_tenant(&auth, &tenant_header);
    let view = match view_for_memory(&engine, &auth, tenant.as_deref(), uuid, &principals).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    // A row the view does not permit is indistinguishable from one that does not exist: 404.
    match engine
        .memory_get_with_view(uuid, tenant.as_deref(), &view)
        .await
    {
        Ok(Some(m)) => api_ok(echo_memory(&view, m)),
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            format!("memory '{id}' not found"),
        ),
        Err(e) => memory_error(e),
    }
}

/// Delete a memory by id (scoped to the caller's tenant).
pub async fn memory_delete(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    Path(id): Path<String>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_delete").increment(1);
    let uuid = match uuid::Uuid::parse_str(&id) {
        Ok(u) => u,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ID",
                format!("'{id}' is not a valid memory id"),
            )
        }
    };
    let tenant = effective_tenant(&auth, &tenant_header);
    let outcome = match tenant {
        Some(t) => engine.memory_delete_scoped(uuid, &t).await,
        None => engine.memory_delete(uuid).await.map(|()| true),
    };
    match outcome {
        Ok(true) => api_ok(serde_json::json!({ "id": id, "deleted": true })),
        Ok(false) => api_error(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            format!("memory '{id}' not found"),
        ),
        Err(e) => memory_error(e),
    }
}

/// Partially correct a memory by id — only the provided fields change (content / importance /
/// mem_type / metadata). Scoped to the caller's tenant. In cluster mode the change-set is
/// materialized on the leader and replicated via the Raft log (`MemoryUpsert`), like memory add.
///
/// PATCH /api/v1/memories/{id}
pub async fn memory_update(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    principals: PrincipalsHeader,
    Path(id): Path<String>,
    Json(req): Json<MemoryPatchRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_update").increment(1);
    let uuid = match uuid::Uuid::parse_str(&id) {
        Ok(u) => u,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ID",
                format!("'{id}' is not a valid memory id"),
            )
        }
    };
    let patch = ecphoria_core::memory::cognition::MemoryPatch {
        content: req.content,
        importance: req.importance,
        mem_type: req.mem_type,
        metadata: req.metadata,
    };
    if patch.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "EMPTY_PATCH",
            "provide at least one of content / importance / mem_type / metadata".into(),
        );
    }
    let tenant = effective_tenant(&auth, &tenant_header);
    // A writer may correct a row it cannot read; it just gets no content back.
    let view = match view_for_memory(&engine, &auth, tenant.as_deref(), uuid, &principals).await {
        Ok(v) => v,
        Err(r) => return r,
    };

    // Cluster mode: materialize the update on the leader, then replicate via the Raft log so every
    // node applies the identical row (never mutate off-leader). Followers replay MemoryUpsert.
    if let Some(Extension(coord)) = cluster {
        let plan = match engine
            .memory_update_plan(uuid, patch, tenant.as_deref())
            .await
        {
            Ok(p) => p,
            Err(e) => return memory_error(e),
        };
        let Some((updated, rows)) = plan else {
            return api_error(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                format!("memory '{id}' not found"),
            );
        };
        let coord = coord.read().await;
        let ar = ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows };
        return match coord.client_write(ar).await {
            Ok(_) => api_ok(echo_memory(&view, updated)),
            Err(e) => cluster_write_error(e),
        };
    }

    match engine.memory_update(uuid, patch, tenant.as_deref()).await {
        Ok(Some(m)) => api_ok(echo_memory(&view, m)),
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            format!("memory '{id}' not found"),
        ),
        Err(e) => memory_error(e),
    }
}

/// Get the full temporal history of a memory (every superseded version).
///
/// GET /api/v1/memories/{id}/history
/// Full version history of a **subject** — every version, oldest first, with the period each was
/// believed.
///
/// GET /api/v1/memories/history?subject=deploy.target[&user_id=…]
///
/// The by-id variant needs a memory id, which a caller only has if it already searched. A subject
/// is the stable key a client actually holds ("what has `deploy.target` been over time"), and it
/// is what makes the bi-temporal layer usable from an agent tool rather than only from SQL.
pub async fn memory_history_by_subject(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    axum::extract::Query(q): axum::extract::Query<MemoryHistoryQuery>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_history_by_subject")
        .increment(1);
    if q.subject.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "subject is required".into(),
        );
    }
    let scope = scope_with_header(
        &auth,
        &tenant_header,
        q.tenant_id.as_deref(),
        q.user_id.as_deref(),
        q.agent_id.as_deref(),
        q.session_id.as_deref(),
    );
    let view = match view_of(&engine, &auth, &scope.tenant_id, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine
        .memory_history_with_view(&scope, &q.subject, &view)
        .await
    {
        Ok(mut memories) => {
            scrub_memories(&view, &mut memories);
            api_ok(serde_json::json!({
                "subject": q.subject,
                "count": memories.len(),
                "memories": memories,
            }))
        }
        Err(e) => memory_error(e),
    }
}

pub async fn memory_history(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Path(id): Path<String>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_history").increment(1);
    let uuid = match uuid::Uuid::parse_str(&id) {
        Ok(u) => u,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ID",
                format!("'{id}' is not a valid memory id"),
            )
        }
    };
    let tenant = effective_tenant(&auth, &tenant_header);
    let view = match view_for_memory(&engine, &auth, tenant.as_deref(), uuid, &principals).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let fetched = engine
        .memory_get_with_view(uuid, tenant.as_deref(), &view)
        .await;
    let mem = match fetched {
        Ok(Some(m)) => m,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                format!("memory '{id}' not found"),
            )
        }
        Err(e) => return memory_error(e),
    };

    match mem.subject.clone() {
        Some(subject) => match engine
            .memory_history_with_view(&mem.scope, &subject, &view)
            .await
        {
            Ok(mut history) => {
                scrub_memories(&view, &mut history);
                api_ok(serde_json::json!({
                    "subject": subject,
                    "history": history,
                    "count": history.len(),
                }))
            }
            Err(e) => memory_error(e),
        },
        // No subject → no supersession chain; the memory is its own history.
        None => api_ok(serde_json::json!({ "history": [echo_memory(&view, mem)], "count": 1 })),
    }
}

/// GET /api/v1/memories/{id}/provenance — "why do you believe this?".
///
/// Returns the memory, the episodic events it was distilled from, and its bi-temporal
/// supersession chain — the audit trail behind a distilled fact. Tenant-scoped (404 on mismatch).
pub async fn memory_provenance(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Path(id): Path<String>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_provenance")
        .increment(1);
    let uuid = match uuid::Uuid::parse_str(&id) {
        Ok(u) => u,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ID",
                format!("'{id}' is not a valid memory id"),
            )
        }
    };
    let tenant = effective_tenant(&auth, &tenant_header);
    let view = match view_for_memory(&engine, &auth, tenant.as_deref(), uuid, &principals).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine
        .memory_provenance_with_view(uuid, tenant.as_deref(), &view)
        .await
    {
        Ok(Some(mut prov)) => {
            scrub_memory(&view, &mut prov.memory);
            scrub_memories(&view, &mut prov.history);
            api_ok(serde_json::json!({
                "memory": prov.memory,
                "source_events": prov.source_events,
                "source_event_count": prov.source_events.len(),
                "history": prov.history,
                "history_count": prov.history.len(),
            }))
        }
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            format!("memory '{id}' not found"),
        ),
        Err(e) => memory_error(e),
    }
}

/// POST /api/v1/memories/{id}/feedback — close the RAG loop.
///
/// Body `{"verdict": "helpful" | "wrong" | "obsolete"}`. `helpful` reinforces the memory
/// (importance up); `wrong`/`obsolete` retire it (bi-temporal expire + drop its vector). Lets
/// ranking learn from usage without an LLM. Tenant-scoped; replicated in cluster mode.
pub async fn memory_feedback(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    principals: PrincipalsHeader,
    Path(id): Path<String>,
    Json(req): Json<MemoryFeedbackRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_feedback").increment(1);
    let uuid = match uuid::Uuid::parse_str(&id) {
        Ok(u) => u,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ID",
                format!("'{id}' is not a valid memory id"),
            )
        }
    };
    let verdict = match ecphoria_core::MemoryFeedback::from_str_loose(&req.verdict) {
        Some(v) => v,
        None => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "INVALID_VERDICT",
                "verdict must be one of: helpful, wrong, obsolete".into(),
            )
        }
    };
    let tenant = effective_tenant(&auth, &tenant_header);
    let view = match view_for_memory(&engine, &auth, tenant.as_deref(), uuid, &principals).await {
        Ok(v) => v,
        Err(r) => return r,
    };

    let (memory, action) = match engine
        .memory_feedback_plan(uuid, tenant.as_deref(), verdict)
        .await
    {
        Ok(Some(pair)) => pair,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                format!("memory '{id}' not found"),
            )
        }
        Err(e) => return memory_error(e),
    };

    // Cluster mode: replicate the materialized change through the Raft log so followers converge.
    if let Some(Extension(coord)) = cluster {
        let ar = match &action {
            ecphoria_core::FeedbackAction::Reinforce(rows) => {
                ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows: rows.clone() }
            }
            ecphoria_core::FeedbackAction::Retire(ids) => {
                ecphoria_cluster::raft::types::AppRequest::MemoryExpire { ids: ids.clone() }
            }
        };
        return match coord.read().await.client_write(ar).await {
            Ok(_) => api_ok(
                serde_json::json!({ "verdict": req.verdict, "memory": echo_memory(&view, memory) }),
            ),
            Err(e) => cluster_write_error(e),
        };
    }

    match engine.memory_feedback_apply(action).await {
        Ok(()) => api_ok(
            serde_json::json!({ "verdict": req.verdict, "memory": echo_memory(&view, memory) }),
        ),
        Err(e) => memory_error(e),
    }
}

/// GET /api/v1/memories/contradictions — the HITL review queue.
///
/// Lists subjects with more than one active memory (only possible under
/// `cognition.contradiction_review`), each group awaiting resolution. Tenant/scope from the token.
pub async fn memory_contradictions(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    axum::extract::Query(q): axum::extract::Query<ContradictionsQuery>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_contradictions")
        .increment(1);
    let scope = scope_with_header(
        &auth,
        &tenant_header,
        None,
        q.user_id.as_deref(),
        q.agent_id.as_deref(),
        q.session_id.as_deref(),
    );
    let view = match view_of(&engine, &auth, &scope.tenant_id, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine.memory_contradictions_with_view(&scope, &view).await {
        Ok(mut groups) => {
            for g in &mut groups {
                scrub_memories(&view, &mut g.memories);
            }
            api_ok(serde_json::json!({ "contradictions": groups, "count": groups.len() }))
        }
        Err(e) => memory_error(e),
    }
}

/// POST /api/v1/memories/contradictions/resolve — resolve a contradiction by keeping one memory and
/// superseding the others for that subject. Replicated in cluster mode.
pub async fn memory_resolve_contradiction(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    Json(req): Json<ResolveContradictionRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_resolve_contradiction")
        .increment(1);
    let scope = scope_with_header(
        &auth,
        &tenant_header,
        None,
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let rows = match engine
        .memory_resolve_plan(&scope, &req.subject, req.keep_id)
        .await
    {
        Ok(rows) => rows,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, "RESOLVE_ERROR", e.to_string()),
    };
    let superseded = rows.len();

    if let Some(Extension(coord)) = cluster {
        return match coord
            .read()
            .await
            .client_write(ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows })
            .await
        {
            Ok(_) => api_ok(serde_json::json!({ "kept": req.keep_id, "superseded": superseded })),
            Err(e) => cluster_write_error(e),
        };
    }
    match engine.memory_apply_rows(rows).await {
        Ok(_) => api_ok(serde_json::json!({ "kept": req.keep_id, "superseded": superseded })),
        Err(e) => memory_error(e),
    }
}

/// Re-embed active memories with the currently-configured provider (admin).
///
/// Run after switching embedding model/dimension so existing memories are searchable under the new
/// vectors. Recomputes up to `limit` memories' vectors (oldest-updated first, so repeated calls page
/// forward through the corpus) and re-indexes them. In cluster mode the leader computes the fresh
/// vectors and replicates the rows via Raft so every node re-indexes identically.
///
/// POST /api/v1/admin/memory/reembed  { "limit": 1000 }
pub async fn memory_reembed(
    State(engine): State<Arc<EcphoriaEngine>>,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    Json(req): Json<MemoryReembedRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_reembed").increment(1);
    let limit = req.limit.unwrap_or(1000);

    let rows = match engine.memory_reembed_plan(limit).await {
        Ok(rows) => rows,
        Err(e) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "REEMBED_ERROR",
                e.to_string(),
            )
        }
    };
    let reembedded = rows.len();
    if reembedded == 0 {
        return api_ok(serde_json::json!({ "reembedded": 0 }));
    }

    if let Some(Extension(coord)) = cluster {
        return match coord
            .read()
            .await
            .client_write(ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows })
            .await
        {
            Ok(_) => api_ok(serde_json::json!({ "reembedded": reembedded })),
            Err(e) => cluster_write_error(e),
        };
    }
    match engine.memory_apply_rows(rows).await {
        Ok(_) => api_ok(serde_json::json!({ "reembedded": reembedded })),
        Err(e) => memory_error(e),
    }
}

/// Forget low-value memories via time-decay of importance (admin).
///
/// POST /api/v1/admin/memory/decay
pub async fn memory_consolidate(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    Json(req): Json<MemoryConsolidateRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_consolidate")
        .increment(1);
    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let keep = req.keep.unwrap_or(20);

    // Cluster mode: plan on the leader (summary + originals to expire), then replicate both through
    // the Raft log (summary as MemoryUpsert, originals as MemoryExpire) so followers converge.
    if let Some(Extension(coord)) = cluster {
        let plan = match engine.memory_consolidate_plan(&scope, keep).await {
            Ok(Some(p)) => p,
            Ok(None) => return api_ok(serde_json::json!({ "consolidated": null })),
            Err(e) => return memory_error(e),
        };
        let (input, expired) = plan;
        let (result, rows) = match engine.memory_plan(input).await {
            Ok(pair) => pair,
            Err(e) => return memory_error(e),
        };
        let coord = coord.read().await;
        if let Err(e) = coord
            .client_write(ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows })
            .await
        {
            return cluster_write_error(e);
        }
        return match coord
            .client_write(ecphoria_cluster::raft::types::AppRequest::MemoryExpire { ids: expired })
            .await
        {
            Ok(_) => api_ok(serde_json::json!({ "consolidated": result })),
            Err(e) => cluster_write_error(e),
        };
    }

    match engine.memory_consolidate(&scope, keep).await {
        Ok(Some(m)) => api_ok(serde_json::json!({ "consolidated": m })),
        Ok(None) => api_ok(serde_json::json!({ "consolidated": null })),
        Err(e) => memory_error(e),
    }
}

/// POST /api/v1/admin/memory/consolidate-similar — fold semantically-similar memory clusters into
/// abstractions (the "near-duplicate cluster" consolidation). Cluster-replicated.
pub async fn memory_consolidate_similar(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    Json(req): Json<MemoryConsolidateSimilarRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_consolidate_similar")
        .increment(1);
    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let threshold = req.threshold.unwrap_or(0.92);

    let plans = match engine
        .memory_consolidate_similar_plan(&scope, threshold)
        .await
    {
        Ok(p) => p,
        Err(e) => return memory_error(e),
    };
    let clusters = plans.len();

    // Cluster mode: for each fold, replicate the summary (MemoryUpsert) + the originals (MemoryExpire).
    if let Some(Extension(coord)) = cluster {
        let coord = coord.read().await;
        for (input, expired) in plans {
            let (_result, rows) = match engine.memory_plan(input).await {
                Ok(p) => p,
                Err(e) => return memory_error(e),
            };
            if let Err(e) = coord
                .client_write(ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows })
                .await
            {
                return cluster_write_error(e);
            }
            if let Err(e) = coord
                .client_write(ecphoria_cluster::raft::types::AppRequest::MemoryExpire {
                    ids: expired,
                })
                .await
            {
                return cluster_write_error(e);
            }
        }
        return api_ok(serde_json::json!({ "clusters_folded": clusters }));
    }

    for (input, expired) in plans {
        if let Err(e) = engine.memory_add(input).await {
            return memory_error(e);
        }
        if let Err(e) = engine.memory_expire(&expired).await {
            return memory_error(e);
        }
    }
    api_ok(serde_json::json!({ "clusters_folded": clusters }))
}

/// Upsert a pre-computed multi-modal embedding (text/image/audio/…).
pub async fn semantic_upsert(
    State(engine): State<Arc<EcphoriaEngine>>,
    Json(req): Json<SemanticUpsertRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "semantic_upsert").increment(1);
    let id = req
        .id
        .and_then(|s| uuid::Uuid::parse_str(&s).ok())
        .unwrap_or_else(uuid::Uuid::new_v4);
    match engine
        .semantic_upsert_modal(
            id,
            &req.modality,
            req.content,
            req.embedding,
            req.metadata.unwrap_or_else(|| serde_json::json!({})),
        )
        .await
    {
        Ok(()) => api_ok(serde_json::json!({ "id": id.to_string() })),
        Err(e) => api_error(StatusCode::BAD_REQUEST, "SEMANTIC_ERROR", e.to_string()),
    }
}

/// Vector search optionally restricted to one modality.
pub async fn semantic_modal_search(
    State(engine): State<Arc<EcphoriaEngine>>,
    Json(req): Json<ModalSearchRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "semantic_modal_search")
        .increment(1);
    match engine
        .semantic_search_modal(&req.vector, req.k.unwrap_or(5), req.modality.as_deref())
        .await
    {
        Ok(results) => api_ok(serde_json::json!({ "results": results })),
        Err(e) => api_error(StatusCode::BAD_REQUEST, "SEMANTIC_ERROR", e.to_string()),
    }
}

/// Add a graph edge between two entities (tenant-scoped).
pub async fn memory_link(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    cluster: Option<
        Extension<std::sync::Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    >,
    Json(req): Json<MemoryLinkRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_link").increment(1);
    let tenant = auth
        .as_ref()
        .and_then(|Extension(c)| c.tenant_id.clone())
        .unwrap_or_else(|| "default".into());

    // Cluster mode: generate the edge (id) on the leader and replicate it through the Raft log so
    // followers apply the identical row (was previously snapshot-only).
    if let Some(Extension(coord)) = cluster {
        let at = chrono::Utc::now();
        let id = uuid::Uuid::new_v4();
        let coord = coord.read().await;
        // Functional relation: close the prior active (src, relation) edge first, replicated with
        // the leader-supplied `at`/`by` so every node applies the identical close.
        if req.supersede {
            let sup = ecphoria_cluster::raft::types::AppRequest::GraphSupersede {
                tenant: Some(tenant.clone()),
                src: req.src.clone(),
                relation: req.relation.clone(),
                at,
                by: Some(id),
            };
            if let Err(e) = coord.client_write(sup).await {
                return cluster_write_error(e);
            }
        }
        let edge = ecphoria_core::memory::cognition::Edge {
            id,
            src: req.src,
            relation: req.relation,
            dst: req.dst,
            weight: 1.0,
            source_memory_id: None,
            valid_from: Some(at),
            ..Default::default()
        };
        let ar = ecphoria_cluster::raft::types::AppRequest::GraphAddEdge {
            tenant: Some(tenant),
            edge,
        };
        return match coord.client_write(ar).await {
            Ok(_) => api_ok(serde_json::json!({ "status": "ok" })),
            Err(e) => cluster_write_error(e),
        };
    }

    let result = if req.supersede {
        engine
            .memory_link_functional(&tenant, &req.src, &req.relation, &req.dst, None)
            .await
    } else {
        engine
            .memory_link(&tenant, &req.src, &req.relation, &req.dst, None)
            .await
    };
    match result {
        Ok(()) => api_ok(serde_json::json!({ "status": "ok" })),
        Err(e) => memory_error(e),
    }
}

/// Get an entity's 1-hop neighborhood in the memory graph (tenant-scoped).
/// List all knowledge-graph edges for the tenant (bulk graph view / export).
///
/// GET /api/v1/memories/edges?limit=N
pub async fn memory_edges(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    principals: PrincipalsHeader,
    axum::extract::Query(params): axum::extract::Query<MemoryEdgesQuery>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_edges").increment(1);
    let tenant = auth
        .as_ref()
        .and_then(|Extension(c)| c.tenant_id.clone())
        .unwrap_or_else(|| "default".into());
    let view = match view_of(&engine, &auth, &tenant, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine
        .memory_edges_with_view(&tenant, params.limit.unwrap_or(10_000), &view)
        .await
    {
        Ok(edges) => api_ok(serde_json::json!({ "edges": edges, "count": edges.len() })),
        Err(e) => memory_error(e),
    }
}

// ── Governed writes, external identity, and context packs ──────────────────────────────

/// Propose a memory instead of writing one — `POST /api/v1/memories?status=pending`.
///
/// Same body as `memory_add`. The result is a `pending` memory: invisible to retrieval, waiting
/// for `POST /api/v1/pending/{id}/accept`. This is the endpoint an agent gets when it may
/// contribute to memory but not decide what is true.
pub async fn memory_propose(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Json(req): Json<MemoryAddRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_propose").increment(1);

    if req.content.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "content is required".into(),
        );
    }
    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let input = ecphoria_core::memory::cognition::MemoryInput {
        scope,
        subject: req.subject,
        content: req.content,
        importance: req.importance,
        source_event_ids: vec![],
        metadata: req.metadata.unwrap_or_else(|| serde_json::json!({})),
        mem_type: req.mem_type,
        valid_from: req.valid_from,
        project: req.project,
        acl: None,
        facets: Default::default(),
    };
    let view = match view_of(&engine, &auth, &input.scope.tenant_id, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine.memory_propose(input).await {
        Ok(memory) => api_ok(serde_json::json!({
            "id": memory.id,
            "status": "pending",
            "memory": echo_memory(&view, memory),
        })),
        Err(e) => memory_error(e),
    }
}

/// The review queue — `GET /api/v1/pending`.
pub async fn pending_list(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    axum::extract::Query(params): axum::extract::Query<PendingListParams>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "pending_list").increment(1);

    let scope = scope_with_header(
        &auth,
        &tenant_header,
        params.tenant_id.as_deref(),
        params.user_id.as_deref(),
        params.agent_id.as_deref(),
        params.session_id.as_deref(),
    );
    let view = match view_of(&engine, &auth, &scope.tenant_id, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine
        .memory_pending_with_view(&scope, params.limit, &view)
        .await
    {
        Ok(mut items) => {
            scrub_memories(&view, &mut items);
            api_ok(serde_json::json!({ "items": items, "count": items.len() }))
        }
        Err(e) => memory_error(e),
    }
}

/// Accept a proposal — `POST /api/v1/pending/{id}/accept`.
pub async fn pending_accept(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Path(id): Path<String>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "pending_accept").increment(1);
    let (uuid, tenant) = match proposal_target(&id, &auth, &tenant_header) {
        Ok(pair) => pair,
        Err(response) => return *response,
    };
    let view = match view_of(&engine, &auth, &tenant, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine.memory_accept(uuid, &tenant).await {
        Ok(Some(added)) => api_ok(
            serde_json::json!({ "accepted": true, "memory": echo_memory(&view, added.memory) }),
        ),
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "NOT_PENDING",
            format!("no pending proposal {id} for this tenant"),
        ),
        Err(e) => memory_error(e),
    }
}

/// Reject a proposal — `POST /api/v1/pending/{id}/reject`.
pub async fn pending_reject(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    Path(id): Path<String>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "pending_reject").increment(1);
    let (uuid, tenant) = match proposal_target(&id, &auth, &tenant_header) {
        Ok(pair) => pair,
        Err(response) => return *response,
    };
    match engine.memory_reject(uuid, &tenant).await {
        Ok(true) => api_ok(serde_json::json!({ "rejected": true, "id": id })),
        Ok(false) => api_error(
            StatusCode::NOT_FOUND,
            "NOT_PENDING",
            format!("no pending proposal {id} for this tenant"),
        ),
        Err(e) => memory_error(e),
    }
}

/// Parse a proposal id and resolve the tenant that may decide on it.
fn proposal_target(
    id: &str,
    auth: &Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: &Option<Extension<TenantHeader>>,
) -> std::result::Result<(uuid::Uuid, String), Box<Response>> {
    let parsed = uuid::Uuid::parse_str(id).map_err(|_| {
        Box::new(api_error(
            StatusCode::BAD_REQUEST,
            "INVALID_ID",
            format!("'{id}' is not a valid memory id"),
        ))
    })?;
    let scope = scope_with_header(auth, tenant_header, None, None, None, None);
    Ok((parsed, scope.tenant_id))
}

/// Upsert keyed on the caller's identifier — `PUT /api/v1/memories/by-external-id`.
///
/// For importers and connectors: a webhook that redelivers, a backfill that reruns, a sync that
/// restarts must all converge on **one** memory per source record. The identifier maps to a stable
/// subject, so re-sending unchanged content confirms the existing memory and changed content
/// supersedes it — the same cognition every other write goes through, with no duplicate row.
pub async fn memory_upsert_by_external_id(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Json(req): Json<MemoryExternalUpsertRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "memory_upsert_external")
        .increment(1);

    if req.external_id.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "external_id is required".into(),
        );
    }
    if req.content.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "content is required".into(),
        );
    }

    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let subject = req
        .subject
        .clone()
        .unwrap_or_else(|| format!("ext:{}:{}", req.source, req.external_id));
    let mut metadata = req
        .metadata
        .clone()
        .unwrap_or_else(|| serde_json::json!({}));
    if let Some(map) = metadata.as_object_mut() {
        map.insert("external_id".into(), serde_json::json!(req.external_id));
        map.insert("source".into(), serde_json::json!(req.source));
    }
    let input = ecphoria_core::memory::cognition::MemoryInput {
        scope,
        subject: Some(subject),
        content: req.content,
        importance: req.importance,
        source_event_ids: vec![],
        metadata,
        mem_type: req.mem_type,
        valid_from: req.valid_from,
        project: req.project,
        acl: None,
        facets: Default::default(),
    };
    let view = match view_of(&engine, &auth, &input.scope.tenant_id, &principals, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match engine.memory_add(input).await {
        Ok(added) => api_ok(serde_json::json!({
            "id": added.memory.id,
            "outcome": added.outcome,
            "memory": echo_memory(&view, added.memory),
        })),
        Err(e) => memory_error(e),
    }
}

/// Everything an agent should know before a task, in one call — `POST /api/v1/context-pack`.
///
/// An agent runtime does not want to orchestrate three retrieval calls and then guess how much of
/// the result fits in its prompt. It wants one bounded answer. This endpoint runs the normal
/// hybrid retrieval, splits what comes back into **memories** (what is true) and **incidents**
/// (what went wrong), filters by allowed paths and kinds, and cuts the whole thing to a token
/// budget — highest-ranked first, so truncation drops the least relevant, never the best.
///
/// The budget is a ceiling, not a target: `tokens_estimated` is what was actually kept, and
/// `truncated` says whether anything was dropped to respect it.
pub async fn context_pack(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Option<Extension<crate::auth::middleware::AuthContext>>,
    tenant_header: Option<Extension<TenantHeader>>,
    principals: PrincipalsHeader,
    Json(req): Json<ContextPackRequest>,
) -> Response {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => "context_pack").increment(1);

    if req.query.trim().is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "MISSING_FIELD",
            "query is required".into(),
        );
    }
    let scope = scope_with_header(
        &auth,
        &tenant_header,
        req.tenant_id.as_deref(),
        req.user_id.as_deref(),
        req.agent_id.as_deref(),
        req.session_id.as_deref(),
    );
    let view = match view_of(
        &engine,
        &auth,
        &scope.tenant_id,
        &principals,
        req.principals.as_deref(),
    ) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let filter = SearchFilter {
        project: req.project.clone(),
        ..Default::default()
    };
    let hits = match engine
        .memory_search_with_view(
            &req.query,
            &scope,
            req.k.clamp(1, 200),
            &filter,
            None,
            &view,
        )
        .await
    {
        Ok(hits) => hits,
        Err(e) => return memory_error(e),
    };

    let mut memories = Vec::new();
    let mut incidents = Vec::new();
    let mut spent = 0usize;
    let mut truncated = false;
    for hit in &hits {
        let memory = &hit.memory;
        if !kind_allowed(memory, &req.kinds) || !paths_allow(memory, &req.paths) {
            continue;
        }
        let cost = estimate_tokens(&memory.content);
        if spent + cost > req.budget_tokens {
            // Ranked order: everything after this point is less relevant, so stop rather than
            // cherry-pick shorter items and hand back a pack that misrepresents the ranking.
            truncated = true;
            break;
        }
        spent += cost;
        let item = pack_item(memory, hit.score);
        if kind_of(memory).as_deref() == Some("incident") {
            incidents.push(item);
        } else {
            memories.push(item);
        }
    }

    api_ok(serde_json::json!({
        "query": req.query,
        "memories": memories,
        "incidents": incidents,
        "related_items": Vec::<serde_json::Value>::new(),
        "tokens_estimated": spent,
        "budget_tokens": req.budget_tokens,
        "truncated": truncated,
        "candidates": hits.len(),
    }))
}

/// Rough token count: ~4 characters per token. Deliberately an estimate — the exact number
/// depends on the consumer's tokenizer, and a pack that is 5 % under budget is harmless while a
/// pack that overflows the prompt is not.
fn estimate_tokens(text: &str) -> usize {
    text.chars().count().div_ceil(4)
}

fn kind_of(memory: &ecphoria_core::memory::cognition::Memory) -> Option<String> {
    memory
        .metadata
        .get("kind")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn kind_allowed(memory: &ecphoria_core::memory::cognition::Memory, kinds: &[String]) -> bool {
    if kinds.is_empty() {
        return true;
    }
    kind_of(memory).is_some_and(|kind| kinds.iter().any(|k| k == &kind))
}

/// A memory that names paths is only relevant to a task allowed to touch one of them. A memory
/// that names none is general knowledge and always passes.
fn paths_allow(memory: &ecphoria_core::memory::cognition::Memory, allowed: &[String]) -> bool {
    if allowed.is_empty() {
        return true;
    }
    let Some(paths) = memory.metadata.get("paths").and_then(|v| v.as_array()) else {
        return true;
    };
    if paths.is_empty() {
        return true;
    }
    paths
        .iter()
        .filter_map(|p| p.as_str())
        .any(|path| allowed.iter().any(|pattern| overlaps(path, pattern)))
}

/// Do a memory's path and a task's allowed path refer to the same code?
///
/// Both sides may be globs: a memory can be filed against `src/orders/**` while a task is allowed
/// `src/orders/total.py`, or the reverse. Matching in one direction only would drop exactly the
/// memories a task needs, so the test is symmetric.
fn overlaps(path: &str, pattern: &str) -> bool {
    path_matches(path, pattern) || path_matches(pattern, path)
}

/// Glob-lite match: `src/**` and `src/*.rs` behave as a caller expects without pulling a glob
/// crate into the gateway.
fn path_matches(path: &str, pattern: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix("/**") {
        return path == prefix || path.starts_with(&format!("{prefix}/"));
    }
    if let Some(prefix) = pattern.strip_suffix("**") {
        return path.starts_with(prefix);
    }
    if let Some((prefix, suffix)) = pattern.split_once('*') {
        return path.starts_with(prefix) && path.ends_with(suffix);
    }
    path == pattern
}

fn pack_item(memory: &ecphoria_core::memory::cognition::Memory, score: f32) -> serde_json::Value {
    serde_json::json!({
        "id": memory.id,
        "kind": kind_of(memory).unwrap_or_else(|| memory.mem_type.clone()),
        "subject": memory.subject.clone().unwrap_or_default(),
        "content": memory.content,
        "score": score,
        "valid_from": memory.valid_from,
        "valid_to": memory.valid_to,
        "provenance": memory
            .metadata
            .get("provenance")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({})),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::middleware::{AuthContext, Role};

    fn ctx(role: Role) -> Option<Extension<AuthContext>> {
        Some(Extension(AuthContext {
            identity: "k".into(),
            role,
            agent_id: None,
            tenant_id: Some("acme".into()),
        }))
    }

    async fn grant_as(role: Option<Role>) -> StatusCode {
        let engine = Arc::new(
            EcphoriaEngine::new(ecphoria_core::CoreConfig::default())
                .await
                .unwrap(),
        );
        let resp = grant_create(
            State(engine),
            role.and_then(ctx),
            Json(MemoryGrantRequest {
                grantee_user_id: "mallory".into(),
                grantor_user_id: "alice".into(),
            }),
        )
        .await;
        resp.status()
    }

    #[tokio::test]
    async fn grant_create_requires_admin() {
        for role in [Role::Writer, Role::Agent, Role::Reader, Role::Service] {
            assert_eq!(
                grant_as(Some(role.clone())).await,
                StatusCode::FORBIDDEN,
                "{role:?}"
            );
        }
        assert_eq!(grant_as(Some(Role::Admin)).await, StatusCode::OK);
        // Auth disabled (dev mode): trusted.
        assert_eq!(grant_as(None).await, StatusCode::OK);
    }
}
