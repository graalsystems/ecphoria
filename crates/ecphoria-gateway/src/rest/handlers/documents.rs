//! The documents API (contract C3): batch ingest, permissions, expiry, prune, search, read, stats.
//!
//! Who may call what is decided **here** as well as by the route-level role middleware, because
//! the middleware only knows methods: a `writer` may `POST` anywhere, and `POST /documents/search`
//! is the one route a `service` key may post to. So each handler states its roles:
//!
//! | route | roles |
//! |---|---|
//! | `POST /documents`, `/documents/batch`, `/acl`, `/expire`, `/prune` | writer, admin |
//! | `POST /documents/search`, `/documents/read` | service, admin |
//! | `GET /documents/stats` | reader, service, writer, admin |
//!
//! (With auth disabled there is no role and every route is open, like the rest of the API.)
//!
//! Bodies are bare JSON and errors are `{"error": {"code", "message", "request_id"}}`; a request
//! that is wrong is a `422 VALIDATION_FAILED` that lists **everything** wrong with it at once.
//! Every read goes through the single view resolver ([`view_of`]).

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::Extension;
use ecphoria_core::engine::{
    acl_outcome, DocumentBatchItem, DocumentBatchPlan, DocumentError, DocumentFacetsIn,
    DocumentFilters, MAX_DOCUMENTS_PER_BATCH, MAX_DOCUMENT_HITS,
};
use ecphoria_core::memory::cognition::MemoryRow;
use ecphoria_core::EcphoriaEngine;
use serde::de::DeserializeOwned;
use serde::Deserialize;

use crate::auth::middleware::{AuthContext, Role};
use crate::auth::principals::PrincipalsHeader;
use crate::rest::models::*;

use super::{
    api_error, api_ok, cluster_write_error, memory_error, scope_with_header, view_of, TenantHeader,
};

type Auth = Option<Extension<AuthContext>>;
type Tenant = Option<Extension<TenantHeader>>;
type Cluster = Option<Extension<Arc<tokio::sync::RwLock<ecphoria_cluster::ClusterCoordinator>>>>;

/// Items per `acl` / `expire` request, at most.
pub const MAX_ITEMS_PER_REQUEST: usize = 5_000;
/// Rows per Raft entry. A document's rows are never split across entries.
const ROWS_PER_ENTRY: usize = 400;

// ── Small helpers ───────────────────────────────────────────────────────────────────────────

/// Refuse a caller whose role is not in `allowed` (auth disabled = no role = allowed).
#[allow(clippy::result_large_err)]
fn require(auth: &Auth, allowed: &[Role], what: &str) -> Result<(), Response> {
    match auth {
        Some(Extension(ctx)) if !allowed.contains(&ctx.role) => Err(api_error(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            format!(
                "role `{}` may not {what}",
                format!("{:?}", ctx.role).to_lowercase()
            ),
        )),
        _ => Ok(()),
    }
}

const WRITERS: &[Role] = &[Role::Writer, Role::Admin];
/// Who may search and read. What each sees is `resolve_view`'s business: a `Reader` gets unrestricted
/// documents only, and is refused if it sends principals.
const READERS: &[Role] = &[Role::Reader, Role::Service, Role::Admin];

/// Decode a JSON body, answering a malformed one in the error envelope.
#[allow(clippy::result_large_err)]
fn parse<T: DeserializeOwned>(body: &Bytes) -> Result<T, Response> {
    serde_json::from_slice(body).map_err(|e| {
        api_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "VALIDATION_FAILED",
            format!("the body is not a valid request: {e}"),
        )
    })
}

/// 422 listing every problem.
fn invalid(problems: Vec<String>) -> Response {
    api_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        "VALIDATION_FAILED",
        problems.join("; "),
    )
}

fn project_problem(project: &Option<String>, problems: &mut Vec<String>) -> String {
    match project.as_deref().map(str::trim) {
        Some(p) if !p.is_empty() => p.to_string(),
        _ => {
            problems.push("project is required".into());
            String::new()
        }
    }
}

/// Write planned rows: locally on a single node, as Raft entries in a cluster (the leader planned
/// them; every node applies the same rows, followers through `memory_apply_rows`). Rows travel as
/// `MemoryUpsert` — a superseded or expired section is the same row with another `state`, an
/// in-place ACL or facet change is the same row id with new fields — so the log format is
/// untouched.
#[allow(clippy::result_large_err)] // `Response` is what every handler returns on refusal.
async fn write_groups(
    engine: &EcphoriaEngine,
    cluster: Cluster,
    groups: Vec<Vec<MemoryRow>>,
) -> Result<(), Response> {
    let groups: Vec<Vec<MemoryRow>> = groups.into_iter().filter(|g| !g.is_empty()).collect();
    if groups.is_empty() {
        return Ok(());
    }
    let Some(Extension(coord)) = cluster else {
        return engine
            .document_apply_rows(groups.into_iter().flatten().collect())
            .await
            .map(|_| ())
            .map_err(memory_error);
    };
    let mut entries: Vec<Vec<MemoryRow>> = vec![Vec::new()];
    for g in groups {
        let cur = entries.last_mut().expect("never empty");
        if !cur.is_empty() && cur.len() + g.len() > ROWS_PER_ENTRY {
            entries.push(g);
        } else {
            cur.extend(g);
        }
    }
    let coord = coord.read().await;
    for rows in entries {
        coord
            .client_write(ecphoria_cluster::raft::types::AppRequest::MemoryUpsert { rows })
            .await
            .map_err(cluster_write_error)?;
    }
    Ok(())
}

fn bump(endpoint: &'static str) {
    metrics::counter!("ecphoria_rest_requests_total", "endpoint" => endpoint).increment(1);
}

// ── POST /documents/batch ───────────────────────────────────────────────────────────────────

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct FacetsIn {
    source: Option<String>,
    container: Option<String>,
    title: Option<String>,
    url: Option<String>,
    author: Option<String>,
    labels: Vec<String>,
    mime: Option<String>,
    lang: Option<String>,
    modified_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct DocIn {
    path: String,
    content: String,
    valid_from: Option<chrono::DateTime<chrono::Utc>>,
    acl: Option<Vec<String>>,
    facets: Option<FacetsIn>,
    metadata: Option<serde_json::Value>,
}

impl From<DocIn> for DocumentBatchItem {
    fn from(d: DocIn) -> Self {
        let f = d.facets.unwrap_or_default();
        DocumentBatchItem {
            path: d.path,
            content: d.content,
            valid_from: d.valid_from,
            acl: d.acl,
            facets: DocumentFacetsIn {
                source: f.source,
                container: f.container,
                title: f.title,
                url: f.url,
                author: f.author,
                labels: f.labels,
                mime: f.mime,
                lang: f.lang,
                modified_at: f.modified_at,
            },
            metadata: d.metadata.unwrap_or_else(|| serde_json::json!({})),
        }
    }
}

#[derive(Debug, Deserialize)]
struct BatchReq {
    project: Option<String>,
    #[serde(default)]
    target_chars: Option<usize>,
    documents: Option<Vec<serde_json::Value>>,
}

/// Ingest many documents: chunk, supersede / confirm / insert, update in place, sweep.
///
/// `POST /api/v1/documents/batch`
pub async fn documents_batch(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Auth,
    tenant_header: Tenant,
    cluster: Cluster,
    body: Bytes,
) -> Response {
    bump("documents_batch");
    if let Err(r) = require(&auth, WRITERS, "write documents") {
        return r;
    }
    let req: BatchReq = match parse(&body) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let mut problems = Vec::new();
    let project = project_problem(&req.project, &mut problems);
    if req.documents.is_none() {
        problems.push("documents is required".into());
    }
    if !problems.is_empty() {
        return invalid(problems);
    }
    let raw = req.documents.unwrap_or_default();
    if raw.len() > MAX_DOCUMENTS_PER_BATCH {
        return api_error(
            StatusCode::BAD_REQUEST,
            "TOO_MANY_DOCUMENTS",
            format!(
                "{} documents exceeds the limit of {MAX_DOCUMENTS_PER_BATCH} per call",
                raw.len()
            ),
        );
    }
    let mut errors: Vec<DocumentError> = Vec::new();
    let mut items = Vec::with_capacity(raw.len());
    for value in raw {
        let path = value
            .get("path")
            .and_then(|p| p.as_str())
            .unwrap_or_default()
            .to_string();
        match serde_json::from_value::<DocIn>(value) {
            Ok(d) => items.push(DocumentBatchItem::from(d)),
            Err(e) => errors.push(DocumentError {
                path,
                error: format!("invalid document: {e}"),
            }),
        }
    }

    let scope = scope_with_header(&auth, &tenant_header, None, None, None, None);
    let plan = match engine
        .document_plan_batch(&scope, &project, req.target_chars, items)
        .await
    {
        Ok(p) => p,
        Err(e) => return memory_error(e),
    };
    let DocumentBatchPlan {
        results,
        errors: planned_errors,
        groups,
    } = plan;
    if let Err(r) = write_groups(&engine, cluster, groups).await {
        return r;
    }
    errors.extend(planned_errors);
    for r in &results {
        for (outcome, n) in [
            ("inserted", r.inserted),
            ("superseded", r.superseded),
            ("confirmed", r.confirmed),
            ("updated", r.updated),
            ("removed", r.removed),
        ] {
            if n > 0 {
                metrics::counter!("ecphoria_documents_sections_total", "outcome" => outcome)
                    .increment(n as u64);
            }
        }
    }
    metrics::counter!("ecphoria_documents_errors_total").increment(errors.len() as u64);
    api_ok(serde_json::json!({ "results": results, "errors": errors }))
}

// ── POST /documents/acl ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct AclReq {
    project: Option<String>,
    updates: Option<Vec<serde_json::Value>>,
}

/// Change the permissions of whole documents, in place (no re-chunking, no re-embedding).
///
/// `POST /api/v1/documents/acl { "project", "updates": [{"path", "acl": [..] | null}] }`
pub async fn documents_acl(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Auth,
    tenant_header: Tenant,
    cluster: Cluster,
    body: Bytes,
) -> Response {
    bump("documents_acl");
    if let Err(r) = require(&auth, WRITERS, "change document permissions") {
        return r;
    }
    let req: AclReq = match parse(&body) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let mut problems = Vec::new();
    let project = project_problem(&req.project, &mut problems);
    let raw = req.updates.unwrap_or_else(|| {
        problems.push("updates is required".into());
        Vec::new()
    });
    if raw.len() > MAX_ITEMS_PER_REQUEST {
        return api_error(
            StatusCode::BAD_REQUEST,
            "TOO_MANY_ITEMS",
            format!(
                "{} updates exceeds the limit of {MAX_ITEMS_PER_REQUEST} per call",
                raw.len()
            ),
        );
    }
    let mut updates: Vec<(String, Option<Vec<String>>)> = Vec::with_capacity(raw.len());
    for (i, u) in raw.iter().enumerate() {
        let Some(path) = u
            .get("path")
            .and_then(|p| p.as_str())
            .filter(|p| !p.is_empty())
        else {
            problems.push(format!("updates[{i}].path must be a non-empty string"));
            continue;
        };
        let acl = match u.get("acl") {
            None => {
                problems.push(format!(
                    "updates[{i}].acl is required (null = unrestricted, [] = nobody)"
                ));
                continue;
            }
            Some(serde_json::Value::Null) => None,
            Some(v) => match serde_json::from_value::<Vec<String>>(v.clone()) {
                Ok(list) if list.iter().all(|p| !p.trim().is_empty()) => Some(list),
                _ => {
                    problems.push(format!(
                        "updates[{i}].acl must be null or a list of non-empty strings"
                    ));
                    continue;
                }
            },
        };
        updates.push((path.to_string(), acl));
    }
    if !problems.is_empty() {
        return invalid(problems);
    }

    let scope = scope_with_header(&auth, &tenant_header, None, None, None, None);
    let (rows, covered) = match engine
        .document_set_acl_plan(&scope, &project, &updates)
        .await
    {
        Ok(p) => p,
        Err(e) => return memory_error(e),
    };
    if let Err(r) = write_groups(&engine, cluster, vec![rows]).await {
        return r;
    }
    let out = acl_outcome(&updates, &covered);
    metrics::counter!("ecphoria_documents_acl_updated_total").increment(out.updated as u64);
    api_ok(serde_json::json!({ "updated": out.updated, "unknown_paths": out.unknown_paths }))
}

// ── POST /documents/expire ──────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct ExpireReq {
    project: Option<String>,
    paths: Option<Vec<String>>,
}

/// Expire documents (every active section; history is kept).
///
/// `POST /api/v1/documents/expire { "project", "paths": [..] }`
pub async fn documents_expire(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Auth,
    tenant_header: Tenant,
    cluster: Cluster,
    body: Bytes,
) -> Response {
    bump("documents_expire");
    if let Err(r) = require(&auth, WRITERS, "expire documents") {
        return r;
    }
    let req: ExpireReq = match parse(&body) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let mut problems = Vec::new();
    let project = project_problem(&req.project, &mut problems);
    if req.paths.is_none() {
        problems.push("paths is required".into());
    }
    if !problems.is_empty() {
        return invalid(problems);
    }
    let paths = req.paths.unwrap_or_default();
    if paths.len() > MAX_ITEMS_PER_REQUEST {
        return api_error(
            StatusCode::BAD_REQUEST,
            "TOO_MANY_ITEMS",
            format!(
                "{} paths exceeds the limit of {MAX_ITEMS_PER_REQUEST} per call",
                paths.len()
            ),
        );
    }
    let scope = scope_with_header(&auth, &tenant_header, None, None, None, None);
    let (rows, expired) = match engine.document_expire_plan(&scope, &project, &paths).await {
        Ok(p) => p,
        Err(e) => return memory_error(e),
    };
    if let Err(r) = write_groups(&engine, cluster, vec![rows]).await {
        return r;
    }
    metrics::counter!("ecphoria_documents_expired_total").increment(expired as u64);
    api_ok(serde_json::json!({ "expired": expired }))
}

// ── POST /documents/prune ───────────────────────────────────────────────────────────────────

/// Expire documents that vanished from a source.
///
/// `POST /api/v1/documents/prune { "project", "keep_paths": [..], "path_prefix"?, "whole_project"? }`
///
/// The per-document sweep of an ingest only removes *sections* of a file it was given; a file
/// deleted from the source is simply never mentioned again, and silence cannot be told from "not
/// imported this run". An importer that knows the full set closes that loop. With `path_prefix`
/// only documents under it are candidates (a loader that prunes one container at a time). Without
/// one the whole project is, and the caller must say so with `whole_project: true`. An empty
/// `keep_paths` is refused either way: it would expire everything the request can reach.
pub async fn document_prune(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Auth,
    tenant_header: Tenant,
    cluster: Cluster,
    body: Bytes,
) -> Response {
    bump("document_prune");
    if let Err(r) = require(&auth, WRITERS, "prune documents") {
        return r;
    }
    let req: DocumentPruneRequest = match parse(&body) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let mut problems = Vec::new();
    if req.project.trim().is_empty() {
        problems.push("project is required".to_string());
    }
    if req.keep_paths.is_empty() {
        problems
            .push("keep_paths must not be empty — refusing to expire everything it reaches".into());
    }
    let prefix = req.path_prefix.as_deref().filter(|p| !p.is_empty());
    if prefix.is_none() && !req.whole_project {
        problems.push(
            "path_prefix is required unless whole_project is true: keep_paths is a partial list \
             when pruning one container, and the rest of the project must not be expired"
                .into(),
        );
    }
    if !problems.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "INVALID_PRUNE",
            problems.join("; "),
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
    let rows = match engine
        .document_prune_plan(&scope, &req.project, &req.keep_paths, prefix)
        .await
    {
        Ok(r) => r,
        Err(e) => return memory_error(e),
    };
    let expired = rows.len();
    if let Err(r) = write_groups(&engine, cluster, vec![rows]).await {
        return r;
    }
    metrics::counter!("ecphoria_documents_expired_total").increment(expired as u64);
    api_ok(serde_json::json!({ "project": req.project, "expired": expired }))
}

// ── POST /documents (legacy single document) ────────────────────────────────────────────────

/// Ingest one Markdown document as independently-addressed sections.
///
/// `POST /api/v1/documents { "path": "docs/runbook.md", "content": "# ...", "valid_from": "..." }`
///
/// The original single-document route. It is a one-item batch: the same writer-role check, the
/// same read-only planning (`document_plan_batch`) and the same write (`write_groups`: a local
/// apply on a single node, Raft `MemoryUpsert` entries in a cluster) as `POST /documents/batch`,
/// so followers receive what the leader writes. Unlike the batch route `project` stays
/// optional (absent: sections are stored without one, as this route always did), and the
/// response keeps its original shape: the counts of that one document, flat.
///
/// This route has no way to state an audience or facets, so it is a **content-only update**: when
/// the document already exists (active sections for that scope + project + path) the item carries
/// the document's current `acl` and facets (read with `document_current_audience`), so a document
/// restricted through `/documents/batch` or `/documents/acl` stays restricted with the same
/// principals and keeps its source, container, title, ... when its content is re-ingested here. A
/// document that does not exist yet is created unrestricted with no facets. An unchanged re-ingest
/// confirms without writing a version.
///
/// Chunking happens server-side deliberately: the removal sweep has to compare against what is
/// already stored, so a client cannot do it correctly on its own.
pub async fn document_ingest(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Auth,
    tenant_header: Tenant,
    cluster: Cluster,
    axum::Json(req): axum::Json<DocumentIngestRequest>,
) -> Response {
    bump("document_ingest");
    if let Err(r) = require(&auth, WRITERS, "write documents") {
        return r;
    }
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
    let project = req
        .project
        .as_deref()
        .map(str::trim)
        .unwrap_or_default()
        .to_string();
    let (acl, facets) = match engine
        .document_current_audience(&scope, &project, &req.path)
        .await
    {
        Ok(Some(current)) => current,
        Ok(None) => (None, DocumentFacetsIn::default()),
        Err(e) => return memory_error(e),
    };
    let item = DocumentBatchItem {
        path: req.path.clone(),
        content: req.content.clone(),
        valid_from: req.valid_from,
        acl,
        facets,
        metadata: req
            .metadata
            .clone()
            .unwrap_or_else(|| serde_json::json!({})),
    };
    let plan = match engine
        .document_plan_batch(&scope, &project, req.target_chars, vec![item])
        .await
    {
        Ok(p) => p,
        Err(e) => return memory_error(e),
    };
    let DocumentBatchPlan {
        results,
        errors,
        groups,
    } = plan;
    // A document the planner refuses (a `#` in the path, a failed validation) is a client error.
    if let Some(e) = errors.into_iter().next() {
        return api_error(StatusCode::BAD_REQUEST, "DOCUMENT_ERROR", e.error);
    }
    if let Err(r) = write_groups(&engine, cluster, groups).await {
        return r;
    }
    let Some(result) = results.into_iter().next() else {
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "DOCUMENT_ERROR",
            "the planner returned no result".into(),
        );
    };
    for (outcome, n) in [
        ("inserted", result.inserted),
        ("superseded", result.superseded),
        ("confirmed", result.confirmed),
        ("updated", result.updated),
        ("removed", result.removed),
    ] {
        if n > 0 {
            metrics::counter!("ecphoria_documents_sections_total", "outcome" => outcome)
                .increment(n as u64);
        }
    }
    api_ok(serde_json::to_value(result).unwrap_or_default())
}

// ── POST /documents/search ──────────────────────────────────────────────────────────────────

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(crate) struct FiltersIn {
    pub(crate) sources: Vec<String>,
    pub(crate) containers: Vec<String>,
    pub(crate) langs: Vec<String>,
    pub(crate) labels: Vec<String>,
    pub(crate) modified_after: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) modified_before: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) path_prefix: Option<String>,
}

impl From<FiltersIn> for DocumentFilters {
    fn from(f: FiltersIn) -> Self {
        DocumentFilters {
            sources: f.sources,
            containers: f.containers,
            langs: f.langs,
            labels: f.labels,
            modified_after: f.modified_after,
            modified_before: f.modified_before,
            path_prefix: f.path_prefix,
        }
    }
}

#[derive(Debug, Deserialize)]
struct SearchReq {
    query: Option<String>,
    #[serde(default)]
    k: Option<usize>,
    project: Option<String>,
    #[serde(default)]
    principals: Option<Vec<String>>,
    #[serde(default)]
    filters: Option<FiltersIn>,
}

/// Hybrid search over the documents the caller may see.
///
/// `POST /api/v1/documents/search`
pub async fn documents_search(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Auth,
    tenant_header: Tenant,
    principals: PrincipalsHeader,
    body: Bytes,
) -> Response {
    bump("documents_search");
    if let Err(r) = require(
        &auth,
        READERS,
        "search documents (reader, service or admin only)",
    ) {
        return r;
    }
    let req: SearchReq = match parse(&body) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let mut problems = Vec::new();
    let project = project_problem(&req.project, &mut problems);
    let query = req.query.as_deref().map(str::trim).unwrap_or_default();
    if query.is_empty() {
        problems.push("query is required".into());
    }
    if req.k == Some(0) {
        problems.push("k must be at least 1".into());
    }
    if !problems.is_empty() {
        return invalid(problems);
    }
    let scope = scope_with_header(&auth, &tenant_header, None, None, None, None);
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
    let filters: DocumentFilters = req.filters.unwrap_or_default().into();
    let k = req.k.unwrap_or(5).min(MAX_DOCUMENT_HITS);
    match engine
        .document_search(&scope, &project, query, k, &view, &filters)
        .await
    {
        Ok(found) => api_ok(serde_json::to_value(found).unwrap_or_default()),
        Err(e) => memory_error(e),
    }
}

// ── POST /documents/read ────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct ReadReq {
    project: Option<String>,
    path: Option<String>,
    #[serde(default)]
    section: Option<String>,
    #[serde(default)]
    principals: Option<Vec<String>>,
    #[serde(default)]
    filters: Option<FiltersIn>,
}

/// One document (or one section) as Markdown. A document the caller may not see, or that does not
/// match `filters`, answers 404 exactly like one that does not exist.
///
/// `POST /api/v1/documents/read`
pub async fn documents_read(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Auth,
    tenant_header: Tenant,
    principals: PrincipalsHeader,
    body: Bytes,
) -> Response {
    bump("documents_read");
    if let Err(r) = require(
        &auth,
        READERS,
        "read documents (reader, service or admin only)",
    ) {
        return r;
    }
    let req: ReadReq = match parse(&body) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let mut problems = Vec::new();
    let project = project_problem(&req.project, &mut problems);
    let path = req.path.as_deref().map(str::trim).unwrap_or_default();
    if path.is_empty() {
        problems.push("path is required".into());
    }
    if !problems.is_empty() {
        return invalid(problems);
    }
    let scope = scope_with_header(&auth, &tenant_header, None, None, None, None);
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
    let filters: DocumentFilters = req.filters.unwrap_or_default().into();
    match engine
        .document_read(
            &scope,
            &project,
            path,
            req.section.as_deref(),
            &view,
            &filters,
        )
        .await
    {
        Ok(Some(doc)) => api_ok(serde_json::to_value(doc).unwrap_or_default()),
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "document not found".into(),
        ),
        Err(e) => memory_error(e),
    }
}

// ── GET /documents/stats ────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct StatsQuery {
    project: Option<String>,
}

/// Counts over a project's active documents.
///
/// `GET /api/v1/documents/stats?project=kb`
///
/// Counts only: no path, title or ACL is returned. `writer`, `service` and `admin` (and a
/// deployment without auth) count everything, `restricted` included (documents, not sections,
/// that carry an ACL, the empty one included). A `reader` asserts no principals, so it counts only
/// the unrestricted documents: `restricted` is 0 and a source or container that holds only
/// restricted documents is absent.
pub async fn documents_stats(
    State(engine): State<Arc<EcphoriaEngine>>,
    auth: Auth,
    tenant_header: Tenant,
    Query(q): Query<StatsQuery>,
) -> Response {
    bump("documents_stats");
    if let Err(r) = require(
        &auth,
        &[Role::Reader, Role::Service, Role::Writer, Role::Admin],
        "read document statistics",
    ) {
        return r;
    }
    let mut problems = Vec::new();
    let project = project_problem(&q.project, &mut problems);
    if !problems.is_empty() {
        return invalid(problems);
    }
    let scope = scope_with_header(&auth, &tenant_header, None, None, None, None);
    let view = match &auth {
        Some(Extension(ctx)) if ctx.role == Role::Reader => {
            ecphoria_core::memory::acl::AclView::unrestricted_only()
        }
        _ => ecphoria_core::memory::acl::AclView::Bypass,
    };
    match engine.document_stats(&scope, &project, &view).await {
        Ok(st) => {
            let map = |v: Vec<(String, usize)>| {
                v.into_iter()
                    .map(|(k, n)| (k, serde_json::Value::from(n)))
                    .collect::<serde_json::Map<_, _>>()
            };
            api_ok(serde_json::json!({
                "documents": st.documents,
                "sections": st.sections,
                "restricted": st.restricted,
                "by_source": map(st.by_source),
                "by_container": map(st.by_container),
                "last_ingest_at": st.last_ingest_at.map(|t| {
                    t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                }),
            }))
        }
        Err(e) => memory_error(e),
    }
}
