//! One leak test per read path of the gateway (REST, MCP, gRPC, PG-wire).
//!
//! Every test runs against the same tenant, `acme`, holding:
//!
//! | memory | content marker | ACL |
//! |---|---|---|
//! | open | `OPEN-ALPHA` | none (everyone) |
//! | mine | `SEALED-A` | `user:a@x.fr` |
//! | nobody | `SEALED-NOBODY` | `[]` (no one) |
//!
//! plus a pending proposal (`SEALED-PENDING`, ACL `[]`) and two graph edges whose source memories
//! are the restricted ones. Callers are API keys of each role; a response that contains a marker
//! its caller may not see is a leak.

#![cfg(test)]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request as HttpRequest, StatusCode};
use axum::Router;
use ecphoria_core::memory::cognition::{MemoryInput, MemoryScope};
use ecphoria_core::EcphoriaEngine;
use tower::ServiceExt;

use crate::auth::middleware::AuthState;

const OPEN: &str = "OPEN-ALPHA";
const MINE: &str = "SEALED-A";
const NOBODY: &str = "SEALED-NOBODY";
const PENDING: &str = "SEALED-PENDING";
const A: &str = "user:a@x.fr";
/// An address that appears only in the ACL of the restricted rows (never in their content), so a
/// response containing it echoes an ACL.
const A_ADDR: &str = "a@x.fr";

const ADMIN: &str = "kadmin";
const SERVICE: &str = "ksvc";
const READER: &str = "krd";
const WRITER: &str = "kwr";

struct Fx {
    engine: Arc<EcphoriaEngine>,
    app: Router,
    auth: AuthState,
    open: uuid::Uuid,
    mine: uuid::Uuid,
    nobody: uuid::Uuid,
}

fn auth_state() -> AuthState {
    AuthState::new(
        vec![
            format!("{ADMIN}@acme:admin"),
            format!("{SERVICE}@acme:service"),
            format!("{READER}@acme:reader"),
            format!("{WRITER}@acme:writer"),
        ],
        None,
        0,
    )
}

async fn fx() -> Fx {
    let mut c = ecphoria_core::CoreConfig::in_memory();
    c.memory.episodic.db_path = ":memory:".into();
    c.memory.state.db_path = ":memory:".into();
    c.memory.cognition.db_path = ":memory:".into();
    c.runtime.db_path = ":memory:".into();
    let engine = Arc::new(EcphoriaEngine::new(c).await.unwrap());
    let scope = MemoryScope::tenant("acme");
    let add = |subject: &'static str, text: &'static str, acl: Option<Vec<String>>| {
        let mut input = MemoryInput::new(scope.clone(), text).with_subject(subject);
        if let Some(a) = acl {
            input = input.with_acl(a);
        }
        let engine = engine.clone();
        async move { engine.memory_add(input).await.unwrap().memory.id }
    };
    let open = add("doc/open", "OPEN-ALPHA lease quorum handoff", None).await;
    let mine = add(
        "doc/mine",
        "SEALED-A lease quorum handoff",
        Some(vec![A.to_string()]),
    )
    .await;
    let nobody = add(
        "doc/nobody",
        "SEALED-NOBODY lease quorum handoff",
        Some(vec![]),
    )
    .await;
    engine
        .memory_link("acme", "OPENHUB", "uses", "OPENLEAF", Some(open))
        .await
        .unwrap();
    engine
        .memory_link("acme", "SEALEDHUB", "uses", "SEALEDLEAF", Some(mine))
        .await
        .unwrap();
    engine
        .memory_propose(
            MemoryInput::new(scope.clone(), "SEALED-PENDING proposal")
                .with_subject("doc/pending")
                .with_acl(vec![]),
        )
        .await
        .unwrap();
    let auth = auth_state();
    let cfg = crate::server::GatewayConfig {
        publish_enabled: true,
        publish_tenant: Some("acme".into()),
        ..Default::default()
    };
    let app = crate::rest::routes::router_with_engine_and_auth(
        engine.clone(),
        Some(auth.clone()),
        None,
        None,
        &cfg,
    );
    Fx {
        engine,
        app,
        auth,
        open,
        mine,
        nobody,
    }
}

async fn http(
    app: &Router,
    method: &str,
    uri: &str,
    key: &str,
    principals: Option<&str>,
    body: Option<serde_json::Value>,
) -> (StatusCode, String) {
    let mut req = HttpRequest::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {key}"));
    if let Some(p) = principals {
        req = req.header("x-ecphoria-principals", p);
    }
    let req = match body {
        Some(b) => req
            .header("content-type", "application/json")
            .body(Body::from(b.to_string())),
        None => req.body(Body::empty()),
    }
    .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// What a caller must see of a response: markers it may read, and markers it must not.
fn check(who: &str, route: &str, body: &str, sees: &[&str], hidden: &[&str]) {
    for m in sees {
        assert!(body.contains(m), "{who} on {route}: expected {m}\n{body}");
    }
    for m in hidden {
        assert!(!body.contains(m), "{who} on {route} LEAKED {m}\n{body}");
    }
}

/// Every GET read path, for every kind of caller. `open` is a marker an anonymous caller must see
/// on the route (proof the route returns something at all); `mine` one only `user:a@x.fr` sees.
struct GetRoute {
    uri: String,
    open: Option<&'static str>,
    mine: Option<&'static str>,
}

fn get_routes(f: &Fx) -> Vec<GetRoute> {
    let r = |uri: &str, open, mine| GetRoute {
        uri: format!("/api/v1{uri}"),
        open,
        mine,
    };
    vec![
        r("/memories?limit=100", Some(OPEN), Some(MINE)),
        r("/memories/history?subject=doc/open", Some(OPEN), None),
        r("/memories/history?subject=doc/mine", None, Some(MINE)),
        r("/memories/edges", Some("OPENHUB"), Some("SEALEDHUB")),
        r("/memories/graph?entity=OPENHUB", Some("OPENLEAF"), None),
        r("/memories/graph?entity=SEALEDHUB", None, Some("SEALEDLEAF")),
        r(
            "/memories/graph/centrality",
            Some("OPENHUB"),
            Some("SEALEDHUB"),
        ),
        r(
            "/memories/graph/path?src=OPENHUB&dst=OPENLEAF",
            Some("OPENLEAF"),
            None,
        ),
        r(
            "/memories/graph/path?src=SEALEDHUB&dst=SEALEDLEAF",
            None,
            Some("\"reachable\":true"),
        ),
        r(
            "/memories/graph/communities",
            Some("OPENHUB"),
            Some("SEALEDHUB"),
        ),
        r("/memories/contradictions", None, None),
        r("/pending", None, None),
        r(&format!("/memories/{}", f.open), Some(OPEN), None),
        r(&format!("/memories/{}/history", f.open), Some(OPEN), None),
        r(
            &format!("/memories/{}/provenance", f.open),
            Some(OPEN),
            None,
        ),
        r(&format!("/memories/{}", f.mine), None, Some(MINE)),
        r(&format!("/memories/{}/history", f.mine), None, Some(MINE)),
        r(
            &format!("/memories/{}/provenance", f.mine),
            None,
            Some(MINE),
        ),
        r(&format!("/memories/{}", f.nobody), None, None),
        r(&format!("/memories/{}/history", f.nobody), None, None),
        r(&format!("/memories/{}/provenance", f.nobody), None, None),
        r("/public/memories", None, None),
    ]
}

#[tokio::test]
async fn rest_get_routes_filter_by_the_callers_view() {
    let f = fx().await;
    for route in get_routes(&f) {
        let uri = route.uri.as_str();
        // `/public/memories` is mounted outside /api/v1.
        let uri = &uri.replace("/api/v1/public/", "/public/");

        // No principals, any non-admin role: unrestricted rows only.
        for key in [READER, WRITER, SERVICE] {
            let (status, body) = http(&f.app, "GET", uri, key, None, None).await;
            assert!(
                status == StatusCode::OK || status == StatusCode::NOT_FOUND,
                "{key} {uri}: {status} {body}"
            );
            check(
                key,
                uri,
                &body,
                route.open.as_slice(),
                &[MINE, NOBODY, PENDING, A_ADDR, "SEALEDHUB", "SEALEDLEAF"]
                    .iter()
                    .copied()
                    // A route that echoes its own query (`?entity=SEALEDHUB`) names it legitimately.
                    .filter(|m| route.open.is_none_or(|o| !o.contains(m)) && !uri.contains(m))
                    .collect::<Vec<_>>(),
            );
        }

        // A service key asserting user:a sees a's rows, never `[]` rows, never the ACL itself.
        let (status, body) = http(&f.app, "GET", uri, SERVICE, Some(A), None).await;
        assert!(
            status == StatusCode::OK || status == StatusCode::NOT_FOUND,
            "service+a {uri}: {status}"
        );
        check(
            "service+a",
            uri,
            &body,
            route.open.as_slice(),
            &[NOBODY, PENDING, A_ADDR],
        );
        if let Some(m) = route.mine {
            check("service+a", uri, &body, &[m], &[]);
        }

        // An admin that asserts nobody is bound by it (an empty header means "nobody").
        let (_, body) = http(&f.app, "GET", uri, ADMIN, Some(""), None).await;
        check(
            "admin+empty",
            uri,
            &body,
            route.open.as_slice(),
            &[NOBODY, PENDING, A_ADDR],
        );
        if route.mine.is_some_and(|m| m == MINE) {
            check("admin+empty", uri, &body, &[], &[MINE]);
        }

        // An admin that asserts nothing sees everything (and can read the ACL).
        let (_, body) = http(&f.app, "GET", uri, ADMIN, None, None).await;
        check("admin", uri, &body, route.open.as_slice(), &[]);
        if let Some(m) = route.mine {
            check("admin", uri, &body, &[m], &[]);
        }

        // A role that may not assert principals is refused, not silently narrowed.
        // (The public publishing route is outside authentication and takes no principals.)
        if !uri.starts_with("/public/") {
            let (status, _) = http(&f.app, "GET", uri, READER, Some(A), None).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "reader+principals {uri}");
        }
    }
}

#[tokio::test]
async fn rest_graph_path_through_a_restricted_edge_is_unreachable_for_others() {
    let f = fx().await;
    let uri = "/api/v1/memories/graph/path?src=SEALEDHUB&dst=SEALEDLEAF";
    for (key, principals, reachable) in [
        (READER, None, false),
        (SERVICE, None, false),
        (SERVICE, Some(A), true),
        (ADMIN, Some(""), false),
        (ADMIN, None, true),
    ] {
        let (_, body) = http(&f.app, "GET", uri, key, principals, None).await;
        assert!(
            body.contains(&format!("\"reachable\":{reachable}")),
            "{key} {principals:?}: {body}"
        );
    }
}

#[tokio::test]
async fn rest_get_by_id_of_a_row_the_view_does_not_permit_is_404() {
    let f = fx().await;
    for id in [f.mine, f.nobody] {
        for suffix in ["", "/history", "/provenance"] {
            let uri = format!("/api/v1/memories/{id}{suffix}");
            let (status, body) = http(&f.app, "GET", &uri, READER, None, None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {body}");
            check("reader", &uri, &body, &[], &[MINE, NOBODY, A_ADDR]);
        }
    }
    // The same 404 for an id that does not exist: a caller cannot tell the two apart.
    let ghost = uuid::Uuid::new_v4();
    let (s1, b1) = http(
        &f.app,
        "GET",
        &format!("/api/v1/memories/{}", f.nobody),
        READER,
        None,
        None,
    )
    .await;
    let (s2, b2) = http(
        &f.app,
        "GET",
        &format!("/api/v1/memories/{ghost}"),
        READER,
        None,
        None,
    )
    .await;
    assert_eq!(s1, s2);
    // Identical but for the ids themselves and the per-request id.
    let normalise = |b: &str, id: uuid::Uuid| {
        let b = b.replace(&id.to_string(), "ID");
        match b.find("\"request_id\":\"") {
            Some(i) => {
                let start = i + "\"request_id\":\"".len();
                let end = start + b[start..].find('"').unwrap();
                format!("{}{}", &b[..start], &b[end..])
            }
            None => b,
        }
    };
    assert_eq!(normalise(&b1, f.nobody), normalise(&b2, ghost));
    // The row a's principals own is readable by them, and it carries no ACL back out unless the
    // caller bypasses: `acl` is the corpus manager's, not the reader's.
    let uri = format!("/api/v1/memories/{}", f.mine);
    let (status, body) = http(&f.app, "GET", &uri, SERVICE, Some(A), None).await;
    assert_eq!(status, StatusCode::OK);
    check("service+a", &uri, &body, &[MINE], &[A_ADDR]);
    let (_, body) = http(&f.app, "GET", &uri, ADMIN, None, None).await;
    check("admin", &uri, &body, &[MINE, A_ADDR], &[]);
}

#[tokio::test]
async fn rest_post_read_routes_filter_by_the_callers_view() {
    let f = fx().await;
    let search = serde_json::json!({"query": "lease quorum handoff", "k": 10});
    let shared = serde_json::json!({"query": "lease quorum handoff", "k": 10, "shared": true});
    let pack = serde_json::json!({"query": "lease quorum handoff", "k": 10});
    for (uri, body) in [
        ("/api/v1/memories/search", &search),
        ("/api/v1/memories/search", &shared),
        ("/api/v1/context-pack", &pack),
    ] {
        // A writer cannot assert principals: it sees the open row only.
        let (status, out) = http(&f.app, "POST", uri, WRITER, None, Some(body.clone())).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {out}");
        check("writer", uri, &out, &[OPEN], &[MINE, NOBODY, A_ADDR]);
        let (status, _) = http(&f.app, "POST", uri, WRITER, Some(A), Some(body.clone())).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "writer+principals {uri}");

        // An admin may assert principals in the header ...
        let (_, out) = http(&f.app, "POST", uri, ADMIN, Some(A), Some(body.clone())).await;
        check("admin+a", uri, &out, &[OPEN, MINE], &[NOBODY, A_ADDR]);
        // ... or in the body, which wins over the header.
        let mut with_body = body.clone();
        with_body["principals"] = serde_json::json!([]);
        let (_, out) = http(&f.app, "POST", uri, ADMIN, Some(A), Some(with_body)).await;
        check("admin+body[]", uri, &out, &[OPEN], &[MINE, NOBODY, A_ADDR]);
        // Nothing asserted: an admin bypasses.
        let (_, out) = http(&f.app, "POST", uri, ADMIN, None, Some(body.clone())).await;
        check("admin", uri, &out, &[OPEN, MINE, NOBODY], &[]);
    }
}

#[tokio::test]
async fn rest_sql_sees_unrestricted_rows_only_unless_admin() {
    let f = fx().await;
    for sql in [
        "SELECT content FROM memories",
        "SELECT subject FROM memories",
        "SELECT * FROM memory_edges",
        "SELECT content FROM memories WHERE content LIKE '%SEALED%'",
    ] {
        let body = serde_json::json!({ "sql": sql });
        for key in [WRITER, ADMIN] {
            let (status, out) = http(
                &f.app,
                "POST",
                "/api/v1/query",
                key,
                None,
                Some(body.clone()),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{key} {sql}: {out}");
            if key == WRITER {
                check(
                    "writer",
                    sql,
                    &out,
                    &[],
                    &[MINE, NOBODY, "doc/mine", "doc/nobody", "SEALEDHUB", A_ADDR],
                );
            } else {
                // Admin: everything, including the restricted rows.
                if sql.contains("content") && !sql.contains("LIKE") {
                    check("admin", sql, &out, &[OPEN, MINE, NOBODY], &[]);
                }
            }
        }
    }
    // The ACL registry is not a table anyone can read, admin included.
    for key in [WRITER, ADMIN] {
        for sql in [
            "SELECT * FROM memory_acl_sets",
            "SELECT * FROM main.memory_acl_sets",
            "SELECT acl_set FROM memories",
        ] {
            let (status, out) = http(
                &f.app,
                "POST",
                "/api/v1/query",
                key,
                None,
                Some(serde_json::json!({ "sql": sql })),
            )
            .await;
            check(key, sql, &out, &[], &[A_ADDR, NOBODY, MINE]);
            if sql.contains("memory_acl_sets") {
                assert_ne!(
                    status,
                    StatusCode::OK,
                    "{key}: {sql} must be refused: {out}"
                );
            }
        }
    }
}

#[tokio::test]
async fn rest_schema_memory_scopes_counts_only_permitted_rows() {
    let f = fx().await;
    let uri = "/api/v1/schema/memory-scopes";
    let count = |body: &str| -> u64 {
        let v: serde_json::Value = serde_json::from_str(body).unwrap();
        v["scopes"]
            .as_array()
            .map(|a| a.iter().map(|s| s["count"].as_u64().unwrap_or(0)).sum())
            .unwrap_or(0)
    };
    let (_, anon) = http(&f.app, "GET", uri, READER, None, None).await;
    let (_, a) = http(&f.app, "GET", uri, SERVICE, Some(A), None).await;
    let (_, all) = http(&f.app, "GET", uri, ADMIN, None, None).await;
    assert_eq!((count(&anon), count(&a), count(&all)), (1, 2, 3));
}

#[tokio::test]
async fn rest_writes_do_not_echo_rows_the_caller_cannot_read() {
    let f = fx().await;
    // A caller may correct or delete a row it cannot read, and learns nothing from the answer.
    let uri = format!("/api/v1/memories/{}", f.mine);
    // (PATCH is admin-only; an admin that asserts nobody is bound by it, so the echo is withheld.)
    let (status, body) = http(
        &f.app,
        "PATCH",
        &uri,
        ADMIN,
        Some(""),
        Some(serde_json::json!({"importance": 0.9})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    check("writer", &uri, &body, &[], &[MINE, A_ADDR, "lease"]);
    let (status, body) = http(
        &f.app,
        "POST",
        &format!("/api/v1/memories/{}/feedback", f.nobody),
        WRITER,
        None,
        Some(serde_json::json!({"verdict": "helpful"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    check("writer", "feedback", &body, &[], &[NOBODY, "lease"]);
    // Writing a near-duplicate of a restricted row does not hand the row back either.
    let (_, body) = http(
        &f.app,
        "POST",
        "/api/v1/memories",
        WRITER,
        None,
        Some(
            serde_json::json!({"content": "SEALED-A lease quorum handoff", "subject": "doc/mine"}),
        ),
    )
    .await;
    check("writer", "add", &body, &[], &[A_ADDR]);
}

#[tokio::test]
async fn rest_attachments_follow_their_memory() {
    let f = fx().await;
    let put = |m: Option<uuid::Uuid>, name: &'static str| {
        f.engine.attachment_put(
            "acme",
            m,
            "text/plain",
            Some(name.into()),
            bytes::Bytes::from_static(b"payload"),
        )
    };
    let open = put(Some(f.open), "open.txt").await.unwrap();
    let mine = put(Some(f.mine), "sealed-a.txt").await.unwrap();
    for (key, principals, sees_mine) in [
        (READER, None, false),
        (SERVICE, Some(A), true),
        (ADMIN, None, true),
    ] {
        let (_, body) = http(&f.app, "GET", "/api/v1/attachments", key, principals, None).await;
        check(key, "/attachments", &body, &["open.txt"], &[]);
        assert_eq!(body.contains("sealed-a.txt"), sees_mine, "{key}: {body}");
        let (s_open, _) = http(
            &f.app,
            "GET",
            &format!("/api/v1/attachments/{}", open.id),
            key,
            principals,
            None,
        )
        .await;
        assert_eq!(s_open, StatusCode::OK);
        let (s_mine, _) = http(
            &f.app,
            "GET",
            &format!("/api/v1/attachments/{}", mine.id),
            key,
            principals,
            None,
        )
        .await;
        assert_eq!(s_mine == StatusCode::OK, sees_mine, "{key} download");
    }
}

// ── MCP ─────────────────────────────────────────────────────────────────────────────────

async fn mcp(
    f: &Fx,
    key: &str,
    principals: Option<&str>,
    tool: &str,
    args: serde_json::Value,
) -> (StatusCode, String) {
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": tool, "arguments": args },
    });
    http(&f.app, "POST", "/mcp", key, principals, Some(body)).await
}

#[tokio::test]
async fn mcp_tools_filter_by_the_callers_view() {
    let f = fx().await;
    let cases: Vec<(&str, serde_json::Value, &[&str], &[&str])> = vec![
        (
            "search_memory",
            serde_json::json!({"query": "lease quorum handoff", "k": 10}),
            &[OPEN],
            &[MINE, NOBODY, A_ADDR],
        ),
        (
            "get_memories",
            serde_json::json!({"limit": 100}),
            &[OPEN],
            &[MINE, NOBODY, A_ADDR],
        ),
        (
            "memory_history",
            serde_json::json!({"id": f.mine.to_string()}),
            &[],
            &[MINE, A_ADDR],
        ),
        (
            "memory_provenance",
            serde_json::json!({"id": f.nobody.to_string()}),
            &[],
            &[NOBODY],
        ),
        (
            "graph_neighbors",
            serde_json::json!({"entity": "SEALEDHUB"}),
            &[],
            &["SEALEDLEAF"],
        ),
        (
            "graph_centrality",
            serde_json::json!({}),
            &["OPENHUB"],
            &["SEALEDHUB"],
        ),
        (
            "graph_path",
            serde_json::json!({"src": "SEALEDHUB", "dst": "SEALEDLEAF"}),
            // The tool's result is a JSON string inside the JSON-RPC envelope, hence the escape.
            &["reachable\\\":false"],
            &[],
        ),
        (
            "graph_communities",
            serde_json::json!({}),
            &["OPENHUB"],
            &["SEALEDHUB"],
        ),
        (
            "list_contradictions",
            serde_json::json!({}),
            &[],
            &[MINE, NOBODY],
        ),
        (
            "query",
            serde_json::json!({"sql": "SELECT content FROM memories"}),
            &[OPEN],
            &[MINE, NOBODY],
        ),
        (
            "query",
            serde_json::json!({"sql": "SELECT * FROM memory_acl_sets"}),
            &[],
            &[A_ADDR],
        ),
    ];
    for (tool, args, sees, hidden) in &cases {
        let (status, out) = mcp(&f, WRITER, None, tool, args.clone()).await;
        assert_eq!(status, StatusCode::OK, "{tool}: {out}");
        check("writer", tool, &out, sees, hidden);
    }
    // An admin asserting principals through the header, and through the tool's own argument.
    let (_, out) = mcp(
        &f,
        ADMIN,
        Some(A),
        "search_memory",
        serde_json::json!({"query": "lease quorum handoff", "k": 10}),
    )
    .await;
    check(
        "admin+a",
        "search_memory",
        &out,
        &[OPEN, MINE],
        &[NOBODY, A_ADDR],
    );
    let (_, out) = mcp(
        &f,
        ADMIN,
        None,
        "search_memory",
        serde_json::json!({"query": "lease quorum handoff", "k": 10, "principals": [A]}),
    )
    .await;
    check(
        "admin+arg",
        "search_memory",
        &out,
        &[OPEN, MINE],
        &[NOBODY, A_ADDR],
    );
    let (_, out) = mcp(
        &f,
        ADMIN,
        None,
        "search_memory",
        serde_json::json!({"query": "lease quorum handoff", "k": 10}),
    )
    .await;
    check("admin", "search_memory", &out, &[OPEN, MINE, NOBODY], &[]);
    // A writer asserting principals through the tool's argument is refused.
    let (_, out) = mcp(
        &f,
        WRITER,
        None,
        "search_memory",
        serde_json::json!({"query": "lease", "principals": [A]}),
    )
    .await;
    check(
        "writer+arg",
        "search_memory",
        &out,
        &["principals"],
        &[MINE, OPEN],
    );
}

// ── gRPC ────────────────────────────────────────────────────────────────────────────────

fn grpc<T>(msg: T, key: &str, principals: Option<&str>) -> tonic::Request<T> {
    let mut r = tonic::Request::new(msg);
    r.metadata_mut()
        .insert("authorization", format!("Bearer {key}").parse().unwrap());
    if let Some(p) = principals {
        r.metadata_mut()
            .insert("x-ecphoria-principals", p.parse().unwrap());
    }
    r
}

#[tokio::test]
async fn grpc_read_rpcs_filter_by_the_callers_view() {
    use crate::grpc::proto;
    use crate::grpc::proto::ecphoria_server::Ecphoria;
    let f = fx().await;
    let svc = crate::grpc::service::EcphoriaGrpcService::new(
        f.engine.clone(),
        Some(f.auth.clone()),
        None,
    );
    let dump = |v: &dyn std::fmt::Debug| format!("{v:?}");

    // Search + list: anonymous sees the open row; the service key asserting `a` sees a's too.
    for (key, principals, sees_mine) in [
        (READER, None, false),
        (SERVICE, None, false),
        (SERVICE, Some(A), true),
        (ADMIN, None, true),
    ] {
        let hits = svc
            .search_memory(grpc(
                proto::SearchMemoryRequest {
                    query: "lease quorum handoff".into(),
                    scope: None,
                    k: 10,
                },
                key,
                principals,
            ))
            .await
            .unwrap()
            .into_inner();
        let out = dump(&hits);
        check(key, "grpc search_memory", &out, &[OPEN], &[]);
        assert_eq!(out.contains(MINE), sees_mine, "{key}: {out}");
        assert_eq!(
            out.contains(NOBODY),
            key == ADMIN && principals.is_none(),
            "{key}: {out}"
        );
        if key != ADMIN {
            check(key, "grpc search_memory", &out, &[], &[A_ADDR]);
        }

        let list = svc
            .get_memories(grpc(
                proto::GetMemoriesRequest {
                    scope: None,
                    limit: 100,
                    offset: 0,
                    mem_type: None,
                    min_importance: None,
                    updated_after: None,
                    updated_before: None,
                    metadata_key: None,
                    metadata_value: None,
                },
                key,
                principals,
            ))
            .await
            .unwrap()
            .into_inner();
        let out = dump(&list);
        check(key, "grpc get_memories", &out, &[OPEN], &[]);
        assert_eq!(out.contains(MINE), sees_mine, "{key}: {out}");
        assert_eq!(
            out.contains(NOBODY),
            key == ADMIN && principals.is_none(),
            "{key}: {out}"
        );

        let q = svc
            .query(grpc(
                proto::QueryRequest {
                    sql: "SELECT content FROM memories".into(),
                },
                key,
                principals,
            ))
            .await
            .unwrap()
            .into_inner();
        let out = dump(&q);
        check(key, "grpc query", &out, &[OPEN], &[]);
        // SQL cannot assert principals: only an admin sees restricted rows.
        assert_eq!(out.contains(MINE), key == ADMIN, "{key}: {out}");

        let prov = svc
            .memory_provenance(grpc(
                proto::MemoryProvenanceRequest {
                    id: f.mine.to_string(),
                },
                key,
                principals,
            ))
            .await;
        assert_eq!(prov.is_ok(), sees_mine, "{key} provenance of a's row");
        if let Err(status) = prov {
            assert_eq!(status.code(), tonic::Code::NotFound);
        }
        let nobody = svc
            .memory_provenance(grpc(
                proto::MemoryProvenanceRequest {
                    id: f.nobody.to_string(),
                },
                key,
                principals,
            ))
            .await;
        assert_eq!(nobody.is_ok(), key == ADMIN && principals.is_none());

        let cent = svc
            .graph_centrality(grpc(
                proto::GraphAnalyticsRequest {
                    as_of: None,
                    limit: 0,
                },
                key,
                principals,
            ))
            .await
            .unwrap()
            .into_inner();
        let out = dump(&cent);
        check(key, "grpc graph_centrality", &out, &["OPENHUB"], &[]);
        assert_eq!(out.contains("SEALEDHUB"), sees_mine, "{key}: {out}");

        let scopes = svc
            .memory_scopes(grpc(proto::MemoryScopesRequest {}, key, principals))
            .await
            .unwrap()
            .into_inner();
        let total: f64 = scopes
            .items
            .iter()
            .filter_map(|s| s.fields.get("count"))
            .filter_map(|v| match v.kind {
                Some(prost_types::value::Kind::NumberValue(n)) => Some(n),
                _ => None,
            })
            .sum();
        let expected = match (key, principals) {
            (ADMIN, None) => 3.0,
            (_, Some(_)) => 2.0,
            _ => 1.0,
        };
        assert_eq!(total, expected, "{key} memory_scopes");
    }

    // A role that may not assert principals is refused outright.
    let err = svc
        .search_memory(grpc(
            proto::SearchMemoryRequest {
                query: "lease".into(),
                scope: None,
                k: 5,
            },
            READER,
            Some(A),
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
}

// ── PG-wire ─────────────────────────────────────────────────────────────────────────────

async fn pg_rows(port: u16, key: &str, sql: &str) -> String {
    let conn = format!("host=127.0.0.1 port={port} user=ecphoria password={key} dbname=ecphoria");
    let (client, connection) = tokio_postgres::connect(&conn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    match client.simple_query(sql).await {
        Ok(msgs) => msgs
            .iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => Some(
                    (0..r.len())
                        .map(|i| r.get(i).unwrap_or("").to_string())
                        .collect::<Vec<_>>()
                        .join("|"),
                ),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Err(e) => format!("ERROR: {e}"),
    }
}

#[tokio::test]
async fn pg_wire_sql_sees_unrestricted_rows_unless_admin() {
    let f = fx().await;
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let _handle = crate::pg_wire::handler::start_pg_wire(
        &format!("127.0.0.1:{port}"),
        f.engine.clone(),
        16,
        Some(f.auth.clone()),
        None,
        None,
        std::time::Duration::from_secs(10),
    )
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    for (key, sees_restricted) in [
        (READER, false),
        (WRITER, false),
        (SERVICE, false),
        (ADMIN, true),
    ] {
        let out = pg_rows(port, key, "SELECT content FROM memories").await;
        check(key, "pg memories", &out, &[OPEN], &[]);
        assert_eq!(out.contains(MINE), sees_restricted, "{key}: {out}");
        assert_eq!(out.contains(NOBODY), sees_restricted, "{key}: {out}");

        let out = pg_rows(port, key, "SELECT src FROM memory_edges").await;
        check(key, "pg edges", &out, &["OPENHUB"], &[]);
        assert_eq!(out.contains("SEALEDHUB"), sees_restricted, "{key}: {out}");

        let out = pg_rows(port, key, "SELECT * FROM memory_acl_sets").await;
        check(key, "pg acl sets", &out, &[], &[A_ADDR]);
        assert!(out.starts_with("ERROR") || out.is_empty(), "{key}: {out}");
    }
}

// ── CDC stream (`/memories/watch`) ──────────────────────────────────────────────────────

#[tokio::test]
async fn memory_watch_forwards_only_changes_the_view_permits() {
    use crate::auth::middleware::{AuthContext, Role};
    use crate::auth::principals::PrincipalsHeader;
    let f = fx().await;
    let change = |id: uuid::Uuid| ecphoria_core::engine::MemoryChange {
        id,
        tenant_id: "acme".into(),
        user_id: None,
        event: "upserted",
        subject: Some("doc/x".into()),
    };
    let ctx = |role| AuthContext {
        identity: "k".into(),
        role,
        agent_id: None,
        tenant_id: Some("acme".into()),
    };
    let none = PrincipalsHeader::default();
    let as_a = PrincipalsHeader(Some(A.into()));
    async fn visible_in(
        engine: &EcphoriaEngine,
        change: ecphoria_core::engine::MemoryChange,
        caller: Option<&AuthContext>,
        p: &PrincipalsHeader,
    ) -> bool {
        crate::rest::handlers::change_visible(engine, caller, p, &change).await
    }
    macro_rules! visible {
        ($caller:expr, $p:expr, $id:expr) => {
            visible_in(&f.engine, change($id), $caller, $p)
        };
    }
    let reader = ctx(Role::Reader);
    let service = ctx(Role::Service);
    let admin = ctx(Role::Admin);
    // Anonymous: only the open row's changes.
    assert!(visible!(Some(&reader), &none, f.open).await);
    assert!(!visible!(Some(&reader), &none, f.mine).await);
    assert!(!visible!(Some(&reader), &none, f.nobody).await);
    // A service key asserting `a`.
    assert!(visible!(Some(&service), &as_a, f.mine).await);
    assert!(!visible!(Some(&service), &as_a, f.nobody).await);
    // A change whose row cannot be found is dropped (fail closed), even for an asserting caller.
    assert!(!visible!(Some(&service), &as_a, uuid::Uuid::new_v4()).await);
    // Admin / dev mode see everything.
    assert!(visible!(Some(&admin), &none, f.nobody).await);
    assert!(visible!(None, &none, f.nobody).await);
    // A role that may not assert principals sees nothing rather than everything.
    assert!(!visible!(Some(&reader), &as_a, f.open).await);
}

// ── Shared-mode search (grants) over REST ────────────────────────────────────────────────

/// `shared: true` also searches the scopes of the users who granted the caller read access. A
/// grant shares a user's memories, not the rows they restricted: a restricted memory of a grantor
/// stays hidden through the REST route exactly as it does without `shared`.
#[tokio::test]
async fn shared_search_over_rest_never_surfaces_a_grantors_restricted_rows() {
    let f = fx().await;
    let grantor = MemoryScope {
        tenant_id: "acme".into(),
        user_id: Some("gor".into()),
        agent_id: None,
        session_id: None,
    };
    for (subject, text, acl) in [
        ("g/open", "GRANTOR-OPEN pelican rota", None),
        (
            "g/mine",
            "GRANTOR-SEALED-A pelican rota",
            Some(vec![A.to_string()]),
        ),
        (
            "g/nobody",
            "GRANTOR-SEALED-NOBODY pelican rota",
            Some(vec![]),
        ),
    ] {
        let mut input = MemoryInput::new(grantor.clone(), text).with_subject(subject);
        if let Some(a) = acl {
            input = input.with_acl(a);
        }
        f.engine.memory_add(input).await.unwrap();
    }
    f.engine.grant_share("acme", "gee", "gor").await.unwrap();

    let body = |principals: Option<serde_json::Value>, shared: bool| {
        let mut b = serde_json::json!({
            "query": "pelican rota", "user_id": "gee", "shared": shared, "k": 10
        });
        if let Some(p) = principals {
            b["principals"] = p;
        }
        b
    };
    let search = |key: &'static str, b: serde_json::Value| {
        let app = f.app.clone();
        async move { http(&app, "POST", "/api/v1/memories/search", key, None, Some(b)).await }
    };

    // Without `shared` the grantor's rows are not even candidates.
    let (s, out) = search(WRITER, body(None, false)).await;
    assert_eq!(s, StatusCode::OK, "{out}");
    check("writer, not shared", "search", &out, &[], &["GRANTOR-"]);

    // Shared, a caller with no principals: the open row only.
    for key in [WRITER] {
        let (s, out) = search(key, body(None, true)).await;
        assert_eq!(s, StatusCode::OK, "{key}: {out}");
        check(
            "shared, no principals",
            "search",
            &out,
            &["GRANTOR-OPEN"],
            &["GRANTOR-SEALED-A", "GRANTOR-SEALED-NOBODY", A_ADDR],
        );
    }
    // Shared, an admin key asserting `a`: the grantor's row restricted to `a` appears, the `[]`
    // one and the ACL itself never do.
    let (s, out) = search(ADMIN, body(Some(serde_json::json!([A])), true)).await;
    assert_eq!(s, StatusCode::OK, "{out}");
    check(
        "shared, admin as a",
        "search",
        &out,
        &["GRANTOR-OPEN", "GRANTOR-SEALED-A"],
        &["GRANTOR-SEALED-NOBODY", A_ADDR],
    );
    // Shared, an admin key asserting someone else, and asserting nobody.
    for p in [serde_json::json!(["user:b@x.fr"]), serde_json::json!([])] {
        let (_, out) = search(ADMIN, body(Some(p), true)).await;
        check(
            "shared, admin as b",
            "search",
            &out,
            &["GRANTOR-OPEN"],
            &["GRANTOR-SEALED-A", "GRANTOR-SEALED-NOBODY", A_ADDR],
        );
    }
    // A writer that tries to assert principals to widen a shared search is refused.
    let (s, _) = search(WRITER, body(Some(serde_json::json!([A])), true)).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}
