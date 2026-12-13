//! The documents REST API (contract C3) through the real router with real keys: every route by
//! every role, the leak matrix for search and read, idempotence, in-place ACL changes, expiry,
//! prune, limits, per-document errors, paths with LIKE metacharacters, accents end to end.

#![cfg(test)]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request as HttpRequest, StatusCode};
use axum::Router;
use ecphoria_core::EcphoriaEngine;
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::auth::middleware::AuthState;

const ADMIN: &str = "kadmin";
const SERVICE: &str = "ksvc";
const READER: &str = "krd";
const WRITER: &str = "kwr";
const AGENT: &str = "kag";
const A: &str = "user:a@x.fr";
const B: &str = "user:b@x.fr";

struct Fx {
    app: Router,
    engine: Arc<EcphoriaEngine>,
}

async fn fx() -> Fx {
    fx_with(|_| {}).await
}

async fn fx_with(tweak: impl FnOnce(&mut ecphoria_core::CoreConfig)) -> Fx {
    let mut c = ecphoria_core::CoreConfig::in_memory();
    tweak(&mut c);
    c.memory.episodic.db_path = ":memory:".into();
    c.memory.state.db_path = ":memory:".into();
    c.memory.cognition.db_path = ":memory:".into();
    c.runtime.db_path = ":memory:".into();
    let engine = Arc::new(EcphoriaEngine::new(c).await.unwrap());
    let auth = AuthState::new(
        vec![
            format!("{ADMIN}@acme:admin"),
            format!("{SERVICE}@acme:service"),
            format!("{READER}@acme:reader"),
            format!("{WRITER}@acme:writer"),
            format!("{AGENT}@acme:agent"),
        ],
        None,
        0,
    );
    let app = crate::rest::routes::router_with_engine_and_auth(
        engine.clone(),
        Some(auth),
        None,
        None,
        &crate::server::GatewayConfig::default(),
    );
    Fx { app, engine }
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    key: &str,
    header_principals: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = HttpRequest::builder().method(method).uri(uri);
    if !key.is_empty() {
        req = req.header("authorization", format!("Bearer {key}"));
    }
    if let Some(p) = header_principals {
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
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 26)
        .await
        .unwrap();
    let v = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, v)
}

async fn post(app: &Router, route: &str, key: &str, body: Value) -> (StatusCode, Value) {
    call(
        app,
        "POST",
        &format!("/api/v1/documents{route}"),
        key,
        None,
        Some(body),
    )
    .await
}

fn doc(path: &str, content: &str, acl: Value) -> Value {
    json!({"path": path, "content": content, "acl": acl,
           "facets": {"source": "confluence", "container": "ENG", "title": format!("T {path}"),
                      "url": format!("https://wiki/{path}"), "lang": "en",
                      "modified_at": "2026-11-30T10:00:00Z"}})
}

async fn batch(app: &Router, docs: Vec<Value>) -> Value {
    let (s, b) = post(
        app,
        "/batch",
        WRITER,
        json!({"project": "kb", "documents": docs}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
    b
}

async fn search(app: &Router, key: &str, principals: Option<Value>, q: &str) -> Vec<String> {
    let mut body = json!({"project": "kb", "query": q, "k": 20});
    if let Some(p) = principals {
        body["principals"] = p;
    }
    let (s, b) = post(app, "/search", key, body).await;
    assert_eq!(s, StatusCode::OK, "{b}");
    let mut paths: Vec<String> = b["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["path"].as_str().unwrap().to_string())
        .collect();
    paths.sort();
    paths.dedup();
    paths
}

const MD: &str = "# Runbook\n\nzebra quorum lease.\n\n## Failover\n\nPromote the standby.\n";

#[tokio::test]
async fn bodies_are_bare_and_errors_use_the_envelope() {
    let f = fx().await;
    let b = batch(&f.app, vec![doc("c/1", MD, Value::Null)]).await;
    assert!(b.get("data").is_none());
    assert_eq!(b["results"][0]["path"], "c/1");
    assert_eq!(b["results"][0]["chunks"], 2);
    assert_eq!(b["errors"], json!([]));
    let (s, e) = post(&f.app, "/search", SERVICE, json!({"project": "kb"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(e["error"]["code"], "VALIDATION_FAILED");
    assert!(e["error"]["request_id"]
        .as_str()
        .is_some_and(|r| !r.is_empty()));
    // Everything wrong is listed at once.
    let (s, e) = post(&f.app, "/search", SERVICE, json!({"k": 0})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let m = e["error"]["message"].as_str().unwrap();
    assert!(
        m.contains("project") && m.contains("query") && m.contains("k must"),
        "{m}"
    );
    // A body that is not JSON of the right shape is also in the envelope.
    let (s, e) = post(
        &f.app,
        "/expire",
        WRITER,
        json!({"project": "kb", "paths": "nope"}),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(e["error"]["code"], "VALIDATION_FAILED");
    // 404 on read is the envelope too.
    let (s, e) = post(
        &f.app,
        "/read",
        SERVICE,
        json!({"project": "kb", "path": "nope"}),
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(e["error"]["code"], "NOT_FOUND");
}

/// Every route by every role: who is refused with 403 and who gets through.
#[tokio::test]
async fn every_route_by_every_role() {
    let f = fx().await;
    batch(&f.app, vec![doc("c/1", MD, Value::Null)]).await;
    let routes: Vec<(&str, &str, Value, Vec<&str>)> = vec![
        (
            "POST",
            "/batch",
            json!({"project": "kb", "documents": []}),
            vec![WRITER, ADMIN],
        ),
        (
            "POST",
            "/acl",
            json!({"project": "kb", "updates": []}),
            vec![WRITER, ADMIN],
        ),
        (
            "POST",
            "/expire",
            json!({"project": "kb", "paths": []}),
            vec![WRITER, ADMIN],
        ),
        (
            "POST",
            "/prune",
            json!({"project": "kb", "keep_paths": ["c/1"], "path_prefix": "zzz/"}),
            vec![WRITER, ADMIN],
        ),
        (
            "POST",
            "/search",
            json!({"project": "kb", "query": "zebra"}),
            vec![READER, SERVICE, ADMIN],
        ),
        (
            "POST",
            "/read",
            json!({"project": "kb", "path": "c/1"}),
            vec![READER, SERVICE, ADMIN],
        ),
        (
            "GET",
            "/stats?project=kb",
            Value::Null,
            vec![READER, SERVICE, WRITER, ADMIN],
        ),
    ];
    for (method, route, body, allowed) in routes {
        let uri = format!("/api/v1/documents{route}");
        for key in [ADMIN, SERVICE, READER, WRITER, AGENT] {
            let b = (method == "POST").then(|| body.clone());
            let (s, v) = call(&f.app, method, &uri, key, None, b).await;
            if allowed.contains(&key) {
                assert!(
                    s == StatusCode::OK || (route == "/read" && s == StatusCode::NOT_FOUND),
                    "{method} {route} as {key}: {s} {v}"
                );
            } else {
                assert_eq!(s, StatusCode::FORBIDDEN, "{method} {route} as {key}: {v}");
            }
        }
        let b = (method == "POST").then(|| body.clone());
        let (s, _) = call(&f.app, method, &uri, "", None, b).await;
        assert_eq!(
            s,
            StatusCode::UNAUTHORIZED,
            "{method} {route} without a key"
        );
    }
}

#[tokio::test]
async fn the_same_batch_twice_is_all_confirmed() {
    let f = fx().await;
    let docs = || vec![doc("c/1", MD, json!([A])), doc("c/2", MD, Value::Null)];
    let first = batch(&f.app, docs()).await;
    assert_eq!(first["results"][0]["inserted"], 2);
    let second = batch(&f.app, docs()).await;
    for r in second["results"].as_array().unwrap() {
        assert_eq!(
            (
                r["inserted"].as_u64(),
                r["superseded"].as_u64(),
                r["confirmed"].as_u64(),
                r["removed"].as_u64()
            ),
            (Some(0), Some(0), Some(2), Some(0))
        );
        assert_eq!(r["updated"], 0, "nothing was written");
    }
}

#[tokio::test]
async fn an_acl_change_without_content_change_is_in_place_and_effective_at_once() {
    let f = fx().await;
    batch(&f.app, vec![doc("c/1", MD, json!([A]))]).await;
    assert_eq!(
        search(&f.app, SERVICE, Some(json!([A])), "zebra").await,
        vec!["c/1"]
    );
    assert!(search(&f.app, SERVICE, Some(json!([B])), "zebra")
        .await
        .is_empty());

    // Re-send the same text with another audience: confirmed, updated in place.
    let again = batch(&f.app, vec![doc("c/1", MD, json!([B]))]).await;
    let r = &again["results"][0];
    assert_eq!(
        (
            r["confirmed"].as_u64(),
            r["inserted"].as_u64(),
            r["superseded"].as_u64()
        ),
        (Some(2), Some(0), Some(0))
    );
    assert_eq!(r["updated"], 2);
    assert!(search(&f.app, SERVICE, Some(json!([A])), "zebra")
        .await
        .is_empty());
    assert_eq!(
        search(&f.app, SERVICE, Some(json!([B])), "zebra").await,
        vec!["c/1"]
    );

    // The permissions-only route: a grant, then a revoke to `[]`, then null.
    let (s, b) = post(
        &f.app,
        "/acl",
        WRITER,
        json!({"project": "kb", "updates": [
            {"path": "c/1", "acl": [A, "org:all"]}, {"path": "ghost", "acl": null}]}),
    )
    .await;
    assert_eq!(
        (s, &b),
        (
            StatusCode::OK,
            &json!({"updated": 2, "unknown_paths": ["ghost"]})
        )
    );
    assert_eq!(
        search(&f.app, SERVICE, Some(json!(["org:all"])), "zebra").await,
        vec!["c/1"]
    );
    assert!(search(&f.app, SERVICE, Some(json!([B])), "zebra")
        .await
        .is_empty());
    post(
        &f.app,
        "/acl",
        WRITER,
        json!({"project": "kb", "updates": [{"path": "c/1", "acl": []}]}),
    )
    .await;
    assert!(
        search(&f.app, SERVICE, Some(json!([A, B, "org:all"])), "zebra")
            .await
            .is_empty()
    );
    assert!(search(&f.app, SERVICE, None, "zebra").await.is_empty());
    post(
        &f.app,
        "/acl",
        WRITER,
        json!({"project": "kb", "updates": [{"path": "c/1", "acl": null}]}),
    )
    .await;
    assert_eq!(search(&f.app, SERVICE, None, "zebra").await, vec!["c/1"]);
    // acl is required in an update, and the whole request lists its problems.
    let (s, e) = post(
        &f.app,
        "/acl",
        WRITER,
        json!({"project": "kb", "updates": [{"path": "c/1"}, {"acl": null}, {"path": "x", "acl": [1]}]}),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let m = e["error"]["message"].as_str().unwrap();
    assert!(
        m.contains("updates[0].acl")
            && m.contains("updates[1].path")
            && m.contains("updates[2].acl"),
        "{m}"
    );
}

#[tokio::test]
async fn expire_and_prune_with_a_prefix() {
    let f = fx().await;
    batch(
        &f.app,
        vec![
            doc("confluence/h/ENG/1", MD, Value::Null),
            doc("confluence/h/ENG/2", MD, Value::Null),
            doc("confluence/h/OPS/1", MD, Value::Null),
        ],
    )
    .await;
    let (s, b) = post(
        &f.app,
        "/expire",
        WRITER,
        json!({"project": "kb", "paths": ["confluence/h/OPS/1", "nope"]}),
    )
    .await;
    assert_eq!((s, &b), (StatusCode::OK, &json!({"expired": 2})));
    assert_eq!(search(&f.app, SERVICE, None, "zebra").await.len(), 2);

    // Neither a prefix nor whole_project: refused. Empty keep list: refused.
    let (s, e) = post(
        &f.app,
        "/prune",
        WRITER,
        json!({"project": "kb", "keep_paths": ["confluence/h/ENG/1"]}),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{e}");
    let (s, _) = post(
        &f.app,
        "/prune",
        WRITER,
        json!({"project": "kb", "keep_paths": [], "path_prefix": "confluence/h/ENG/"}),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert_eq!(
        search(&f.app, SERVICE, None, "zebra").await.len(),
        2,
        "nothing was pruned"
    );

    // A prefix: only ENG candidates.
    batch(&f.app, vec![doc("confluence/h/OPS/9", MD, Value::Null)]).await;
    let (s, b) = post(
        &f.app,
        "/prune",
        WRITER,
        json!({"project": "kb", "keep_paths": ["confluence/h/ENG/1"], "path_prefix": "confluence/h/ENG/"}),
    )
    .await;
    assert_eq!((s, b["expired"].clone()), (StatusCode::OK, json!(2)));
    assert_eq!(
        search(&f.app, SERVICE, None, "zebra").await,
        vec!["confluence/h/ENG/1", "confluence/h/OPS/9"]
    );
    // Whole project, stated.
    let (s, b) = post(
        &f.app,
        "/prune",
        WRITER,
        json!({"project": "kb", "keep_paths": ["confluence/h/ENG/1"], "whole_project": true}),
    )
    .await;
    assert_eq!((s, b["expired"].clone()), (StatusCode::OK, json!(2)));
    assert_eq!(
        search(&f.app, SERVICE, None, "zebra").await,
        vec!["confluence/h/ENG/1"]
    );
}

/// The leak matrix for search and read through REST: unrestricted / allowed / denied / `[]` /
/// no principals / a role that may not assert principals.
#[tokio::test]
async fn the_leak_matrix_over_rest() {
    let f = fx().await;
    batch(
        &f.app,
        vec![
            doc("open", "# T\n\nokapi OPEN-BODY\n", Value::Null),
            doc("mine", "# T\n\nokapi MINE-BODY\n", json!([A])),
            doc("nobody", "# T\n\nokapi NOBODY-BODY\n", json!([])),
        ],
    )
    .await;
    let cases: Vec<(&str, &str, Option<Value>, Vec<&str>)> = vec![
        ("service, no principals", SERVICE, None, vec!["open"]),
        (
            "service, a",
            SERVICE,
            Some(json!([A])),
            vec!["mine", "open"],
        ),
        ("service, b", SERVICE, Some(json!([B])), vec!["open"]),
        ("service, []", SERVICE, Some(json!([])), vec!["open"]),
        (
            "service, org:all",
            SERVICE,
            Some(json!(["org:all"])),
            vec!["open"],
        ),
        (
            "admin, no principals",
            ADMIN,
            None,
            vec!["mine", "nobody", "open"],
        ),
        ("admin, []", ADMIN, Some(json!([])), vec!["open"]),
        ("admin, a", ADMIN, Some(json!([A])), vec!["mine", "open"]),
    ];
    for (who, key, principals, want) in cases {
        assert_eq!(
            search(&f.app, key, principals.clone(), "okapi").await,
            want,
            "search {who}"
        );
        for p in ["open", "mine", "nobody"] {
            let mut body = json!({"project": "kb", "path": p});
            if let Some(pr) = &principals {
                body["principals"] = pr.clone();
            }
            let (s, b) = post(&f.app, "/read", key, body).await;
            let expected = if want.contains(&p) {
                StatusCode::OK
            } else {
                StatusCode::NOT_FOUND
            };
            assert_eq!(s, expected, "read {p} as {who}: {b}");
            if s == StatusCode::OK {
                assert!(
                    !b.to_string().contains("a@x.fr"),
                    "the ACL is never returned: {b}"
                );
            }
        }
    }
    // The header carries principals too.
    let (s, b) = call(
        &f.app,
        "POST",
        "/api/v1/documents/search",
        SERVICE,
        Some(A),
        Some(json!({"project": "kb", "query": "okapi"})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["hits"].as_array().unwrap().len(), 2);
    // A hit never echoes the audience.
    assert!(!b.to_string().contains("a@x.fr"));
    // A role that may not assert principals is refused — on the body and on the header — before it
    // can see anything.
    for key in [WRITER, READER, AGENT] {
        let (s, _) = post(
            &f.app,
            "/search",
            key,
            json!({"project": "kb", "query": "okapi", "principals": [A]}),
        )
        .await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{key}");
        let (s, _) = call(
            &f.app,
            "POST",
            "/api/v1/documents/read",
            key,
            Some(A),
            Some(json!({"project": "kb", "path": "mine"})),
        )
        .await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{key}");
    }
}

/// The least privileged key that can use the index: it reads the unrestricted documents, and a
/// restricted one does not exist for it, whether it searches or names the path.
#[tokio::test]
async fn a_reader_key_searches_and_reads_unrestricted_documents_only() {
    let f = fx().await;
    batch(
        &f.app,
        vec![
            doc("open", "# T\n\nokapi for all\n", Value::Null),
            doc("mine", "# T\n\nokapi for one\n", json!([A])),
            doc("none", "# T\n\nokapi for nobody\n", json!([])),
        ],
    )
    .await;
    assert_eq!(search(&f.app, READER, None, "okapi").await, vec!["open"]);
    for (path, expected) in [
        ("open", StatusCode::OK),
        ("mine", StatusCode::NOT_FOUND),
        ("none", StatusCode::NOT_FOUND),
        ("no-such-document", StatusCode::NOT_FOUND),
    ] {
        let body = json!({"project": "kb", "path": path});
        let (s, b) = post(&f.app, "/read", READER, body).await;
        assert_eq!(s, expected, "{path}: {b}");
    }
}

#[tokio::test]
async fn read_returns_the_document_and_honours_section_and_filters() {
    let f = fx().await;
    batch(&f.app, vec![doc("c/1", MD, Value::Null)]).await;
    let (s, b) = post(
        &f.app,
        "/read",
        SERVICE,
        json!({"project": "kb", "path": "c/1"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["path"], "c/1");
    assert_eq!(b["title"], "T c/1");
    assert_eq!(b["url"], "https://wiki/c/1");
    assert_eq!(b["sections"], json!(["Runbook", "Runbook > Failover"]));
    let md = b["markdown"].as_str().unwrap();
    assert_eq!(md.matches("# Runbook").count(), 1);
    assert!(md.contains("Promote the standby."));
    let (_, b) = post(
        &f.app,
        "/read",
        SERVICE,
        json!({"project": "kb", "path": "c/1", "section": "Runbook > Failover"}),
    )
    .await;
    assert!(
        b["markdown"].as_str().unwrap().contains("Promote")
            && !b["markdown"].as_str().unwrap().contains("zebra")
    );
    for filters in [
        json!({"containers": ["OPS"]}),
        json!({"sources": ["sharepoint"]}),
        json!({"path_prefix": "x/"}),
    ] {
        let (s, _) = post(
            &f.app,
            "/read",
            SERVICE,
            json!({"project": "kb", "path": "c/1", "filters": filters}),
        )
        .await;
        assert_eq!(s, StatusCode::NOT_FOUND, "{filters}");
    }
    let (s, _) = post(
        &f.app,
        "/read",
        SERVICE,
        json!({"project": "kb", "path": "c/1",
        "filters": {"containers": ["ENG"], "sources": ["confluence"], "path_prefix": "c/"}}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let (s, _) = post(
        &f.app,
        "/read",
        SERVICE,
        json!({"project": "other", "path": "c/1"}),
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn one_bad_document_does_not_fail_the_batch() {
    let f = fx().await;
    let b = batch(
        &f.app,
        vec![
            doc("ok/1", MD, Value::Null),
            doc("bad#1", MD, Value::Null),
            json!({"path": "empty/1", "content": "  "}),
            json!({"path": "badacl/1", "content": MD, "acl": "everyone"}),
            json!({"path": "badfacet/1", "content": MD, "facets": {"modified_at": "yesterday"}}),
            doc("ok/1", MD, Value::Null),
        ],
    )
    .await;
    assert_eq!(b["results"].as_array().unwrap().len(), 1);
    let errs: Vec<(&str, bool)> = b["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["path"].as_str().unwrap(),
                !e["error"].as_str().unwrap().is_empty(),
            )
        })
        .collect();
    assert_eq!(errs.len(), 5, "{b}");
    for p in ["bad#1", "empty/1", "badacl/1", "badfacet/1", "ok/1"] {
        assert!(errs.iter().any(|(e, _)| *e == p), "{p} in {errs:?}");
    }
    assert_eq!(search(&f.app, SERVICE, None, "zebra").await, vec!["ok/1"]);
}

#[tokio::test]
async fn batch_limits() {
    let f = fx().await;
    let many: Vec<Value> = (0..501)
        .map(|i| doc(&format!("d/{i}"), "# T\n\nx\n", Value::Null))
        .collect();
    let (s, e) = post(
        &f.app,
        "/batch",
        WRITER,
        json!({"project": "kb", "documents": many}),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert_eq!(e["error"]["code"], "TOO_MANY_DOCUMENTS");
    assert_eq!(section_count(&f, "kb").await, 0);

    // The pipeline's cap — 200 documents, ~8 MB — goes through the body limit.
    let body_text = format!(
        "# Big\n\n{}\n",
        "lorem ipsum dolor sit amet. ".repeat(1_400)
    );
    let docs: Vec<Value> = (0..200)
        .map(|i| doc(&format!("big/{i:03}"), &body_text, Value::Null))
        .collect();
    let payload = json!({"project": "kb", "documents": docs});
    assert!(
        payload.to_string().len() > 7_500_000,
        "{}",
        payload.to_string().len()
    );
    let (s, b) = post(&f.app, "/batch", WRITER, payload).await;
    assert_eq!(
        s,
        StatusCode::OK,
        "{}",
        &b.to_string()[..200.min(b.to_string().len())]
    );
    assert_eq!(b["results"].as_array().unwrap().len(), 200);
    assert_eq!(b["errors"], json!([]));
    let (_, st) = call(
        &f.app,
        "GET",
        "/api/v1/documents/stats?project=kb",
        READER,
        None,
        None,
    )
    .await;
    assert_eq!(st["documents"], 200);
}

#[tokio::test]
async fn paths_with_like_metacharacters_stay_apart() {
    let f = fx().await;
    batch(
        &f.app,
        vec![
            doc("a_b/1", "# T\n\nunderscore body\n", Value::Null),
            doc("axb/1", "# T\n\nneighbour body\n", Value::Null),
            doc("p%/1", "# T\n\npercent body\n", Value::Null),
            doc("pzz/1", "# T\n\nother body\n", Value::Null),
        ],
    )
    .await;
    let (s, b) = post(
        &f.app,
        "/expire",
        WRITER,
        json!({"project": "kb", "paths": ["a_b/1", "p%/1"]}),
    )
    .await;
    assert_eq!((s, b["expired"].clone()), (StatusCode::OK, json!(2)));
    assert_eq!(
        search(&f.app, SERVICE, None, "body").await,
        vec!["axb/1", "pzz/1"]
    );
    let (s, b) = post(
        &f.app,
        "/acl",
        WRITER,
        json!({"project": "kb", "updates": [{"path": "a_b/1", "acl": null}]}),
    )
    .await;
    assert_eq!(
        (s, b["unknown_paths"].clone()),
        (StatusCode::OK, json!(["a_b/1"]))
    );
}

#[tokio::test]
async fn a_french_document_is_found_by_a_french_query_and_read_back_intact() {
    let f = fx().await;
    let md =
        "# Réplication à chaud\n\nLe basculement évite l'interruption de service, même à l'été.\n";
    let mut d = doc("fr/1", md, Value::Null);
    d["facets"]["lang"] = json!("fr");
    d["facets"]["title"] = json!("Réplication — procédure");
    batch(&f.app, vec![d]).await;
    let (s, b) = post(
        &f.app,
        "/search",
        SERVICE,
        json!({"project": "kb", "query": "basculement interruption", "filters": {"langs": ["fr"]}}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let h = &b["hits"][0];
    assert_eq!(h["path"], "fr/1");
    assert_eq!(h["section"], "Réplication à chaud");
    assert_eq!(h["title"], "Réplication — procédure");
    assert!(h["excerpt"]
        .as_str()
        .unwrap()
        .contains("l'interruption de service, même à l'été"));
    let (_, b) = post(
        &f.app,
        "/read",
        SERVICE,
        json!({"project": "kb", "path": "fr/1"}),
    )
    .await;
    assert!(b["markdown"]
        .as_str()
        .unwrap()
        .contains("# Réplication à chaud"));
    assert_eq!(b["title"], "Réplication — procédure");
}

#[tokio::test]
async fn search_caps_k_filters_and_reports_the_mode() {
    let f = fx().await;
    let docs: Vec<Value> = (0..30)
        .map(|i| {
            let mut d = doc(&format!("d/{i:02}"), "# T\n\nmarmot burrow\n", Value::Null);
            if i % 10 == 0 {
                d["facets"]["labels"] = json!(["rare"]);
            }
            d
        })
        .collect();
    batch(&f.app, docs).await;
    let (_, b) = post(
        &f.app,
        "/search",
        SERVICE,
        json!({"project": "kb", "query": "marmot", "k": 500}),
    )
    .await;
    assert_eq!(b["hits"].as_array().unwrap().len(), 20, "k is capped at 20");
    assert_eq!(b["mode"], "lexical");
    let h = &b["hits"][0];
    for key in [
        "path",
        "section",
        "ordinal",
        "excerpt",
        "score",
        "title",
        "url",
        "source",
        "container",
        "modified_at",
    ] {
        assert!(h.get(key).is_some(), "{key} in {h}");
    }
    assert_eq!(h["modified_at"], "2026-11-30T10:00:00Z");
    let (_, b) = post(&f.app, "/search", SERVICE, json!({"project": "kb", "query": "marmot", "k": 5,
        "filters": {"labels": ["rare"], "modified_after": "2026-11-01T00:00:00Z", "path_prefix": "d/"}})).await;
    assert_eq!(b["hits"].as_array().unwrap().len(), 3);
    let (_, b) = post(
        &f.app,
        "/search",
        SERVICE,
        json!({"project": "kb", "query": "marmot",
        "filters": {"modified_before": "2026-11-01T00:00:00Z"}}),
    )
    .await;
    assert_eq!(b["hits"], json!([]));
}

#[tokio::test]
async fn stats_report_documents_restrictions_and_facets() {
    let f = fx().await;
    batch(
        &f.app,
        vec![doc("c/1", MD, json!([A])), doc("c/2", MD, Value::Null)],
    )
    .await;
    // Writer, service and admin count everything; a reader asserts no principals and counts only
    // the unrestricted document (it must not learn that a restricted one exists).
    for (key, expected, docs_by) in [
        (
            READER,
            (json!(1), json!(2), json!(0)),
            json!({"confluence": 1}),
        ),
        (
            SERVICE,
            (json!(2), json!(4), json!(1)),
            json!({"confluence": 2}),
        ),
        (
            WRITER,
            (json!(2), json!(4), json!(1)),
            json!({"confluence": 2}),
        ),
        (
            ADMIN,
            (json!(2), json!(4), json!(1)),
            json!({"confluence": 2}),
        ),
    ] {
        let (s, b) = call(
            &f.app,
            "GET",
            "/api/v1/documents/stats?project=kb",
            key,
            None,
            None,
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(
            (
                b["documents"].clone(),
                b["sections"].clone(),
                b["restricted"].clone()
            ),
            expected
        );
        assert_eq!(b["by_source"], docs_by);
        assert_eq!(
            b["by_container"],
            json!({"ENG": docs_by["confluence"].clone()})
        );
        assert!(b["last_ingest_at"].is_string());
    }
    let (s, _) = call(&f.app, "GET", "/api/v1/documents/stats", READER, None, None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let (_, b) = call(
        &f.app,
        "GET",
        "/api/v1/documents/stats?project=none",
        READER,
        None,
        None,
    )
    .await;
    assert_eq!(
        (b["documents"].clone(), b["last_ingest_at"].clone()),
        (json!(0), Value::Null)
    );
}

#[tokio::test]
async fn the_legacy_single_document_route_still_works() {
    let f = fx().await;
    let (s, b) = call(
        &f.app,
        "POST",
        "/api/v1/documents",
        WRITER,
        None,
        Some(json!({"path": "docs/a.md", "content": MD, "project": "kb"})),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
    assert_eq!(b["inserted"], 2);
    // Prune keeps its route but now names its intent.
    let (s, _) = call(
        &f.app,
        "POST",
        "/api/v1/documents/prune",
        WRITER,
        None,
        Some(json!({"project": "kb", "keep_paths": ["docs/a.md"]})),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, b) = call(
        &f.app,
        "POST",
        "/api/v1/documents/prune",
        WRITER,
        None,
        Some(json!({"project": "kb", "keep_paths": ["docs/a.md"], "whole_project": true})),
    )
    .await;
    assert_eq!((s, b["expired"].clone()), (StatusCode::OK, json!(0)));
}

/// Sections the project holds, counted as an admin (the whole tenant, restricted included).
async fn section_count(f: &Fx, project: &str) -> Value {
    let (s, b) = call(
        &f.app,
        "GET",
        &format!("/api/v1/documents/stats?project={project}"),
        ADMIN,
        None,
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
    b["sections"].clone()
}

async fn legacy(f: &Fx, key: &str, body: Value) -> (StatusCode, Value) {
    call(&f.app, "POST", "/api/v1/documents", key, None, Some(body)).await
}

#[tokio::test]
async fn the_legacy_single_document_route_needs_a_writer_role() {
    let f = fx().await;
    let body = json!({"path": "docs/a.md", "content": MD, "project": "kb"});
    for key in [READER, SERVICE, AGENT] {
        let (s, b) = legacy(&f, key, body.clone()).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{key}: {b}");
        // reader and service are refused by the middleware (writes), the agent by the handler.
        if key == AGENT {
            assert_eq!(b["error"]["code"], "FORBIDDEN");
        }
    }
    for key in [WRITER, ADMIN] {
        let (s, b) = legacy(&f, key, body.clone()).await;
        assert_eq!(s, StatusCode::OK, "{key}: {b}");
    }
    // Nothing was written by the refused callers: the writer's two sections are all there is.
    assert_eq!(section_count(&f, "kb").await, 2);
}

#[tokio::test]
async fn the_legacy_route_confirms_an_unchanged_document_and_supersedes_a_changed_section() {
    let f = fx().await;
    let body = |content: &str| json!({"path": "docs/a.md", "content": content, "project": "kb"});
    let (_, b) = legacy(&f, WRITER, body(MD)).await;
    assert_eq!(
        (b["chunks"].clone(), b["inserted"].clone()),
        (json!(2), json!(2))
    );
    // Same content: every section confirmed, nothing new written.
    let (s, b) = legacy(&f, WRITER, body(MD)).await;
    assert_eq!(s, StatusCode::OK, "{b}");
    assert_eq!(
        (
            b["inserted"].clone(),
            b["superseded"].clone(),
            b["confirmed"].clone()
        ),
        (json!(0), json!(0), json!(2))
    );
    // One section changes: that one is superseded, the other confirmed.
    let changed = MD.replace(
        "Promote the standby.",
        "Promote the standby, then fence the old leader.",
    );
    let (_, b) = legacy(&f, WRITER, body(&changed)).await;
    assert_eq!(
        (
            b["inserted"].clone(),
            b["superseded"].clone(),
            b["confirmed"].clone()
        ),
        (json!(0), json!(1), json!(1))
    );
    // A section that vanished from the source is expired.
    let (_, b) = legacy(&f, WRITER, body("# Runbook\n\nzebra quorum lease.\n")).await;
    assert_eq!(
        (b["removed"].clone(), b["confirmed"].clone()),
        (json!(1), json!(1))
    );
    // The response keeps its flat legacy fields.
    for k in [
        "path",
        "chunks",
        "inserted",
        "superseded",
        "confirmed",
        "removed",
        "updated",
    ] {
        assert!(b.get(k).is_some(), "missing {k}: {b}");
    }
    assert_eq!(b["path"], "docs/a.md");
}

#[tokio::test]
async fn the_legacy_route_without_a_project_stores_sections_without_one() {
    let f = fx().await;
    let body = json!({"path": "docs/np.md", "content": MD});
    let (s, b) = legacy(&f, WRITER, body.clone()).await;
    assert_eq!(
        (s, b["inserted"].clone()),
        (StatusCode::OK, json!(2)),
        "{b}"
    );
    // Re-ingesting finds its own sections again (no duplicates), as it always did.
    let (_, b) = legacy(&f, WRITER, body).await;
    assert_eq!(
        (b["inserted"].clone(), b["confirmed"].clone()),
        (json!(0), json!(2))
    );
    let (_, b) = call(
        &f.app,
        "POST",
        "/api/v1/query",
        ADMIN,
        None,
        Some(json!({"sql": "SELECT count(*) AS n FROM memories WHERE mem_type = 'chunk' AND project IS NULL AND state = 'active'"})),
    )
    .await;
    assert_eq!(b["rows"][0]["n"], 2, "{b}");
}

/// The legacy route cannot state an audience, so it is a content-only update: an existing
/// document keeps its ACL and facets, a new one is unrestricted with no facets.
#[tokio::test]
async fn the_legacy_route_keeps_the_audience_and_facets_of_an_existing_document() {
    let f = fx().await;
    batch(&f.app, vec![doc("c/1", MD, json!([A]))]).await;
    let a_only = || Some(json!([A]));
    assert!(search(&f.app, SERVICE, Some(json!([])), "zebra")
        .await
        .is_empty());
    assert_eq!(
        search(&f.app, SERVICE, a_only(), "zebra").await,
        vec!["c/1"]
    );

    // (2) Unchanged re-ingest: confirmed, nothing written, audience untouched.
    let (s, r) = legacy(
        &f,
        WRITER,
        json!({"path": "c/1", "content": MD, "project": "kb"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{r}");
    assert_eq!(
        (r["confirmed"].clone(), r["updated"].clone()),
        (json!(2), json!(0))
    );
    assert!(search(&f.app, SERVICE, Some(json!([])), "zebra")
        .await
        .is_empty());

    // (1) Changed content: the new version stays restricted to the same principals, same facets.
    let changed = MD.replace("zebra quorum lease", "zebra quorum lease renewed");
    let (s, r) = legacy(
        &f,
        WRITER,
        json!({"path": "c/1", "content": changed, "project": "kb"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{r}");
    assert_eq!(r["superseded"], 1, "{r}");
    assert!(search(&f.app, SERVICE, Some(json!([])), "renewed")
        .await
        .is_empty());
    assert!(search(&f.app, SERVICE, Some(json!([B])), "renewed")
        .await
        .is_empty());
    assert_eq!(
        search(&f.app, SERVICE, a_only(), "renewed").await,
        vec!["c/1"]
    );
    let (_, b) = post(
        &f.app,
        "/search",
        SERVICE,
        json!({"project": "kb", "query": "renewed", "k": 5, "principals": [A]}),
    )
    .await;
    let h = &b["hits"][0];
    assert_eq!(h["source"], "confluence", "{b}");
    assert_eq!(h["container"], "ENG", "{b}");
    assert_eq!(h["title"], "T c/1", "{b}");
    assert_eq!(h["url"], "https://wiki/c/1", "{b}");
    assert_eq!(h["modified_at"], "2026-11-30T10:00:00Z", "{b}");
    // Facet filters still find it (lang facet kept too).
    let (_, b) = post(
        &f.app,
        "/search",
        SERVICE,
        json!({"project": "kb", "query": "renewed", "k": 5, "principals": [A],
               "filters": {"sources": ["confluence"], "langs": ["en"]}}),
    )
    .await;
    assert!(!b["hits"].as_array().unwrap().is_empty(), "{b}");
    // Stats: still one restricted document.
    let (_, st) = call(
        &f.app,
        "GET",
        "/api/v1/documents/stats?project=kb",
        ADMIN,
        None,
        None,
    )
    .await;
    assert_eq!(st["restricted"], 1, "{st}");

    // (3) A new document through the legacy route is unrestricted, without facets.
    let (s, _) = legacy(
        &f,
        WRITER,
        json!({"path": "c/2", "content": MD, "project": "kb"}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        search(&f.app, SERVICE, Some(json!([])), "zebra").await,
        vec!["c/2"]
    );
    let (_, b) = post(
        &f.app,
        "/search",
        SERVICE,
        json!({"project": "kb", "query": "zebra", "k": 5, "principals": []}),
    )
    .await;
    assert_eq!(b["hits"][0]["source"], Value::Null, "{b}");
}

// ── MCP: search_documents, read_document, context_pack ──────────────────────────────────────

async fn rpc(
    f: &Fx,
    key: &str,
    header: Option<&str>,
    method: &str,
    params: Value,
) -> (StatusCode, Value) {
    call(
        &f.app,
        "POST",
        "/mcp",
        key,
        header,
        Some(json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})),
    )
    .await
}

/// A tool call: `Ok(result JSON)` or `Err(JSON-RPC error message)`.
async fn tool(
    f: &Fx,
    key: &str,
    header: Option<&str>,
    name: &str,
    args: Value,
) -> Result<Value, String> {
    let (s, v) = rpc(
        f,
        key,
        header,
        "tools/call",
        json!({"name": name, "arguments": args}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{name} as {key}: {v}");
    if let Some(e) = v.get("error") {
        return Err(e["message"].as_str().unwrap_or_default().to_string());
    }
    let text = v["result"]["content"][0]["text"]
        .as_str()
        .expect("text content");
    Ok(serde_json::from_str(text).unwrap_or(Value::String(text.into())))
}

async fn seeded() -> Fx {
    let f = fx().await;
    batch(
        &f.app,
        vec![
            doc("open", "# T\n\nokapi OPEN-BODY\n", Value::Null),
            doc("mine", "# T\n\nokapi MINE-BODY\n", json!([A])),
            doc("nobody", "# T\n\nokapi NOBODY-BODY\n", json!([])),
        ],
    )
    .await;
    f
}

fn hit_paths(v: &Value) -> Vec<String> {
    let mut p: Vec<String> = v["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["path"].as_str().unwrap().into())
        .collect();
    p.sort();
    p.dedup();
    p
}

#[tokio::test]
async fn the_mcp_server_lists_28_tools_and_describes_the_new_ones() {
    let f = fx().await;
    let (s, v) = rpc(&f, WRITER, None, "tools/list", json!({})).await;
    assert_eq!(s, StatusCode::OK);
    let tools = v["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 28);
    let desc = |n: &str| {
        tools
            .iter()
            .find(|t| t["name"] == n)
            .unwrap_or_else(|| panic!("{n} missing"))["description"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let search = desc("search_documents");
    assert!(search.contains("read_document") && search.contains("url") && search.contains("CITE"));
    assert!(
        desc("read_document").contains("search_documents")
            && desc("read_document").contains("CITE")
    );
    assert!(desc("context_pack").contains("budget"));
}

#[tokio::test]
async fn mcp_document_tools_filter_by_the_callers_view() {
    let f = seeded().await;
    // service with principals as an argument / as the header
    for (who, key, header, principals, want) in [
        ("service none", SERVICE, None, None, vec!["open"]),
        (
            "service a (arg)",
            SERVICE,
            None,
            Some(json!([A])),
            vec!["mine", "open"],
        ),
        (
            "service a (header)",
            SERVICE,
            Some(A),
            None,
            vec!["mine", "open"],
        ),
        ("service b", SERVICE, None, Some(json!([B])), vec!["open"]),
        ("service []", SERVICE, None, Some(json!([])), vec!["open"]),
        (
            "admin none",
            ADMIN,
            None,
            None,
            vec!["mine", "nobody", "open"],
        ),
        ("admin []", ADMIN, None, Some(json!([])), vec!["open"]),
        ("writer none", WRITER, None, None, vec!["open"]),
    ] {
        let mut args = json!({"query": "okapi", "project": "kb"});
        if let Some(p) = &principals {
            args["principals"] = p.clone();
        }
        let out = tool(&f, key, header, "search_documents", args)
            .await
            .unwrap();
        assert_eq!(hit_paths(&out), want, "search_documents {who}");
        for p in ["open", "mine", "nobody"] {
            let mut args = json!({"project": "kb", "path": p});
            if let Some(pr) = &principals {
                args["principals"] = pr.clone();
            }
            let r = tool(&f, key, header, "read_document", args).await;
            assert_eq!(
                r.is_ok(),
                want.contains(&p),
                "read_document {p} as {who}: {r:?}"
            );
            if let Err(e) = r {
                assert_eq!(
                    e, "document not found",
                    "an invisible document reads as an absent one"
                );
            }
        }
    }
    // A caller that may not assert principals is refused, on the argument and on the header.
    let args = json!({"query": "okapi", "project": "kb", "principals": [A]});
    assert!(tool(&f, WRITER, None, "search_documents", args.clone())
        .await
        .is_err());
    assert!(tool(
        &f,
        WRITER,
        Some(A),
        "read_document",
        json!({"project": "kb", "path": "mine"})
    )
    .await
    .is_err());
    // Filters and k travel through.
    let out = tool(
        &f,
        SERVICE,
        None,
        "search_documents",
        json!({"query": "okapi", "project": "kb", "k": 1, "filters": {"containers": ["OPS"]}}),
    )
    .await
    .unwrap();
    assert!(out["hits"].as_array().unwrap().is_empty());
    let out = tool(
        &f,
        SERVICE,
        None,
        "read_document",
        json!({"project": "kb", "path": "open", "section": "T"}),
    )
    .await
    .unwrap();
    assert_eq!(out["url"], "https://wiki/open");
    assert!(tool(
        &f,
        SERVICE,
        None,
        "read_document",
        json!({"project": "kb", "path": "open", "filters": {"containers": ["OPS"]}})
    )
    .await
    .is_err());
}

#[tokio::test]
async fn mcp_context_pack_filters_by_the_callers_view() {
    let f = fx().await;
    let scope = ecphoria_core::memory::cognition::MemoryScope::tenant("acme");
    for (s, text, acl) in [
        ("m/open", "OPEN-FACT pelican migration plan", None),
        (
            "m/mine",
            "SEALED-FACT pelican migration plan",
            Some(vec![A.to_string()]),
        ),
    ] {
        let mut i =
            ecphoria_core::memory::cognition::MemoryInput::new(scope.clone(), text).with_subject(s);
        if let Some(a) = acl {
            i = i.with_acl(a);
        }
        f.engine.memory_add(i).await.unwrap();
    }
    let args = |p: Option<Value>| {
        let mut a = json!({"query": "pelican migration", "budget_tokens": 500});
        if let Some(p) = p {
            a["principals"] = p;
        }
        a
    };
    let out = tool(&f, SERVICE, None, "context_pack", args(None))
        .await
        .unwrap()
        .to_string();
    assert!(
        out.contains("OPEN-FACT") && !out.contains("SEALED-FACT"),
        "{out}"
    );
    let out = tool(&f, SERVICE, None, "context_pack", args(Some(json!([A]))))
        .await
        .unwrap()
        .to_string();
    assert!(
        out.contains("OPEN-FACT") && out.contains("SEALED-FACT"),
        "{out}"
    );
    assert!(
        tool(&f, WRITER, None, "context_pack", args(Some(json!([A]))))
            .await
            .is_err()
    );
    let out = tool(&f, WRITER, None, "context_pack", args(None))
        .await
        .unwrap()
        .to_string();
    assert!(!out.contains("SEALED-FACT"), "{out}");
}

/// Role x tool kind: a `service` key reaches `/mcp` and may call the read tools only; a `reader`
/// cannot POST at all; writers and admins call everything.
#[tokio::test]
async fn mcp_role_by_tool_matrix() {
    let f = seeded().await;
    let (s, v) = rpc(&f, "", None, "tools/list", json!({})).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED, "{v}");
    // A reader cannot POST to /mcp.
    let (s, _) = rpc(&f, READER, None, "tools/list", json!({})).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    // A service key can list and ping.
    let (s, v) = rpc(&f, SERVICE, None, "tools/list", json!({})).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["result"]["tools"].as_array().unwrap().len(), 28);

    let (_, listed) = rpc(&f, ADMIN, None, "tools/list", json!({})).await;
    let names: Vec<String> = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    let read_only = crate::mcp::transport::READ_ONLY_TOOLS;
    for r in read_only {
        assert!(
            names.iter().any(|n| n == r),
            "READ_ONLY_TOOLS names a tool that does not exist: {r}"
        );
    }
    for name in &names {
        // Arguments are deliberately incomplete: what matters is *which* error comes back.
        let r = tool(&f, SERVICE, None, name, json!({})).await;
        let refused = r
            .as_ref()
            .err()
            .is_some_and(|e| e.contains("not available to a read-only key"));
        assert_eq!(
            refused,
            !read_only.contains(&name.as_str()),
            "service on {name}: {r:?}"
        );
    }
    // The write tools really were not run: nothing was stored by a service key.
    let r = tool(
        &f,
        SERVICE,
        None,
        "add_memory",
        json!({"content": "x", "subject": "s"}),
    )
    .await;
    assert!(r.unwrap_err().contains("not available"));
    assert_eq!(
        f.engine.memory_count().await.unwrap(),
        3,
        "only the seeded sections"
    );
    // Writers and admins are not gated.
    for key in [WRITER, ADMIN] {
        let r = tool(
            &f,
            key,
            None,
            "add_memory",
            json!({"content": "x", "subject": "s"}),
        )
        .await;
        assert!(r.is_ok(), "{key}: {r:?}");
    }
}

// ── Edge punctuation and the multilingual profile, through the documents API ─────────────────

#[tokio::test]
async fn sentence_final_words_are_found_under_both_profiles_with_and_without_a_view() {
    use ecphoria_core::memory::lexical_ml::LexicalProfile;
    for profile in [LexicalProfile::Default, LexicalProfile::Multilingual] {
        let f = fx_with(|c| c.memory.lexical.profile = profile).await;
        batch(
            &f.app,
            vec![
                doc(
                    "p/1",
                    "Contrat. alpha beta gamma delta fin de phrase importante.",
                    Value::Null,
                ),
                doc(
                    "p/2",
                    "Le contrat est signé par les deux parties, voir la facture.",
                    json!([A]),
                ),
                doc(
                    "p/3",
                    "Notice (confidentielle) : voir PROJ-1234; « budget ».",
                    json!([B]),
                ),
            ],
        )
        .await;
        // No principals: only unrestricted rows, sentence-final words included.
        assert_eq!(
            search(&f.app, SERVICE, None, "importante").await,
            ["p/1"],
            "{profile:?}"
        );
        assert_eq!(
            search(&f.app, SERVICE, None, "contrat.").await,
            ["p/1"],
            "{profile:?}"
        );
        // With a view: the restricted rows appear for their audience only.
        let a = Some(json!([A]));
        assert_eq!(
            search(&f.app, SERVICE, a.clone(), "facture").await,
            ["p/2"],
            "{profile:?}"
        );
        assert_eq!(
            search(&f.app, SERVICE, a, "PROJ-1234").await,
            Vec::<String>::new(),
            "{profile:?}"
        );
        let b = Some(json!([B]));
        assert_eq!(
            search(&f.app, SERVICE, b.clone(), "PROJ-1234").await,
            ["p/3"],
            "{profile:?}"
        );
        assert_eq!(
            search(&f.app, SERVICE, b.clone(), "budget").await,
            ["p/3"],
            "{profile:?}"
        );
        assert_eq!(
            search(&f.app, SERVICE, b, "confidentielle").await,
            ["p/3"],
            "{profile:?}"
        );
        assert!(
            search(&f.app, SERVICE, None, "facture").await.is_empty(),
            "{profile:?}"
        );
    }
}

#[tokio::test]
async fn french_morphology_accents_and_identifiers_under_multilingual() {
    use ecphoria_core::memory::lexical_ml::LexicalProfile;
    let f = fx_with(|c| c.memory.lexical.profile = LexicalProfile::Multilingual).await;
    let mut docs = vec![
        doc(
            "fr/facture",
            "La facture de mars reste à payer.",
            Value::Null,
        ),
        doc("fr/reseau", "Le réseau est segmenté.", json!([A])),
        doc(
            "fr/ecole",
            "ÉCOLE du quartier, ouverte aux garçons.",
            Value::Null,
        ),
        doc(
            "fr/ticket",
            "Voir PROJ-1234 et v2.3.1 pour le détail.",
            Value::Null,
        ),
        doc("fr/signe", "Le contrat est signé.", Value::Null),
    ];
    for d in &mut docs {
        d["facets"]["lang"] = json!("fr");
    }
    batch(&f.app, docs).await;
    for (q, principals, want) in [
        ("factures", None, vec!["fr/facture"]),
        ("réseaux", None, vec![]), // restricted to A
        ("réseaux", Some(json!([A])), vec!["fr/reseau"]),
        ("reseaux", Some(json!([A])), vec!["fr/reseau"]),
        ("ecole", None, vec!["fr/ecole"]),
        ("garcon", None, vec!["fr/ecole"]),
        ("PROJ-1234", None, vec!["fr/ticket"]),
        ("v2.3.1", None, vec!["fr/ticket"]),
        ("signe", None, vec!["fr/signe"]),
    ] {
        assert_eq!(
            search(&f.app, SERVICE, principals, q).await,
            want,
            "query {q}"
        );
    }
}

#[tokio::test]
async fn the_document_write_routes_have_their_own_longer_deadline() {
    use crate::rest::routes::RequestTimeouts;
    let cfg = crate::server::GatewayConfig {
        request_timeout_secs: 7,
        documents_timeout_secs: 90,
        ..Default::default()
    };
    let t = RequestTimeouts::from_config(&cfg);
    assert_eq!((t.default.as_secs(), t.documents.as_secs()), (7, 90));
    let d = RequestTimeouts::from_config(&crate::server::GatewayConfig::default());
    assert_eq!((d.default.as_secs(), d.documents.as_secs()), (30, 300));
}

#[tokio::test(start_paused = true)]
async fn a_slow_request_gets_a_clear_504_and_a_document_write_gets_longer() {
    use axum::routing::post as axum_post;
    use std::time::Duration;
    let slow = |secs: u64| async move {
        tokio::time::sleep(Duration::from_secs(secs)).await;
        "done"
    };
    let app = crate::rest::routes::with_request_timeouts(
        Router::new()
            .route("/api/v1/ingest", axum_post(move || slow(40)))
            .route("/api/v1/documents/batch", axum_post(move || slow(40)))
            .route("/api/v1/documents/search", axum_post(move || slow(40)))
            .route("/api/v1/documents/batch2", axum_post(move || slow(400))),
        crate::rest::routes::RequestTimeouts {
            default: Duration::from_secs(30),
            documents: Duration::from_secs(300),
        },
    );
    let call = |uri: &'static str| {
        let app = app.clone();
        async move {
            let resp = app
                .oneshot(
                    HttpRequest::builder()
                        .method("POST")
                        .uri(uri)
                        .header("x-request-id", "rid-1")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = resp.status();
            let rid = resp.headers().get("x-request-id").cloned();
            let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
                .await
                .unwrap();
            (
                status,
                rid,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            )
        }
    };
    // An ordinary route and a read: the 30 s deadline, a JSON body saying so.
    for uri in ["/api/v1/ingest", "/api/v1/documents/search"] {
        let (s, rid, b) = call(uri).await;
        assert_eq!(s, StatusCode::GATEWAY_TIMEOUT, "{uri}");
        assert_eq!(b["error"]["code"], "REQUEST_TIMEOUT", "{uri}: {b}");
        assert!(b["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Retrying is safe"));
        assert_eq!(rid.unwrap(), "rid-1");
    }
    // A document write that takes 40 s is within its 300 s deadline; one that takes 400 s is not.
    let (s, _, _) = call("/api/v1/documents/batch").await;
    assert_eq!(s, StatusCode::OK);
    let (s, _, _) = call("/api/v1/documents/batch2").await;
    assert_eq!(s, StatusCode::GATEWAY_TIMEOUT);
}

#[tokio::test]
async fn reembed_answers_a_cursor_and_rejects_a_bad_one() {
    let f = fx().await;
    let (s, b) = call(
        &f.app,
        "POST",
        "/api/v1/admin/memory/reembed",
        ADMIN,
        None,
        Some(json!({"limit": 2})),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
    // No embedding provider here: nothing to re-embed, and the walk reports that it is complete.
    assert_eq!(
        (b["reembedded"].as_u64(), b["complete"].as_bool()),
        (Some(0), Some(true))
    );
    assert!(b["next_cursor"].is_null());
    let (s, b) = call(
        &f.app,
        "POST",
        "/api/v1/admin/memory/reembed",
        ADMIN,
        None,
        Some(json!({"cursor": "garbage"})),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "INVALID_CURSOR");
}
