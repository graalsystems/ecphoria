//! A real server (in-memory stores, loopback ports picked beforehand) with add-on modules,
//! driven through HTTP. One server per test; no process-global recorder is installed.

mod support;

use std::sync::{Arc, Mutex};

use ecphoria_server::{Module, RunningServer, Server, ServerConfig};
use reqwest::{Client, Method, Response, StatusCode};
use support::example_module::Example;
use support::test_modules::{events, snapshot, Probe, RootWildcard, Shapes, StartProbe};
use support::{refused, server_config, url, Ports};

type Modules = Vec<Box<dyn Module>>;

async fn start(modules: Modules, config: ServerConfig) -> RunningServer {
    Server::start(config, modules, None)
        .await
        .expect("server starts")
}

async fn send(
    ports: &Ports,
    method: Method,
    path: &str,
    key: Option<&str>,
    extra: &[(&str, &str)],
) -> Response {
    let mut req = Client::new().request(method, url(ports, path));
    if let Some(k) = key {
        req = req.bearer_auth(k);
    }
    for (name, value) in extra {
        req = req.header(*name, *value);
    }
    req.send().await.unwrap()
}

async fn get(ports: &Ports, path: &str, key: Option<&str>) -> (StatusCode, String) {
    let r = send(ports, Method::GET, path, key, &[]).await;
    (r.status(), r.text().await.unwrap())
}

async fn audit(ports: &Ports) -> Vec<serde_json::Value> {
    let (st, body) = get(
        ports,
        "/api/v1/admin/audit?since=1970-01-01",
        Some("k-admin"),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    v["entries"].as_array().unwrap().clone()
}

fn in_audit(entries: &[serde_json::Value], method: &str, path: &str, status: u64) -> bool {
    entries
        .iter()
        .any(|e| e["method"] == method && e["path"] == path && e["status"] == status)
}

// ── Lifecycle ────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_module_starts_once_after_the_engine_and_before_the_listener() {
    let (config, ports) = server_config(false);
    let ev = events();
    let server = start(
        vec![Box::new(StartProbe {
            http_port: ports.http,
            events: ev.clone(),
        })],
        config,
    )
    .await;
    assert_eq!(snapshot(&ev), ["start", "refused", "engine-answers"]);

    // The listener is open now, and the memory the module wrote at start is there.
    let r = Client::new()
        .post(url(&ports, "/api/v1/query"))
        .json(&serde_json::json!({"sql": "SELECT content FROM memories"}))
        .send()
        .await
        .unwrap();
    assert!(r
        .text()
        .await
        .unwrap()
        .contains("written by the module at start"));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn start_and_stop_follow_registration_order_and_stops_precede_the_persist() {
    let (config, _ports) = server_config(false);
    let ev = events();
    let modules: Modules = ["a", "b", "c"]
        .into_iter()
        .map(|n| Box::new(Probe::new(n, &ev)) as Box<dyn Module>)
        .collect();
    let server = start(modules, config).await;
    assert_eq!(
        snapshot(&ev),
        ["start a", "start b", "start c", "routes a", "routes b", "routes c"]
    );
    let report = server.shutdown().await.unwrap();
    assert_eq!(snapshot(&ev)[6..], ["stop c", "stop b", "stop a"]);
    assert_eq!(
        report.steps,
        [
            "tiering",
            "coordinator",
            "gateway",
            "modules",
            "persist",
            "loops"
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_start_binds_nothing_and_stops_what_had_started() {
    let (config, ports) = server_config(false);
    let ev = events();
    let mut b = Probe::new("b", &ev);
    b.fail_start = Some("disk full");
    let modules: Modules = vec![
        Box::new(Probe::new("a", &ev)),
        Box::new(b),
        Box::new(Probe::new("c", &ev)),
    ];
    let err = Server::start(config, modules, None)
        .await
        .err()
        .unwrap()
        .to_string();
    for part in ["\"b\"", "1.0.0", "disk full"] {
        assert!(err.contains(part), "{err}");
    }
    // `routes` was called for no module, `c` never started, `a` was stopped.
    assert_eq!(snapshot(&ev), ["start a", "start b", "stop a"]);
    for port in [ports.http, ports.pg, ports.grpc] {
        assert!(refused(port).await, "port {port} must not be bound");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gateway_that_refuses_to_start_stops_every_module() {
    let (config, ports) = server_config(false);
    let _taken = std::net::TcpListener::bind(("127.0.0.1", ports.http)).unwrap();
    let ev = events();
    let modules: Modules = vec![
        Box::new(Probe::new("a", &ev)),
        Box::new(Probe::new("b", &ev)),
    ];
    let err = Server::start(config, modules, None)
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("bind"), "{err}");
    assert_eq!(
        snapshot(&ev),
        ["start a", "start b", "routes a", "routes b", "stop b", "stop a"]
    );
    assert!(refused(ports.pg).await && refused(ports.grpc).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_module_that_cannot_stop_does_not_block_the_shutdown() {
    let (config, _) = server_config(false);
    let ev = events();
    let mut b = Probe::new("b", &ev);
    b.fail_stop = Some("stuck");
    let modules: Modules = vec![Box::new(Probe::new("a", &ev)), Box::new(b)];
    let server = start(modules, config).await;
    server.shutdown().await.unwrap();
    assert_eq!(snapshot(&ev)[4..], ["stop b", "stop a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_that_conflict_with_the_prefix_catch_all_fail_the_start() {
    let (config, ports) = server_config(false);
    let modules: Modules = vec![Box::new(RootWildcard)];
    let err = Server::start(config, modules, None)
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("wild"), "{err}");
    assert!(refused(ports.http).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_name_fails_before_the_engine_opens_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let (mut config, _) = server_config(false);
    config.core.memory.episodic.db_path = dir.path().join("episodic.duckdb").display().to_string();
    let ev = events();
    let modules: Modules = vec![Box::new(Probe::new("Bad_Name", &ev))];
    let err = Server::start(config, modules, None)
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("Bad_Name"), "{err}");
    assert!(snapshot(&ev).is_empty());
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "data dir untouched"
    );
}

// ── Layers, RBAC, audit ──────────────────────────────────────────────

async fn with_example(auth: bool) -> (RunningServer, Ports, Arc<Mutex<u32>>) {
    let (config, ports) = server_config(auth);
    let fallback_calls = Arc::new(Mutex::new(0));
    let modules: Modules = vec![
        Box::new(Example),
        Box::new(Shapes {
            fallback_calls: fallback_calls.clone(),
        }),
    ];
    (start(modules, config).await, ports, fallback_calls)
}

#[tokio::test(flavor = "multi_thread")]
async fn module_routes_follow_the_roles_of_the_built_in_ones() {
    let (server, ports, _) = with_example(true).await;
    assert_eq!(
        get(&ports, "/api/v1/modules/example/ping", Some("k-read")).await,
        (StatusCode::OK, "pong".into())
    );
    let echo = |key: &'static str| {
        let ports = &ports;
        async move {
            Client::new()
                .post(url(ports, "/api/v1/modules/example/echo"))
                .bearer_auth(key)
                .body("hello")
                .send()
                .await
                .unwrap()
        }
    };
    assert_eq!(echo("k-read").await.status(), StatusCode::FORBIDDEN);
    let r = echo("k-admin").await;
    assert_eq!(
        (r.status(), r.text().await.unwrap()),
        (StatusCode::OK, "hello".into())
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn no_credential_or_a_wrong_one_is_401_and_audited() {
    let (server, ports, _) = with_example(true).await;
    let path = "/api/v1/modules/example/ping";
    for key in [None, Some("wrong")] {
        let (st, body) = get(&ports, path, key).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
        assert!(body.is_empty(), "the handler must not run: {body}");
    }
    let entries = audit(&ports).await;
    let denied = entries
        .iter()
        .filter(|e| e["path"] == path && e["status"] == 401)
        .count();
    assert_eq!(denied, 2, "{entries:?}");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_tenant_is_resolved_as_for_built_in_routes() {
    let (server, ports, _) = with_example(true).await;
    let whoami = "/api/v1/modules/example/whoami";
    let via_header = |key| {
        let ports = &ports;
        async move {
            let r = send(
                ports,
                Method::GET,
                whoami,
                Some(key),
                &[("x-ecphoria-tenant", "globex")],
            )
            .await;
            r.text().await.unwrap()
        }
    };
    assert!(via_header("k-root").await.starts_with("tenant=globex "));
    assert!(
        via_header("k-admin").await.starts_with("tenant=acme "),
        "a scoped key wins"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn successes_and_denials_are_recorded_with_the_full_path() {
    let (server, ports, _) = with_example(true).await;
    get(&ports, "/api/v1/modules/example/ping", Some("k-read")).await;
    send(
        &ports,
        Method::POST,
        "/api/v1/modules/example/echo",
        Some("k-read"),
        &[],
    )
    .await;
    let entries = audit(&ports).await;
    assert!(
        in_audit(&entries, "GET", "/api/v1/modules/example/ping", 200),
        "{entries:?}"
    );
    assert!(
        in_audit(&entries, "POST", "/api/v1/modules/example/echo", 403),
        "{entries:?}"
    );
    let denied = entries.iter().find(|e| e["status"] == 403).unwrap();
    assert_eq!(denied["tenant"], "acme");
    assert!(denied["identity"].as_str().is_some_and(|i| !i.is_empty()));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn module_calls_draw_on_the_same_rate_limit_bucket() {
    let (mut config, ports) = server_config(true);
    config.gateway.rate_limit_per_key = 3;
    let server = start(vec![Box::new(Example)], config).await;
    for path in [
        "/api/v1/modules/example/ping",
        "/api/v1/schema/sources",
        "/api/v1/modules/example/ping",
    ] {
        assert_eq!(
            get(&ports, path, Some("k-read")).await.0,
            StatusCode::OK,
            "{path}"
        );
    }
    let r = send(
        &ports,
        Method::GET,
        "/api/v1/modules/example/ping",
        Some("k-read"),
        &[],
    )
    .await;
    assert_eq!(r.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(r.headers()["x-ratelimit-remaining"], "0");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_module_fallback_never_answers_and_unknown_paths_stay_behind_auth() {
    let (server, ports, calls) = with_example(true).await;
    for path in ["/api/v1/modules/shapes/nope", "/api/v1/modules/shapes/a/b"] {
        assert_eq!(
            get(&ports, path, None).await.0,
            StatusCode::UNAUTHORIZED,
            "{path}"
        );
        let (st, body) = get(&ports, path, Some("k-read")).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{path}");
        assert_ne!(body, "module-fallback");
    }
    for path in ["/api/v1/modules/shapes", "/api/v1/modules/shapes/"] {
        for key in [None, Some("k-read")] {
            let (st, body) = get(&ports, path, key).await;
            assert_eq!(st, StatusCode::NOT_FOUND, "{path}");
            assert_ne!(body, "module-fallback");
        }
    }
    assert_eq!(*calls.lock().unwrap(), 0);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn module_paths_stay_under_the_prefix_and_built_ins_are_untouched() {
    let (server, ports, _) = with_example(true).await;
    let m = |p: &str| format!("/api/v1/modules/shapes{p}");
    assert_eq!(
        get(&ports, &m("/health"), Some("k-read")).await.1,
        "module-health"
    );
    assert_eq!(
        get(&ports, &m("/items/7"), Some("k-read")).await.1,
        "item 7"
    );
    assert_eq!(
        get(&ports, &m("/files/a/b.txt"), Some("k-read")).await.1,
        "file a/b.txt"
    );
    let r = Client::new()
        .post(url(&ports, &m("/query")))
        .bearer_auth("k-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(r.text().await.unwrap(), "module-query");

    let (st, body) = get(&ports, "/health", None).await;
    assert!(st.is_success() && body.contains("subsystems"), "{body}");
    let r = Client::new()
        .post(url(&ports, "/api/v1/query"))
        .bearer_auth("k-admin")
        .json(&serde_json::json!({"sql": "SELECT 1 AS one"}))
        .send()
        .await
        .unwrap();
    assert_ne!(r.text().await.unwrap(), "module-query");
    assert_eq!(
        get(&ports, "/api/v1/items/7", Some("k-read")).await.0,
        StatusCode::NOT_FOUND
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_handler_is_a_500_in_the_audit_log_and_the_server_keeps_serving() {
    let (server, ports, _) = with_example(true).await;
    let (st, _) = get(&ports, "/api/v1/modules/shapes/boom", Some("k-read")).await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        get(&ports, "/api/v1/modules/shapes/ok", Some("k-read"))
            .await
            .1,
        "ok"
    );
    assert!(in_audit(
        &audit(&ports).await,
        "GET",
        "/api/v1/modules/shapes/boom",
        500
    ));
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn health_lists_the_modules_in_registration_order() {
    let (config, ports) = server_config(true);
    let ev = events();
    let mut crm = Probe::new("crm", &ev);
    crm.version = "2.0.0";
    let server = start(vec![Box::new(Example), Box::new(crm)], config).await;
    let (st, body) = get(&ports, "/health", None).await;
    assert_eq!(st, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        v["modules"],
        serde_json::json!([
            {"name": "example", "version": "0.1.0"},
            {"name": "crm", "version": "2.0.0"}
        ])
    );
    assert!(v["status"].is_string() && v["version"].is_string() && v["subsystems"].is_object());
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn without_auth_module_routes_are_open_like_the_rest_and_not_audited() {
    let (server, ports, _) = with_example(false).await;
    assert_eq!(
        get(&ports, "/api/v1/modules/example/ping", None).await.1,
        "pong"
    );
    assert_eq!(
        get(&ports, "/api/v1/modules/example/whoami", None).await.1,
        "tenant=none identity="
    );
    let (st, body) = get(&ports, "/api/v1/admin/audit?since=1970-01-01", None).await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_body_limit_still_applies_to_module_routes() {
    let (server, ports, _) = with_example(false).await;
    let r = Client::new()
        .post(url(&ports, "/api/v1/modules/example/echo"))
        .body(vec![b'x'; 17 * 1024 * 1024])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);
    server.shutdown().await.unwrap();
}
