//! Mounting of add-on module routers inside the layered `/api/v1` router.
//!
//! A module hands the gateway a [`ModuleRoutes`]: its name, its version and a `Router` whose paths
//! are relative to `/api/v1/modules/<name>`. [`mount_modules`] adds, for each module, the router
//! nested at that prefix **plus** a catch-all below it, to the `/api/v1` router *before* the tenant,
//! leader-forward, shard-route and authentication layers are applied. Three rules follow:
//!
//! - every path below the prefix goes through the same layers as a built-in route: an unknown
//!   sub-path answers 401 without credentials and 404 with them (`route_layer` only wraps matched
//!   routes, which is why the catch-all is a *route* and not a fallback);
//! - the module's own `.fallback(..)` is discarded, so it can never answer for a path it does not
//!   own;
//! - a route that conflicts with another one (a root wildcard, two routers for one name) is an
//!   error naming the module, never an axum panic at start.

use std::any::Any;
use std::collections::HashSet;
use std::panic::AssertUnwindSafe;

use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use futures::FutureExt;

/// The routes of one module, as handed to the gateway.
pub struct ModuleRoutes {
    /// `^[a-z][a-z0-9-]{0,31}$`; the module is mounted at `/api/v1/modules/<name>`.
    pub name: String,
    /// Reported by `GET /health`.
    pub version: String,
    /// Paths relative to the module prefix.
    pub router: Router,
}

/// Why the module routers could not be mounted.
#[derive(Debug, thiserror::Error)]
pub enum ModuleMountError {
    #[error(
        "invalid module name {0:?}: expected 1-32 characters of [a-z0-9-], starting with a letter"
    )]
    InvalidName(String),
    #[error("module {0:?} is registered twice")]
    Duplicate(String),
    #[error("module {name:?} has conflicting routes: {reason}")]
    Conflict { name: String, reason: String },
}

/// `^[a-z][a-z0-9-]{0,31}$`.
pub fn validate_module_name(name: &str) -> Result<(), ModuleMountError> {
    let mut chars = name.chars();
    let ok = name.len() <= 32
        && chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if ok {
        Ok(())
    } else {
        Err(ModuleMountError::InvalidName(name.to_string()))
    }
}

/// Add every module's router to `api_routes` (the `/api/v1` router, layers not yet applied).
pub fn mount_modules(
    mut api_routes: Router,
    modules: Vec<ModuleRoutes>,
) -> Result<Router, ModuleMountError> {
    let mut seen = HashSet::new();
    for m in &modules {
        validate_module_name(&m.name)?;
        if !seen.insert(m.name.clone()) {
            return Err(ModuleMountError::Duplicate(m.name.clone()));
        }
    }
    for m in modules {
        let name = m.name.clone();
        // axum panics on a duplicate or overlapping route; the panic becomes an error that names
        // the module.
        let base = api_routes.clone();
        api_routes =
            std::panic::catch_unwind(AssertUnwindSafe(|| mount_one(base, m))).map_err(|p| {
                ModuleMountError::Conflict {
                    name,
                    reason: panic_message(p.as_ref()),
                }
            })?;
    }
    Ok(api_routes)
}

fn mount_one(api_routes: Router, m: ModuleRoutes) -> Router {
    let prefix = format!("/modules/{}", m.name);
    let module = m
        .router
        .reset_fallback()
        .layer(axum::middleware::from_fn(contain_panics));
    let mounted = Router::new()
        .nest(&prefix, module)
        .route(&format!("{prefix}/{{*rest}}"), any(standard_not_found));
    api_routes.merge(mounted)
}

async fn standard_not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

/// axum does not catch a handler panic (the connection task dies and the client sees a reset).
/// Inside the auth layer, the panic becomes a 500 that the audit log records.
async fn contain_panics(req: Request, next: Next) -> Response {
    match AssertUnwindSafe(next.run(req)).catch_unwind().await {
        Ok(response) => response,
        Err(p) => {
            tracing::error!(panic = %panic_message(p.as_ref()), "module handler panicked");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

fn panic_message(p: &(dyn Any + Send)) -> String {
    p.downcast_ref::<String>()
        .cloned()
        .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "unknown".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::middleware::AuthState;
    use crate::rest::routes::router_with_engine_auth_and_modules;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use axum::routing::{get, post};
    use ecphoria_core::EcphoriaEngine;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tower::ServiceExt;

    fn module(name: &str, router: Router) -> ModuleRoutes {
        ModuleRoutes {
            name: name.into(),
            version: "0.1.0".into(),
            router,
        }
    }

    async fn engine() -> Arc<EcphoriaEngine> {
        Arc::new(
            EcphoriaEngine::new(ecphoria_core::CoreConfig::in_memory())
                .await
                .unwrap(),
        )
    }

    fn auth() -> AuthState {
        AuthState::new(
            vec!["k-admin@:admin".into(), "k-read@:reader".into()],
            None,
            0,
        )
    }

    async fn app(modules: Vec<ModuleRoutes>, auth: Option<AuthState>) -> Router {
        router_with_engine_auth_and_modules(
            engine().await,
            auth,
            None,
            None,
            &crate::server::GatewayConfig::default(),
            modules,
        )
        .unwrap()
    }

    async fn call(
        app: &Router,
        method: &str,
        uri: &str,
        key: Option<&str>,
    ) -> (StatusCode, String) {
        let mut b = HttpRequest::builder().method(method).uri(uri);
        if let Some(k) = key {
            b = b.header("authorization", format!("Bearer {k}"));
        }
        let resp = app
            .clone()
            .oneshot(b.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    fn err_of(r: Result<Router, ModuleMountError>) -> String {
        r.expect_err("mount must fail").to_string()
    }

    #[tokio::test]
    async fn no_module_means_404_under_the_prefix() {
        let app = app(vec![], Some(auth())).await;
        for key in [None, Some("k-admin")] {
            let (st, _) = call(&app, "GET", "/api/v1/modules/anything", key).await;
            assert_eq!(st, StatusCode::NOT_FOUND);
        }
    }

    #[test]
    fn names_are_validated() {
        for ok in ["a", "crm", "my-mod-2", &"a".repeat(32)] {
            assert!(validate_module_name(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "Bad_Name",
            "1abc",
            "-a",
            "a b",
            "a/b",
            "{x}",
            &"a".repeat(33),
        ] {
            assert!(validate_module_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn duplicates_and_conflicts_are_errors_naming_the_module() {
        let dup = mount_modules(
            Router::new(),
            vec![module("crm", Router::new()), module("crm", Router::new())],
        );
        assert!(err_of(dup).contains("crm"));

        let wildcard = Router::new().route("/{*x}", get(|| async { "x" }));
        let r = mount_modules(Router::new(), vec![module("wild", wildcard)]);
        assert!(err_of(r).contains("wild"));
    }

    #[tokio::test]
    async fn unknown_paths_are_401_without_credentials_and_404_with_and_never_reach_the_fallback() {
        let fallback_calls = Arc::new(AtomicUsize::new(0));
        let c = fallback_calls.clone();
        let router = Router::new()
            .route("/ping", get(|| async { "pong" }))
            .fallback(move || {
                let c = c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    "fallback"
                }
            });
        let app = app(vec![module("m", router)], Some(auth())).await;
        for path in ["/api/v1/modules/m/nope", "/api/v1/modules/m/a/b/c"] {
            assert_eq!(
                call(&app, "GET", path, None).await.0,
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                call(&app, "POST", path, Some("nope")).await.0,
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                call(&app, "GET", path, Some("k-read")).await.0,
                StatusCode::NOT_FOUND
            );
        }
        // The bare prefix and the trailing slash are plain 404s, never the module's answer.
        for path in ["/api/v1/modules/m", "/api/v1/modules/m/"] {
            for key in [None, Some("k-admin")] {
                let (st, body) = call(&app, "GET", path, key).await;
                assert_ne!(body, "fallback");
                assert_eq!(st, StatusCode::NOT_FOUND, "{path}");
            }
        }
        assert_eq!(fallback_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            call(&app, "GET", "/api/v1/modules/m/ping", Some("k-read"))
                .await
                .1,
            "pong"
        );
    }

    #[tokio::test]
    async fn module_routes_live_only_under_the_prefix() {
        let router = Router::new()
            .route("/health", get(|| async { "module-health" }))
            .route("/query", post(|| async { "module-query" }))
            .route(
                "/items/{id}",
                get(
                    |axum::extract::Path(id): axum::extract::Path<String>| async move {
                        format!("item {id}")
                    },
                ),
            )
            .route(
                "/files/{*path}",
                get(
                    |axum::extract::Path(p): axum::extract::Path<String>| async move {
                        format!("file {p}")
                    },
                ),
            );
        let app = app(vec![module("m", router)], Some(auth())).await;
        assert_eq!(
            call(&app, "GET", "/api/v1/modules/m/health", Some("k-read"))
                .await
                .1,
            "module-health"
        );
        assert_eq!(
            call(&app, "POST", "/api/v1/modules/m/query", Some("k-admin"))
                .await
                .1,
            "module-query"
        );
        assert_eq!(
            call(&app, "GET", "/api/v1/modules/m/items/7", Some("k-read"))
                .await
                .1,
            "item 7"
        );
        assert_eq!(
            call(
                &app,
                "GET",
                "/api/v1/modules/m/files/a/b.txt",
                Some("k-read")
            )
            .await
            .1,
            "file a/b.txt"
        );
        // Built-ins keep their own behaviour.
        let (st, body) = call(&app, "GET", "/health", None).await;
        assert_eq!(st, StatusCode::OK);
        assert!(body.contains("\"subsystems\""), "{body}");
        assert_ne!(
            call(&app, "POST", "/api/v1/query", Some("k-admin")).await.1,
            "module-query"
        );
        // Nothing outside the prefix.
        assert_eq!(
            call(&app, "GET", "/api/v1/ping", Some("k-read")).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(&app, "GET", "/modules/m/health", Some("k-read"))
                .await
                .0,
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn a_panicking_handler_is_a_500_in_the_audit_log_and_the_server_lives() {
        async fn boom() -> &'static str {
            panic!("boom")
        }
        let router = Router::new()
            .route("/boom", get(boom))
            .route("/ok", get(|| async { "ok" }));
        let auth = auth();
        let log = auth.audit_log().cloned().unwrap();
        let app = app(vec![module("m", router)], Some(auth)).await;
        assert_eq!(
            call(&app, "GET", "/api/v1/modules/m/boom", Some("k-read"))
                .await
                .0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(
            call(&app, "GET", "/api/v1/modules/m/ok", Some("k-read"))
                .await
                .1,
            "ok"
        );
        let rows = log.query_since("1970-01-01", None).unwrap();
        assert!(rows
            .iter()
            .any(|r| r.path == "/api/v1/modules/m/boom" && r.status == 500));
    }

    #[tokio::test]
    async fn module_routes_are_classified_by_method_by_the_leader_layer() {
        // Node 2 of a cluster whose bootstrap node (the lowest id) is down never gets a leader: a
        // write (any POST on a module route) is refused with `no_leader`, a GET is served locally.
        let mut coordinator =
            ecphoria_cluster::ClusterCoordinator::new(ecphoria_cluster::ClusterConfig {
                enabled: true,
                node_id: 2,
                listen: "127.0.0.1:0".into(),
                peers: vec!["1@http://127.0.0.1:1".into(), "2@http://127.0.0.1:2".into()],
                data_dir: ":memory:".into(),
                ..Default::default()
            });
        coordinator.start_raft(engine().await).await.unwrap();
        let coordinator = Arc::new(tokio::sync::RwLock::new(coordinator));
        let cluster =
            crate::cluster::leader_forward::ClusterState::new(coordinator, Default::default());
        let router = Router::new()
            .route("/read", get(|| async { "local" }))
            .route("/write", post(|| async { "local" }))
            .route("/query", post(|| async { "local" }));
        let app = router_with_engine_auth_and_modules(
            engine().await,
            None,
            Some(cluster),
            None,
            &crate::server::GatewayConfig::default(),
            vec![module("m", router)],
        )
        .unwrap();
        assert_eq!(
            call(&app, "GET", "/api/v1/modules/m/read", None).await.1,
            "local"
        );
        for path in ["/api/v1/modules/m/write", "/api/v1/modules/m/query"] {
            let (st, body) = call(&app, "POST", path, None).await;
            assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE, "{path}");
            assert!(body.contains("no_leader"));
        }
    }

    #[tokio::test]
    async fn health_lists_modules_only_when_there_are_some() {
        let with = app(
            vec![
                module("example", Router::new()),
                module("crm", Router::new()),
            ],
            None,
        )
        .await;
        let (_, body) = call(&with, "GET", "/health", None).await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            v["modules"],
            serde_json::json!([
                {"name": "example", "version": "0.1.0"},
                {"name": "crm", "version": "0.1.0"}
            ])
        );
        let without = app(vec![], None).await;
        let (_, body) = call(&without, "GET", "/health", None).await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(v.get("modules").is_none());
    }
}
