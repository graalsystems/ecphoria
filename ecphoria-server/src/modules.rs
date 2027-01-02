//! Add-on modules: compiled-in extensions that add HTTP routes and background work to the server.
//!
//! A module is trusted code: it runs with the privileges of the process and holds the engine. What
//! the server protects is the network boundary: a module's routes sit behind the same
//! authentication, tenant, rate-limit and audit layers as the built-in ones.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use ecphoria_core::EcphoriaEngine;
use ecphoria_gateway::ModuleRoutes;

use crate::config::ServerConfig;
use crate::error::{Error, Result};

/// How long `Module::stop` may take before the server gives up on it and goes on.
pub const STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// What a module receives: the engine and the effective configuration. Not the cluster
/// coordinator.
#[derive(Clone)]
pub struct ModuleContext {
    engine: Arc<EcphoriaEngine>,
    config: Arc<ServerConfig>,
}

impl ModuleContext {
    pub(crate) fn new(engine: Arc<EcphoriaEngine>, config: Arc<ServerConfig>) -> Self {
        Self { engine, config }
    }

    /// The engine. In cluster mode, writes made through it are **node-local**: the built-in
    /// handlers replicate through Raft, a module's own writes do not.
    pub fn engine(&self) -> &Arc<EcphoriaEngine> {
        &self.engine
    }

    pub fn config(&self) -> &ServerConfig {
        &self.config
    }
}

/// Why a module failed to start or stop.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ModuleError(pub String);

impl ModuleError {
    pub fn new(message: impl std::fmt::Display) -> Self {
        Self(message.to_string())
    }
}

impl From<&str> for ModuleError {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl From<String> for ModuleError {
    fn from(s: String) -> Self {
        Self(s)
    }
}

/// An add-on compiled into the server.
///
/// Order of events: `start` of every module (registration order), then `routes` of every module,
/// then the listeners open. On shutdown, `stop` runs in reverse registration order. A module whose
/// `start` fails stops the server from starting.
#[async_trait::async_trait]
pub trait Module: Send + Sync + 'static {
    /// `^[a-z][a-z0-9-]{0,31}$`, unique. The module's routes live under `/api/v1/modules/<name>`.
    fn name(&self) -> &str;

    fn version(&self) -> &str;

    /// Routes, relative to `/api/v1/modules/<name>`. Called once, after every module started.
    /// The router's own `.fallback(..)` is ignored: an unknown path answers the standard 404.
    fn routes(&self, _ctx: &ModuleContext) -> Router {
        Router::new()
    }

    /// Start background work. The engine is ready; no listener is open yet.
    async fn start(&self, _ctx: &ModuleContext) -> std::result::Result<(), ModuleError> {
        Ok(())
    }

    /// Stop with the server, after the listeners closed. Bounded by [`STOP_TIMEOUT`]; an error or a
    /// timeout is logged and shutdown goes on.
    async fn stop(&self) -> std::result::Result<(), ModuleError> {
        Ok(())
    }
}

/// Names must be valid and unique. Runs before anything is opened.
pub(crate) fn validate(modules: &[Box<dyn Module>]) -> Result<()> {
    let mut seen = HashSet::new();
    for m in modules {
        ecphoria_gateway::rest::modules::validate_module_name(m.name())?;
        if !seen.insert(m.name().to_string()) {
            return Err(ecphoria_gateway::ModuleMountError::Duplicate(m.name().to_string()).into());
        }
    }
    Ok(())
}

/// Start every module in order. On the first failure, the ones already started are stopped in
/// reverse order and the error is returned; `routes` was not called for any module.
pub(crate) async fn start_all(modules: &[Box<dyn Module>], ctx: &ModuleContext) -> Result<()> {
    for (i, m) in modules.iter().enumerate() {
        tracing::info!(module = m.name(), version = m.version(), "starting module");
        if let Err(source) = m.start(ctx).await {
            stop_started(&modules[..i]).await;
            return Err(Error::ModuleStart {
                name: m.name().to_string(),
                version: m.version().to_string(),
                source,
            });
        }
    }
    Ok(())
}

/// The routes of every module, in registration order.
pub(crate) fn collect_routes(
    modules: &[Box<dyn Module>],
    ctx: &ModuleContext,
) -> Vec<ModuleRoutes> {
    modules
        .iter()
        .map(|m| ModuleRoutes {
            name: m.name().to_string(),
            version: m.version().to_string(),
            router: m.routes(ctx),
        })
        .collect()
}

/// Stop the given (started) modules in reverse order, each bounded by [`STOP_TIMEOUT`]. Never
/// fails: an error or a timeout is a warning.
pub(crate) async fn stop_started(started: &[Box<dyn Module>]) {
    for m in started.iter().rev() {
        match tokio::time::timeout(STOP_TIMEOUT, m.stop()).await {
            Ok(Ok(())) => tracing::info!(module = m.name(), "module stopped"),
            Ok(Err(e)) => tracing::warn!(module = m.name(), error = %e, "module failed to stop"),
            Err(_) => tracing::warn!(
                module = m.name(),
                timeout = ?STOP_TIMEOUT,
                "module did not stop in time; going on"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    type Log = Arc<Mutex<Vec<String>>>;

    struct Fake {
        name: &'static str,
        log: Log,
        fail_start: bool,
        fail_stop: bool,
        hang_stop: bool,
    }

    fn fake(name: &'static str, log: &Log) -> Fake {
        Fake {
            name,
            log: log.clone(),
            fail_start: false,
            fail_stop: false,
            hang_stop: false,
        }
    }

    #[async_trait::async_trait]
    impl Module for Fake {
        fn name(&self) -> &str {
            self.name
        }
        fn version(&self) -> &str {
            "1.2.3"
        }
        fn routes(&self, _: &ModuleContext) -> Router {
            self.log
                .lock()
                .unwrap()
                .push(format!("routes {}", self.name));
            Router::new()
        }
        async fn start(&self, _: &ModuleContext) -> std::result::Result<(), ModuleError> {
            self.log
                .lock()
                .unwrap()
                .push(format!("start {}", self.name));
            if self.fail_start {
                return Err("disk full".into());
            }
            Ok(())
        }
        async fn stop(&self) -> std::result::Result<(), ModuleError> {
            self.log.lock().unwrap().push(format!("stop {}", self.name));
            if self.hang_stop {
                std::future::pending::<()>().await;
            }
            if self.fail_stop {
                return Err("stuck".into());
            }
            Ok(())
        }
    }

    async fn ctx() -> ModuleContext {
        let engine = EcphoriaEngine::new(ecphoria_core::CoreConfig::in_memory())
            .await
            .unwrap();
        ModuleContext::new(Arc::new(engine), Arc::new(ServerConfig::default()))
    }

    fn boxed(modules: Vec<Fake>) -> Vec<Box<dyn Module>> {
        modules.into_iter().map(|m| Box::new(m) as _).collect()
    }

    fn entries(log: &Log) -> Vec<String> {
        log.lock().unwrap().clone()
    }

    #[test]
    fn invalid_and_duplicate_names_are_refused_naming_the_module() {
        let log = Log::default();
        for bad in ["Bad_Name", "", &"a".repeat(33)] {
            // Leaked for the 'static name; a test only.
            let name: &'static str = Box::leak(bad.to_string().into_boxed_str());
            let err = validate(&boxed(vec![fake(name, &log)]))
                .unwrap_err()
                .to_string();
            assert!(err.contains(&format!("{bad:?}")), "{err}");
        }
        let err = validate(&boxed(vec![fake("crm", &log), fake("crm", &log)]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("crm"), "{err}");
        assert!(entries(&log).is_empty(), "validation starts nothing");
    }

    #[tokio::test]
    async fn start_in_order_routes_after_the_last_start_stop_in_reverse() {
        let log = Log::default();
        let modules = boxed(vec![fake("a", &log), fake("b", &log), fake("c", &log)]);
        let ctx = ctx().await;
        start_all(&modules, &ctx).await.unwrap();
        let routes = collect_routes(&modules, &ctx);
        assert_eq!(
            routes.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
        stop_started(&modules).await;
        assert_eq!(
            entries(&log),
            [
                "start a", "start b", "start c", "routes a", "routes b", "routes c", "stop c",
                "stop b", "stop a"
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_start_rolls_back_the_started_and_collects_no_routes() {
        let log = Log::default();
        let mut b = fake("b", &log);
        b.fail_start = true;
        let modules = boxed(vec![fake("a", &log), b, fake("c", &log)]);
        let err = start_all(&modules, &ctx().await)
            .await
            .unwrap_err()
            .to_string();
        for part in ["\"b\"", "1.2.3", "disk full"] {
            assert!(err.contains(part), "{err}");
        }
        assert_eq!(entries(&log), ["start a", "start b", "stop a"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failing_or_hanging_stop_does_not_stop_the_others() {
        let log = Log::default();
        let mut b = fake("b", &log);
        b.fail_stop = true;
        let mut c = fake("c", &log);
        c.hang_stop = true;
        let modules = boxed(vec![fake("a", &log), b, c]);
        // Paused time: the 10 s bound elapses without sleeping.
        stop_started(&modules).await;
        assert_eq!(entries(&log), ["stop c", "stop b", "stop a"]);
    }
}
