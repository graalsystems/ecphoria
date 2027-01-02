//! Modules that exist to be observed: they record their life cycle, fail, panic, or try to
//! escape their prefix.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ecphoria_server::axum::routing::{get, post};
use ecphoria_server::axum::Router;
use ecphoria_server::{async_trait, Module, ModuleContext, ModuleError};

pub type Events = Arc<Mutex<Vec<String>>>;

pub fn events() -> Events {
    Events::default()
}

pub fn snapshot(events: &Events) -> Vec<String> {
    events.lock().unwrap().clone()
}

/// Records `start`, `routes` and `stop`; can fail either.
pub struct Probe {
    pub name: &'static str,
    pub version: &'static str,
    pub events: Events,
    pub fail_start: Option<&'static str>,
    pub fail_stop: Option<&'static str>,
    /// `stop` never returns (the server must give up after its bound).
    pub hang_stop: bool,
}

impl Probe {
    pub fn new(name: &'static str, events: &Events) -> Self {
        Self {
            name,
            version: "1.0.0",
            events: events.clone(),
            fail_start: None,
            fail_stop: None,
            hang_stop: false,
        }
    }

    fn record(&self, what: &str) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{what} {}", self.name));
    }
}

#[async_trait]
impl Module for Probe {
    fn name(&self) -> &str {
        self.name
    }
    fn version(&self) -> &str {
        self.version
    }
    fn routes(&self, _ctx: &ModuleContext) -> Router {
        self.record("routes");
        Router::new()
    }
    async fn start(&self, _ctx: &ModuleContext) -> Result<(), ModuleError> {
        self.record("start");
        match self.fail_start {
            Some(why) => Err(why.into()),
            None => Ok(()),
        }
    }
    async fn stop(&self) -> Result<(), ModuleError> {
        self.record("stop");
        if self.hang_stop {
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
        match self.fail_stop {
            Some(why) => Err(why.into()),
            None => Ok(()),
        }
    }
}

/// In `start`: connects to the HTTP port (must be refused), queries the engine, writes a memory.
pub struct StartProbe {
    pub http_port: u16,
    pub events: Events,
}

#[async_trait]
impl Module for StartProbe {
    fn name(&self) -> &str {
        "startprobe"
    }
    fn version(&self) -> &str {
        "1.0.0"
    }
    async fn start(&self, ctx: &ModuleContext) -> Result<(), ModuleError> {
        self.events.lock().unwrap().push("start".into());
        let connected = tokio::net::TcpStream::connect(("127.0.0.1", self.http_port)).await;
        self.events.lock().unwrap().push(
            if connected.is_ok() {
                "accepted"
            } else {
                "refused"
            }
            .to_string(),
        );
        ctx.engine()
            .query_sql("SELECT 1 AS one")
            .await
            .map_err(ModuleError::new)?;
        self.events.lock().unwrap().push("engine-answers".into());
        use ecphoria_server::ecphoria_core::memory::cognition::{MemoryInput, MemoryScope};
        ctx.engine()
            .memory_add(MemoryInput::new(
                MemoryScope::tenant("default"),
                "written by the module at start",
            ))
            .await
            .map_err(ModuleError::new)?;
        Ok(())
    }
}

/// A handler that panics next to one that works, plus the path shapes a real module uses.
pub struct Shapes {
    pub fallback_calls: Arc<Mutex<u32>>,
}

#[async_trait]
impl Module for Shapes {
    fn name(&self) -> &str {
        "shapes"
    }
    fn version(&self) -> &str {
        "1.0.0"
    }
    fn routes(&self, _ctx: &ModuleContext) -> Router {
        use ecphoria_server::axum::extract::Path;
        async fn boom() -> &'static str {
            panic!("boom")
        }
        let calls = self.fallback_calls.clone();
        Router::new()
            .route("/boom", get(boom))
            .route("/ok", get(|| async { "ok" }))
            .route(
                "/items/{id}",
                get(|Path(id): Path<String>| async move { format!("item {id}") }),
            )
            .route(
                "/files/{*path}",
                get(|Path(p): Path<String>| async move { format!("file {p}") }),
            )
            // Module routes named like built-ins stay under the prefix.
            .route("/health", get(|| async { "module-health" }))
            .route("/query", post(|| async { "module-query" }))
            // Must never answer.
            .fallback(move || {
                let calls = calls.clone();
                async move {
                    *calls.lock().unwrap() += 1;
                    "module-fallback"
                }
            })
    }
}

/// A root wildcard overlaps the catch-all the gateway puts under the prefix: refused.
pub struct RootWildcard;

#[async_trait]
impl Module for RootWildcard {
    fn name(&self) -> &str {
        "wild"
    }
    fn version(&self) -> &str {
        "1.0.0"
    }
    fn routes(&self, _ctx: &ModuleContext) -> Router {
        Router::new().route("/{*x}", get(|| async { "x" }))
    }
}
