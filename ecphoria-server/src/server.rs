//! Starting and stopping the server: the wiring behind `ecphoria-server`, without the
//! process-global parts (tracing subscriber, Prometheus recorder, signals).

use std::net::SocketAddr;
use std::sync::Arc;

use ecphoria_core::EcphoriaEngine;
use ecphoria_gateway::GatewayServer;
use metrics_exporter_prometheus::PrometheusHandle;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;

use crate::banner;
use crate::config::ServerConfig;
use crate::error::{Error, Result};
use crate::modules::{self, Module, ModuleContext};

/// Entry point of the library, see [`Server::start`].
pub struct Server;

/// A started server. Dropping it without calling [`RunningServer::shutdown`] leaves it running.
pub struct RunningServer {
    parts: Parts,
    http_addr: SocketAddr,
}

/// The steps a shutdown went through, in order (`tiering`, `coordinator`, `gateway`, `modules`,
/// `persist`, `loops`). A step that had nothing to stop (no module, a failed start) is absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShutdownReport {
    pub steps: Vec<&'static str>,
}

/// Everything started so far, so that a failure at any point stops exactly that.
struct Parts {
    engine: Arc<EcphoriaEngine>,
    tiering: Option<ecphoria_core::storage::tiering::TieringHandle>,
    coordinator: Option<Arc<RwLock<ecphoria_cluster::ClusterCoordinator>>>,
    gateway: Option<GatewayServer>,
    modules: Vec<Box<dyn Module>>,
    modules_started: bool,
    /// Background loops, aborted last so several servers in one process leak no task.
    loops: Vec<JoinHandle<()>>,
}

impl Server {
    /// Start the engine, the background loops, the cluster, every module, then the listeners.
    ///
    /// Order: validate the module names (nothing is opened yet) → engine → loops → cluster →
    /// `Module::start` of each module → `Module::routes` of each → gateway. Modules start before any
    /// listener is bound: there is never a server running without a module it was built with. A
    /// failure at any point stops what had started and returns `Err`; no listener stays bound.
    ///
    /// `prometheus` is the handle served at `/metrics`; installing the recorder is the caller's
    /// business (it is global to the process).
    pub async fn start(
        server_config: ServerConfig,
        modules: Vec<Box<dyn Module>>,
        prometheus: Option<PrometheusHandle>,
    ) -> Result<RunningServer> {
        modules::validate(&modules)?;

        let engine = Arc::new(EcphoriaEngine::new(server_config.core.clone()).await?);
        let mut parts = Parts {
            engine: engine.clone(),
            tiering: None,
            coordinator: None,
            gateway: None,
            modules,
            modules_started: false,
            loops: Vec::new(),
        };
        // Multimodal: wire the basic image embedder so image/* attachments become searchable by image.
        #[cfg(feature = "embed-image")]
        {
            engine.set_image_embedding(std::sync::Arc::new(
                ecphoria_core::embedding::image_basic::HistogramImageEmbedding,
            ));
            tracing::info!(
                "image embedding enabled (histogram) — image attachments are searchable"
            );
        }

        // Start background tiering manager (retention + TTL cleanup)
        let (tiering_mgr, tiering_handle) =
            ecphoria_core::storage::tiering::TieringManager::new(3600);
        parts
            .loops
            .push(tokio::spawn(tiering_mgr.run(engine.clone())));
        parts.tiering = Some(tiering_handle);

        // Background reindex: embed episodic events that were appended without a vector. The Raft apply
        // path appends deterministically and leaves embedding to this local, best-effort loop, so each
        // node builds its own vector index without a non-deterministic external call inside apply (this
        // also repairs events left unembedded by a transient provider outage during inline ingest).
        {
            let engine = engine.clone();
            parts.loops.push(tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(30));
                // Persist the event semantic index at most every ~5 min (and whenever a reindex added
                // vectors), so a file-backed server doesn't lose event embeddings on a crash. A graceful
                // SIGTERM persists unconditionally (see the shutdown sequence below).
                let mut since_persist = std::time::Instant::now();
                // One page per tick, resuming where the last tick stopped: events the provider keeps
                // refusing are stepped over instead of filling every page, and the walk starts over
                // once it reaches the end of the backlog.
                let mut cursor: Option<ecphoria_core::EventCursor> = None;
                loop {
                    tick.tick().await;
                    let added = match engine.reindex_unembedded_page(cursor.as_ref(), 1000).await {
                        Ok(page) => {
                            cursor = page.next;
                            if page.indexed > 0 {
                                tracing::debug!(
                                    reindexed = page.indexed,
                                    scanned = page.scanned,
                                    "background reindex"
                                );
                            }
                            page.indexed > 0
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "background reindex failed");
                            cursor = None;
                            false
                        }
                    };
                    if added || since_persist.elapsed() >= std::time::Duration::from_secs(300) {
                        if let Err(e) = engine.persist().await {
                            tracing::warn!(error = %e, "periodic semantic-index persist failed");
                        }
                        since_persist = std::time::Instant::now();
                    }
                }
            }));
        }

        // Periodic save of the memory vector index (when it changed and either enough writes piled up
        // or enough time passed: `memory.vector.save_after_writes` / `save_interval_secs`), so a crash
        // costs a small reconcile at the next start, not a rebuild from every embedding.
        {
            let engine = engine.clone();
            parts.loops.push(tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(15));
                loop {
                    tick.tick().await;
                    if let Err(e) = engine.persist_memory_index_if_due().await {
                        tracing::warn!(error = %e, "periodic memory vector index save failed");
                    }
                }
            }));
        }

        // Start Raft cluster if enabled
        let coordinator = Arc::new(RwLock::new(ecphoria_cluster::ClusterCoordinator::new(
            server_config.cluster.clone(),
        )));
        parts.coordinator = Some(coordinator.clone());

        if server_config.cluster.enabled {
            let started = coordinator.write().await.start_raft(engine.clone()).await;
            if let Err(e) = started {
                return Err(fail(parts, e.into()).await);
            }
            // Route the agent driver's run/step writes through Raft so runs started via /agents/run
            // (and their traces) replicate and survive leader failover.
            #[cfg(feature = "agentic")]
            engine.set_run_replicator(Arc::new(ecphoria_cluster::CoordinatorRunReplicator::new(
                coordinator.clone(),
            )));
        }

        let cluster_handle = if server_config.cluster.enabled {
            Some(coordinator.clone())
        } else {
            None
        };

        // Run dispatcher: on the leader (or single-node), periodically resume agent runs orphaned by a
        // crash / leader failover — the durable-execution recovery loop. No-op without a completion
        // provider or when this node isn't the leader. A memory-only build has no runs to resume, and
        // does not spawn the loop at all.
        #[cfg(feature = "agentic")]
        {
            let engine = engine.clone();
            let coord = cluster_handle.clone();
            parts.loops.push(tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(15));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tick.tick().await;
                    let is_leader = match &coord {
                        Some(c) => c.read().await.is_leader(),
                        None => true,
                    };
                    if is_leader {
                        if let Err(e) = engine.run_dispatch_once(60, 5).await {
                            tracing::warn!(error = %e, "run dispatch tick failed");
                        }
                    }
                }
            }));
        }

        // Background consolidation: on the leader, periodically forget decayed memories (the
        // "sleep-time" forgetting job). Off unless `memory.cognition.decay_interval_secs > 0`. In
        // cluster mode the forget-set is computed on the leader and replicated via `MemoryExpire`, so
        // every node forgets the identical rows (no failover divergence); single-node applies locally.
        {
            let decay_interval = engine.config().memory.cognition.decay_interval_secs;
            if decay_interval > 0 {
                let engine = engine.clone();
                let coord = cluster_handle.clone();
                parts.loops.push(tokio::spawn(async move {
                    let mut tick =
                        tokio::time::interval(std::time::Duration::from_secs(decay_interval));
                    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop {
                        tick.tick().await;
                        let is_leader = match &coord {
                            Some(c) => c.read().await.is_leader(),
                            None => true,
                        };
                        if !is_leader {
                            continue;
                        }
                        match &coord {
                            // Cluster: compute the forget-set on the leader, replicate via Raft.
                            Some(c) => {
                                match engine.memory_decay_plan().await {
                                    Ok(ids) if !ids.is_empty() => {
                                        let req =
                                    ecphoria_cluster::raft::types::AppRequest::MemoryExpire { ids };
                                        if let Err(e) = c.read().await.client_write(req).await {
                                            tracing::warn!(error = %e, "decay replication failed");
                                        }
                                    }
                                    Ok(_) => {}
                                    Err(e) => tracing::warn!(error = %e, "decay plan failed"),
                                }
                            }
                            // Single node: apply locally.
                            None => {
                                if let Err(e) = engine.memory_enforce_decay().await {
                                    tracing::warn!(error = %e, "memory decay tick failed");
                                }
                            }
                        }
                    }
                }));
            }
        }

        // Modules start now: the engine answers, no listener is open.
        let config = Arc::new(server_config.clone());
        let ctx = ModuleContext::new(engine.clone(), config);
        if let Err(e) = modules::start_all(&parts.modules, &ctx).await {
            // `start_all` already stopped the modules that had started.
            return Err(fail(parts, e).await);
        }
        parts.modules_started = !parts.modules.is_empty();
        let routes = modules::collect_routes(&parts.modules, &ctx);

        let gateway = GatewayServer::start_with_modules(
            engine.clone(),
            server_config.gateway.clone(),
            prometheus,
            cluster_handle,
            routes,
        )
        .await;
        let gateway = match gateway {
            Ok(g) => g,
            Err(e) => return Err(fail(parts, e.into()).await),
        };
        let http_addr = gateway.http_addr();
        parts.gateway = Some(gateway);

        banner::print_ready(&server_config.gateway, engine.config());

        Ok(RunningServer { parts, http_addr })
    }
}

/// Stop what a failed start had started, then hand the error back.
async fn fail(mut parts: Parts, error: Error) -> Error {
    // A module whose `start` failed was rolled back by `start_all`; only a fully started set is
    // stopped here (gateway refused to start).
    let (_, result) = parts.teardown().await;
    if let Err(e) = result {
        tracing::warn!(error = %e, "teardown after a failed start did not complete cleanly");
    }
    error
}

impl Parts {
    /// The stop sequence: tiering → coordinator → gateway → modules (reverse order) → index
    /// persist → background loops. Every step runs; the first error is returned at the end.
    async fn teardown(&mut self) -> (ShutdownReport, Result<()>) {
        let mut steps = Vec::new();
        let mut first_error: Option<Error> = None;

        if let Some(tiering) = self.tiering.take() {
            tiering.shutdown();
            steps.push("tiering");
        }
        if let Some(coordinator) = self.coordinator.take() {
            if let Err(e) = coordinator.write().await.shutdown().await {
                first_error.get_or_insert(e.into());
            }
            steps.push("coordinator");
        }
        if let Some(gateway) = self.gateway.take() {
            if let Err(e) = gateway.shutdown().await {
                first_error.get_or_insert(e.into());
            }
            steps.push("gateway");
        }
        if self.modules_started {
            modules::stop_started(&self.modules).await;
            self.modules_started = false;
            steps.push("modules");
        }
        // Persist the indexes on the live Arc. `persist(&self)` (not the self-consuming
        // `shutdown`) so it can't fail on a lingering in-flight reference — the previous
        // `Arc::try_unwrap(...).shutdown()` would error ("engine still has active references") and
        // skip the save exactly when a request was still draining.
        // Nothing writes any more: save the vector indexes and leave the lexical index's
        // "complete as of this fingerprint" marker, so the next start loads instead of rebuilding.
        if let Err(e) = self.engine.persist_for_shutdown().await {
            tracing::warn!(error = %e, "failed to persist the indexes on shutdown");
        }
        steps.push("persist");
        for task in self.loops.drain(..) {
            task.abort();
        }
        steps.push("loops");

        let result = match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        };
        (ShutdownReport { steps }, result)
    }
}

impl RunningServer {
    /// Where the HTTP listener is bound (the real port when `listen` asked for 0).
    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    /// Stop everything, in the order documented on [`Parts::teardown`]. Every `Module::stop` has run
    /// before this returns and before the indexes are persisted.
    pub async fn shutdown(mut self) -> Result<ShutdownReport> {
        let (report, result) = self.parts.teardown().await;
        result.map(|()| report)
    }
}
