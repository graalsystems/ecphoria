//! Multi-node Raft integration test.
//!
//! Stands up a **real 3-node openraft cluster** — each node with its own `EcphoriaEngine` +
//! `MemStore` state machine — wired through an in-process network (so the test is deterministic
//! and port-free; the HTTP `NetworkClient` transport is covered by the single-node + unit tests).
//! Proves that a write proposed on the leader is committed via quorum and **converges on every
//! node's engine**, which is the property real HA depends on.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use openraft::error::{InstallSnapshotError, RPCError, RaftError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::storage::Adaptor;
use openraft::{Config, Raft, RaftNetwork, RaftNetworkFactory};
use parking_lot::Mutex;

use ecphoria_cluster::raft::store::MemStore;
use ecphoria_cluster::raft::types::{AppRequest, NodeId, NodeInfo, TypeConfig};
use ecphoria_core::EcphoriaEngine;

type RaftHandle = Raft<TypeConfig>;

/// Shared registry mapping node id → its Raft handle, used by the in-process network to deliver
/// RPCs directly to the target node (no sockets).
#[derive(Clone, Default)]
struct Router {
    nodes: Arc<Mutex<BTreeMap<NodeId, RaftHandle>>>,
}

impl Router {
    fn register(&self, id: NodeId, raft: RaftHandle) {
        self.nodes.lock().insert(id, raft);
    }
    /// Look up a target node. `None` if it isn't registered yet — during bootstrap a node may
    /// dial a peer that hasn't started; the caller turns that into a retryable `Unreachable`.
    fn get(&self, id: NodeId) -> Option<RaftHandle> {
        self.nodes.lock().get(&id).cloned()
    }
}

/// A network connection to one target node — dispatches each RPC straight to its Raft handler.
struct Conn {
    router: Router,
    target: NodeId,
}

fn not_registered(target: NodeId) -> Unreachable {
    Unreachable::new(&std::io::Error::new(
        std::io::ErrorKind::NotConnected,
        format!("node {target} not registered yet"),
    ))
}

impl RaftNetwork<TypeConfig> for Conn {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _o: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, NodeInfo, RaftError<NodeId>>> {
        let raft = self
            .router
            .get(self.target)
            .ok_or_else(|| RPCError::Unreachable(not_registered(self.target)))?;
        raft.append_entries(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _o: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, NodeInfo, RaftError<NodeId, InstallSnapshotError>>,
    > {
        let raft = self
            .router
            .get(self.target)
            .ok_or_else(|| RPCError::Unreachable(not_registered(self.target)))?;
        raft.install_snapshot(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _o: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, NodeInfo, RaftError<NodeId>>> {
        let raft = self
            .router
            .get(self.target)
            .ok_or_else(|| RPCError::Unreachable(not_registered(self.target)))?;
        raft.vote(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
}

struct Factory {
    router: Router,
}

impl RaftNetworkFactory<TypeConfig> for Factory {
    type Network = Conn;
    async fn new_client(&mut self, target: NodeId, _node: &NodeInfo) -> Conn {
        Conn {
            router: self.router.clone(),
            target,
        }
    }
}

async fn inmem_engine() -> Arc<EcphoriaEngine> {
    let mut c = ecphoria_core::CoreConfig::in_memory();
    c.memory.episodic.db_path = ":memory:".into();
    c.memory.state.db_path = ":memory:".into();
    c.memory.cognition.db_path = ":memory:".into();
    Arc::new(EcphoriaEngine::new(c).await.unwrap())
}

fn raft_config() -> Arc<Config> {
    Arc::new(Config {
        cluster_name: "ecphoria-test".into(),
        heartbeat_interval: 100,
        election_timeout_min: 300,
        election_timeout_max: 600,
        ..Default::default()
    })
}

#[tokio::test]
async fn three_node_cluster_replicates_and_converges() {
    let router = Router::default();
    let mut engines: BTreeMap<NodeId, Arc<EcphoriaEngine>> = BTreeMap::new();
    let mut rafts: BTreeMap<NodeId, RaftHandle> = BTreeMap::new();

    // Bring up 3 nodes, each with its own engine + state machine, sharing the in-process network.
    for id in 1..=3u64 {
        let engine = inmem_engine().await;
        let (log, sm) = Adaptor::new(MemStore::new(Some(engine.clone())));
        let raft = Raft::new(
            id,
            raft_config(),
            Factory {
                router: router.clone(),
            },
            log,
            sm,
        )
        .await
        .unwrap();
        router.register(id, raft.clone());
        engines.insert(id, engine);
        rafts.insert(id, raft);
    }

    // Bootstrap the cluster from node 1 with all three voters.
    let members: BTreeMap<NodeId, NodeInfo> = (1..=3u64)
        .map(|id| {
            (
                id,
                NodeInfo {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    rafts[&1].initialize(members).await.unwrap();

    // Wait for a leader to emerge.
    let mut leader = None;
    for _ in 0..100 {
        if let Some(l) = rafts[&1].metrics().borrow().current_leader {
            leader = Some(l);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let leader = leader.expect("a leader should be elected");
    assert!((1..=3).contains(&leader));

    // Propose an ingest + a state write on the leader (goes through real quorum commit).
    let ev = ecphoria_core::memory::episodic::Event::new("src", "e", serde_json::json!({"x": 1}));
    let ev_id = ev.id;
    rafts[&leader]
        .client_write(AppRequest::Ingest {
            events: vec![ev],
            tenant: None,
        })
        .await
        .unwrap();
    rafts[&leader]
        .client_write(AppRequest::StateSet {
            agent_id: "bot".into(),
            key: "mood".into(),
            value: serde_json::json!("happy"),
            tenant: None,
        })
        .await
        .unwrap();

    // Every node's engine must converge to the committed state.
    for id in 1..=3u64 {
        let engine = &engines[&id];
        let mut converged = false;
        for _ in 0..100 {
            let ingested = engine.event_count().await.unwrap() == 1;
            let stated = engine
                .state_get("bot", "mood")
                .await
                .unwrap()
                .map(|e| e.value == serde_json::json!("happy"))
                .unwrap_or(false);
            if ingested && stated {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            converged,
            "node {id} did not converge to the committed state"
        );

        // And it's the SAME event id everywhere (deterministic apply).
        let rows = engine.query_sql("SELECT id FROM episodic").await.unwrap();
        assert_eq!(rows[0]["id"].as_str().unwrap(), ev_id.to_string());
    }

    for raft in rafts.into_values() {
        let _ = raft.shutdown().await;
    }
}

/// End-to-end deployment path: bring up 3 `ClusterCoordinator`s from **configuration only**
/// (`peers` = `id@addr` membership) and assert the cluster forms ITSELF — the lowest-id node
/// bootstraps via `start_raft_with_network`, no manual `initialize` — then a leader write
/// converges on every node. This is what a real 3-replica deployment does.
#[tokio::test]
async fn cluster_forms_from_config_via_coordinator() {
    use ecphoria_cluster::{ClusterConfig, ClusterCoordinator};

    let router = Router::default();
    let peers: Vec<String> = (1..=3u64).map(|id| format!("{id}@mem://{id}")).collect();
    let mut engines: BTreeMap<NodeId, Arc<EcphoriaEngine>> = BTreeMap::new();
    let mut coords: Vec<ClusterCoordinator> = Vec::new();

    for id in 1..=3u64 {
        let engine = inmem_engine().await;
        let config = ClusterConfig {
            enabled: true,
            node_id: id,
            listen: "0.0.0.0:9433".into(),
            peers: peers.clone(),
            data_dir: ":memory:".into(),
            secret: None,
            tls: None,
            shards: 1,
            shard_index: 0,
            shard_base_urls: String::new(),
            peer_http: String::new(),
            peer_http_ca_path: String::new(),
        };
        let mut coord = ClusterCoordinator::new(config);
        coord
            .start_raft_with_network(
                engine.clone(),
                Factory {
                    router: router.clone(),
                },
            )
            .await
            .unwrap();
        // Register this node so peers' bootstrap/election RPCs can reach it.
        router.register(id, coord.raft().unwrap().clone());
        engines.insert(id, engine);
        coords.push(coord);
    }

    // No manual initialize: the designated coordinator forms the cluster on its own. Wait for a
    // leader to emerge (bootstrap retries until all peers are registered/reachable).
    let mut elected = false;
    for _ in 0..200 {
        if coords.iter().any(|c| c.is_leader()) {
            elected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(elected, "cluster did not elect a leader from config");

    // Propose a write on whichever node is leader.
    let leader = coords
        .iter()
        .find(|c| c.is_leader())
        .expect("a leader coordinator");
    let ev = ecphoria_core::memory::episodic::Event::new("src", "e", serde_json::json!({"y": 2}));
    leader
        .client_write(AppRequest::Ingest {
            events: vec![ev],
            tenant: None,
        })
        .await
        .unwrap();

    // Converges on every node's engine.
    for id in 1..=3u64 {
        let engine = &engines[&id];
        let mut converged = false;
        for _ in 0..100 {
            if engine.event_count().await.unwrap() == 1 {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            converged,
            "node {id} did not converge after config-driven formation"
        );
    }

    for mut c in coords {
        let _ = c.shutdown().await;
    }
}

/// Bring up a real 3-node cluster and replicate a **GraphSupersede**: seed an active edge, then
/// close it through quorum commit, and assert every node converges to the identical superseded
/// state. Proves the bi-temporal edge supersession is replication-correct on a live (in-process)
/// cluster, not just in the two-engine apply unit test.
#[tokio::test]
async fn three_node_cluster_replicates_graph_supersede() {
    let router = Router::default();
    let mut engines: BTreeMap<NodeId, Arc<EcphoriaEngine>> = BTreeMap::new();
    let mut rafts: BTreeMap<NodeId, RaftHandle> = BTreeMap::new();
    for id in 1..=3u64 {
        let engine = inmem_engine().await;
        let (log, sm) = Adaptor::new(MemStore::new(Some(engine.clone())));
        let raft = Raft::new(
            id,
            raft_config(),
            Factory {
                router: router.clone(),
            },
            log,
            sm,
        )
        .await
        .unwrap();
        router.register(id, raft.clone());
        engines.insert(id, engine);
        rafts.insert(id, raft);
    }
    let members: BTreeMap<NodeId, NodeInfo> = (1..=3u64)
        .map(|id| {
            (
                id,
                NodeInfo {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    rafts[&1].initialize(members).await.unwrap();
    let mut leader = None;
    for _ in 0..100 {
        if let Some(l) = rafts[&1].metrics().borrow().current_leader {
            leader = Some(l);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let leader = leader.expect("a leader should be elected");

    // Seed an active edge, then supersede it — both committed via quorum.
    let edge_id = uuid::Uuid::new_v4();
    let by = uuid::Uuid::new_v4();
    let at = chrono::Utc::now();
    rafts[&leader]
        .client_write(AppRequest::GraphAddEdge {
            tenant: None,
            edge: ecphoria_core::memory::cognition::Edge {
                id: edge_id,
                src: "Alice".into(),
                relation: "lives_in".into(),
                dst: "Berlin".into(),
                weight: 1.0,
                valid_from: Some(at - chrono::Duration::hours(1)),
                ..Default::default()
            },
        })
        .await
        .unwrap();
    rafts[&leader]
        .client_write(AppRequest::GraphSupersede {
            tenant: None,
            src: "Alice".into(),
            relation: "lives_in".into(),
            at,
            by: Some(by),
        })
        .await
        .unwrap();

    // Every node converges to the identical closed edge (same id, superseded, attributed to `by`).
    for id in 1..=3u64 {
        let engine = &engines[&id];
        let mut converged = false;
        for _ in 0..100 {
            let edges = engine
                .memory_neighbors("default", "Alice", 10)
                .await
                .unwrap();
            if edges.len() == 1
                && edges[0].id == edge_id
                && edges[0].state == ecphoria_core::memory::cognition::EdgeState::Superseded
                && edges[0].invalidated_by == Some(by)
            {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            converged,
            "node {id} did not converge to the superseded edge"
        );
    }

    for raft in rafts.into_values() {
        let _ = raft.shutdown().await;
    }
}

/// Replicate the agent-run ledger across a real 3-node cluster: create a run then patch it to
/// Succeeded through quorum, and assert every node converges to the identical run row. Proves the
/// agentic-platform run ledger is HA (survives failover), not single-node.
#[cfg(feature = "agentic")]
#[tokio::test]
async fn three_node_cluster_replicates_runs() {
    use ecphoria_core::runtime::{RunPatch, RunStatus};

    let router = Router::default();
    let mut engines: BTreeMap<NodeId, Arc<EcphoriaEngine>> = BTreeMap::new();
    let mut rafts: BTreeMap<NodeId, RaftHandle> = BTreeMap::new();
    for id in 1..=3u64 {
        let engine = inmem_engine().await;
        let (log, sm) = Adaptor::new(MemStore::new(Some(engine.clone())));
        let raft = Raft::new(
            id,
            raft_config(),
            Factory {
                router: router.clone(),
            },
            log,
            sm,
        )
        .await
        .unwrap();
        router.register(id, raft.clone());
        engines.insert(id, engine);
        rafts.insert(id, raft);
    }
    let members: BTreeMap<NodeId, NodeInfo> = (1..=3u64)
        .map(|id| {
            (
                id,
                NodeInfo {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    rafts[&1].initialize(members).await.unwrap();
    let mut leader = None;
    for _ in 0..100 {
        if let Some(l) = rafts[&1].metrics().borrow().current_leader {
            leader = Some(l);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let leader = leader.expect("a leader should be elected");

    // A fully-materialized run (id + timestamps fixed once on the leader), replicated via quorum.
    let now = chrono::Utc::now();
    let run = ecphoria_core::runtime::Run {
        id: uuid::Uuid::new_v4(),
        tenant_id: "default".into(),
        agent_id: Some("agent-x".into()),
        parent_run_id: None,
        status: RunStatus::Pending,
        input: serde_json::json!({"q": "hi"}),
        result: serde_json::Value::Null,
        error: None,
        cursor: serde_json::Value::Null,
        created_at: now,
        updated_at: now,
        started_at: None,
        ended_at: None,
    };
    rafts[&leader]
        .client_write(AppRequest::RunCreate { run: run.clone() })
        .await
        .unwrap();
    rafts[&leader]
        .client_write(AppRequest::RunUpdate {
            id: run.id,
            patch: RunPatch {
                status: Some(RunStatus::Succeeded),
                result: Some(serde_json::json!({"ok": true})),
                ..Default::default()
            },
            updated_at: now + chrono::Duration::seconds(1),
        })
        .await
        .unwrap();

    // Every node converges to the identical succeeded run.
    for id in 1..=3u64 {
        let engine = &engines[&id];
        let mut converged = false;
        for _ in 0..100 {
            if let Some(r) = engine.run_get(run.id).await.unwrap() {
                if r.status == RunStatus::Succeeded
                    && r.result == serde_json::json!({"ok": true})
                    && r.agent_id.as_deref() == Some("agent-x")
                {
                    converged = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(converged, "node {id} did not converge to the succeeded run");
    }

    for raft in rafts.into_values() {
        let _ = raft.shutdown().await;
    }
}

/// Documents over Raft: the leader plans, the rows travel as `MemoryUpsert`, and every node
/// applies them. An in-place permission change, a content-free ACL update and an expiry must
/// leave every follower serving exactly what the leader serves.
#[tokio::test]
async fn three_node_cluster_replicates_documents() {
    use ecphoria_core::engine::{DocumentBatchItem, DocumentFacetsIn, DocumentFilters};
    use ecphoria_core::memory::cognition::MemoryScope;

    const MD: &str =
        "# Runbook\n\nIntro about the quorum lease.\n\n## Failover\n\nPromote the standby.\n";
    let scope = MemoryScope::tenant("acme");
    let item = |acl: Option<Vec<String>>, container: &str| DocumentBatchItem {
        path: "c/1".into(),
        content: MD.into(),
        valid_from: None,
        acl,
        facets: DocumentFacetsIn {
            source: Some("confluence".into()),
            container: Some(container.into()),
            ..Default::default()
        },
        metadata: serde_json::json!({}),
    };
    let who = |s: &str| vec![s.to_string()];

    let router = Router::default();
    let mut engines: BTreeMap<NodeId, Arc<EcphoriaEngine>> = BTreeMap::new();
    let mut rafts: BTreeMap<NodeId, RaftHandle> = BTreeMap::new();
    for id in 1..=3u64 {
        let engine = inmem_engine().await;
        let (log, sm) = Adaptor::new(MemStore::new(Some(engine.clone())));
        let raft = Raft::new(
            id,
            raft_config(),
            Factory {
                router: router.clone(),
            },
            log,
            sm,
        )
        .await
        .unwrap();
        router.register(id, raft.clone());
        engines.insert(id, engine);
        rafts.insert(id, raft);
    }
    let members: BTreeMap<NodeId, NodeInfo> = (1..=3u64)
        .map(|id| {
            (
                id,
                NodeInfo {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    rafts[&1].initialize(members).await.unwrap();
    let mut leader = None;
    for _ in 0..100 {
        if let Some(l) = rafts[&1].metrics().borrow().current_leader {
            leader = Some(l);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let leader = leader.expect("a leader should be elected");
    let le = &engines[&leader];

    let ship = |rows: Vec<_>| {
        let raft = rafts[&leader].clone();
        async move {
            raft.client_write(AppRequest::MemoryUpsert { rows })
                .await
                .unwrap();
        }
    };
    // What each node answers for a principal: (hits, container of the first hit).
    let answer = |e: Arc<EcphoriaEngine>, p: &'static str| {
        let scope = scope.clone();
        async move {
            let v = e.acl_view("acme", &[p.to_string()]);
            let r = e
                .document_search(&scope, "kb", "quorum", 10, &v, &DocumentFilters::default())
                .await
                .unwrap();
            r.hits.len()
        }
    };
    let converge = |want: Vec<(&'static str, usize)>| {
        let engines = engines.clone();
        async move {
            for (id, e) in &engines {
                let mut ok = false;
                for _ in 0..100 {
                    let mut all = true;
                    for (p, n) in &want {
                        if answer(e.clone(), p).await != *n {
                            all = false;
                        }
                    }
                    if all {
                        ok = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                assert!(ok, "node {id} did not converge on {want:?}");
            }
        }
    };

    // 1. A new restricted document.
    let plan = le
        .document_plan_batch(&scope, "kb", None, vec![item(Some(who("user:a")), "ENG")])
        .await
        .unwrap();
    assert!(plan.errors.is_empty());
    ship(plan.groups.into_iter().flatten().collect()).await;
    converge(vec![("user:a", 1), ("user:b", 0)]).await;

    // 2. Same text, another audience and container: an in-place update, no vectors shipped.
    let plan = le
        .document_plan_batch(&scope, "kb", None, vec![item(Some(who("user:b")), "OPS")])
        .await
        .unwrap();
    assert_eq!(plan.results[0].updated, 2);
    ship(plan.groups.into_iter().flatten().collect()).await;
    converge(vec![("user:a", 0), ("user:b", 1)]).await;

    // 3. A permissions-only update.
    let (rows, _) = le
        .document_set_acl_plan(&scope, "kb", &[("c/1".into(), Some(who("user:c")))])
        .await
        .unwrap();
    ship(rows).await;
    converge(vec![("user:a", 0), ("user:b", 0), ("user:c", 1)]).await;

    // 4. Expiry.
    let (rows, n) = le
        .document_expire_plan(&scope, "kb", &["c/1".into()])
        .await
        .unwrap();
    assert_eq!(n, 2);
    ship(rows).await;
    converge(vec![("user:c", 0)]).await;

    for raft in rafts.into_values() {
        let _ = raft.shutdown().await;
    }
}

/// The write path of the legacy `POST /api/v1/documents` (a one-item batch with no project, planned
/// by the leader and shipped as `MemoryUpsert`, exactly what the gateway handler does): every node
/// ends with the sections, a re-ingest confirms without a new row, a changed section supersedes on
/// all of them. The harness drives engines and Raft, not the HTTP handler, so this is the level at
/// which the existing batch test works too; the handler itself is covered in the gateway tests.
#[tokio::test]
async fn three_node_cluster_replicates_the_legacy_single_document_write() {
    use ecphoria_core::engine::{DocumentBatchItem, DocumentFacetsIn};
    use ecphoria_core::memory::cognition::MemoryScope;

    const MD: &str =
        "# Runbook\n\nIntro about the quorum lease.\n\n## Failover\n\nPromote the standby.\n";
    let scope = MemoryScope::tenant("acme");
    let item = |content: &str| DocumentBatchItem {
        path: "docs/legacy.md".into(),
        content: content.into(),
        valid_from: None,
        acl: None,
        facets: DocumentFacetsIn::default(),
        metadata: serde_json::json!({}),
    };

    let router = Router::default();
    let mut engines: BTreeMap<NodeId, Arc<EcphoriaEngine>> = BTreeMap::new();
    let mut rafts: BTreeMap<NodeId, RaftHandle> = BTreeMap::new();
    for id in 1..=3u64 {
        let engine = inmem_engine().await;
        let (log, sm) = Adaptor::new(MemStore::new(Some(engine.clone())));
        let raft = Raft::new(
            id,
            raft_config(),
            Factory {
                router: router.clone(),
            },
            log,
            sm,
        )
        .await
        .unwrap();
        router.register(id, raft.clone());
        engines.insert(id, engine);
        rafts.insert(id, raft);
    }
    let members: BTreeMap<NodeId, NodeInfo> = (1..=3u64)
        .map(|id| {
            (
                id,
                NodeInfo {
                    addr: format!("mem://{id}"),
                },
            )
        })
        .collect();
    rafts[&1].initialize(members).await.unwrap();
    let mut leader = None;
    for _ in 0..100 {
        if let Some(l) = rafts[&1].metrics().borrow().current_leader {
            leader = Some(l);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let leader = leader.expect("a leader should be elected");
    let le = &engines[&leader];

    // Active sections of the document on every node, by content.
    let converge = |want: Vec<&'static str>| {
        let engines = engines.clone();
        let scope = scope.clone();
        async move {
            for (id, e) in &engines {
                let mut ok = false;
                for _ in 0..100 {
                    // A section's content carries its heading trail, so match on containment.
                    let got: Vec<String> = e
                        .memory_all(&scope, 100)
                        .await
                        .unwrap()
                        .into_iter()
                        .filter(|m| m.mem_type == "chunk" && m.project.is_none())
                        .map(|m| m.content)
                        .collect();
                    if got.len() == want.len()
                        && want.iter().all(|w| got.iter().any(|g| g.contains(w)))
                    {
                        ok = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                assert!(ok, "node {id} did not converge on {want:?}");
            }
        }
    };
    let ship = |rows: Vec<_>| {
        let raft = rafts[&leader].clone();
        async move {
            raft.client_write(AppRequest::MemoryUpsert { rows })
                .await
                .unwrap();
        }
    };

    // 1. First ingest: two sections inserted, present on all three nodes.
    let plan = le
        .document_plan_batch(&scope, "", None, vec![item(MD)])
        .await
        .unwrap();
    assert!(plan.errors.is_empty());
    assert_eq!(plan.results[0].inserted, 2);
    ship(plan.groups.into_iter().flatten().collect()).await;
    converge(vec![
        "Intro about the quorum lease.",
        "Promote the standby.",
    ])
    .await;

    // 2. The same content again: confirmed, no row to ship.
    let plan = le
        .document_plan_batch(&scope, "", None, vec![item(MD)])
        .await
        .unwrap();
    assert_eq!(
        (plan.results[0].confirmed, plan.results[0].inserted),
        (2, 0)
    );
    assert_eq!(plan.rows().count(), 0);

    // 3. One section changes: it supersedes on every node.
    let changed = MD.replace(
        "Promote the standby.",
        "Promote the standby and fence the leader.",
    );
    let plan = le
        .document_plan_batch(&scope, "", None, vec![item(&changed)])
        .await
        .unwrap();
    assert_eq!(
        (plan.results[0].superseded, plan.results[0].confirmed),
        (1, 1)
    );
    ship(plan.groups.into_iter().flatten().collect()).await;
    converge(vec![
        "Intro about the quorum lease.",
        "Promote the standby and fence the leader.",
    ])
    .await;

    for raft in rafts.into_values() {
        let _ = raft.shutdown().await;
    }
}
