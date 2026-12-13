//! Real-socket gRPC transport test.
//!
//! Brings up a 3-node cluster on real `127.0.0.1:<port>` addresses using the **production**
//! path — `ClusterCoordinator::start_raft`, which wires the gRPC network factory AND serves each
//! node's Raft instance over gRPC on `cluster.listen`. Proves the cluster forms from config and a
//! leader write converges on every node **over real HTTP/2 sockets** (and that the Raft server
//! binds the address peers actually dial — the port the old HTTP transport got wrong).

use std::sync::Arc;
use std::time::{Duration, Instant};

use ecphoria_cluster::raft::types::AppRequest;
use ecphoria_cluster::{ClusterConfig, ClusterCoordinator};
use ecphoria_core::EcphoriaEngine;

async fn inmem_engine() -> Arc<EcphoriaEngine> {
    let mut c = ecphoria_core::CoreConfig::in_memory();
    c.memory.episodic.db_path = ":memory:".into();
    c.memory.state.db_path = ":memory:".into();
    c.memory.cognition.db_path = ":memory:".into();
    Arc::new(EcphoriaEngine::new(c).await.unwrap())
}

/// How long a three-node cluster gets to elect a leader, and a committed write to reach every
/// node. Both are deadlines rather than iteration counts: `for _ in 0..100` with a 100 ms sleep
/// reads like ten seconds but buys less, because each turn also pays for the check itself — on a
/// two-core hosted runner, enough less to fail for no reason. These budgets are deliberately
/// generous; they only cost time when something is genuinely broken.
const ELECTION_BUDGET: Duration = Duration::from_secs(30);
const CONVERGENCE_BUDGET: Duration = Duration::from_secs(30);

/// Grab an ephemeral localhost port, then release it for the coordinator to bind.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_grpc_cluster_replicates_over_sockets() {
    let ports: Vec<u16> = (0..3).map(|_| free_port()).collect();
    // Full voter membership as `id@http://addr` (incl. self), exactly like the Helm config.
    let peers: Vec<String> = ports
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{}@http://127.0.0.1:{}", i + 1, p))
        .collect();

    let mut engines = Vec::new();
    let mut coords: Vec<ClusterCoordinator> = Vec::new();
    for (i, port) in ports.iter().enumerate() {
        let engine = inmem_engine().await;
        let config = ClusterConfig {
            enabled: true,
            node_id: (i + 1) as u64,
            listen: format!("127.0.0.1:{port}"),
            peers: peers.clone(),
            data_dir: ":memory:".into(),
            // Exercise inter-node auth end-to-end: every node presents this Bearer token over gRPC.
            secret: Some("test-cluster-secret".into()),
            tls: None,
            shards: 1,
            shard_index: 0,
            shard_base_urls: String::new(),
            peer_http: String::new(),
            peer_http_ca_path: String::new(),
        };
        let mut coord = ClusterCoordinator::new(config);
        // Production path: gRPC network factory + gRPC server bound to cluster.listen.
        coord.start_raft(engine.clone()).await.unwrap();
        engines.push(engine);
        coords.push(coord);
    }

    // Wait for a leader to emerge over real gRPC (production timings: election ≤3s + bootstrap retry).
    let mut elected = false;
    let deadline = Instant::now() + ELECTION_BUDGET;
    while Instant::now() < deadline {
        if coords.iter().any(|c| c.is_leader()) {
            elected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        elected,
        "cluster did not elect a leader over gRPC in {ELECTION_BUDGET:?}"
    );

    // Propose a write on the leader.
    let leader = coords
        .iter()
        .find(|c| c.is_leader())
        .expect("a leader coordinator");
    let ev = ecphoria_core::memory::episodic::Event::new("grpc", "e", serde_json::json!({"z": 9}));
    leader
        .client_write(AppRequest::Ingest {
            events: vec![ev],
            tenant: None,
        })
        .await
        .unwrap();

    // The committed write must converge on every node's engine — over real sockets.
    for (i, engine) in engines.iter().enumerate() {
        let mut converged = false;
        let deadline = Instant::now() + CONVERGENCE_BUDGET;
        while Instant::now() < deadline {
            if engine.event_count().await.unwrap() == 1 {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            converged,
            "node {} did not converge over gRPC in {:?} — it holds {} event(s), expected 1",
            i + 1,
            CONVERGENCE_BUDGET,
            engine.event_count().await.unwrap()
        );
    }

    for mut c in coords {
        let _ = c.shutdown().await;
    }
}

/// Write one shared self-signed cert (SAN "ecphoria") + key, reused as the CA, and return a TLS config
/// pointing at them (mutual TLS — every node presents and trusts the same identity).
fn shared_tls(dir: &std::path::Path) -> ecphoria_cluster::config::RaftTlsConfig {
    let cert = rcgen::generate_simple_self_signed(vec!["ecphoria".to_string()]).unwrap();
    let cert_path = dir.join("node.pem");
    let key_path = dir.join("node.key");
    let ca_path = dir.join("ca.pem");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.key_pair.serialize_pem()).unwrap();
    std::fs::write(&ca_path, cert.cert.pem()).unwrap(); // self-signed: cert is its own CA
    ecphoria_cluster::config::RaftTlsConfig {
        cert_path: cert_path.to_string_lossy().into(),
        key_path: key_path.to_string_lossy().into(),
        ca_path: Some(ca_path.to_string_lossy().into()),
        domain: "ecphoria".into(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_grpc_cluster_replicates_over_mtls() {
    let dir = tempfile::tempdir().unwrap();
    let tls = shared_tls(dir.path());

    let ports: Vec<u16> = (0..3).map(|_| free_port()).collect();
    // TLS requires the `https://` scheme on peer addresses.
    let peers: Vec<String> = ports
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{}@https://127.0.0.1:{}", i + 1, p))
        .collect();

    let mut engines = Vec::new();
    let mut coords: Vec<ClusterCoordinator> = Vec::new();
    for (i, port) in ports.iter().enumerate() {
        let engine = inmem_engine().await;
        let config = ClusterConfig {
            enabled: true,
            node_id: (i + 1) as u64,
            listen: format!("127.0.0.1:{port}"),
            peers: peers.clone(),
            data_dir: ":memory:".into(),
            secret: Some("test-cluster-secret".into()),
            tls: Some(tls.clone()),
            shards: 1,
            shard_index: 0,
            shard_base_urls: String::new(),
            peer_http: String::new(),
            peer_http_ca_path: String::new(),
        };
        let mut coord = ClusterCoordinator::new(config);
        coord.start_raft(engine.clone()).await.unwrap();
        engines.push(engine);
        coords.push(coord);
    }

    // Leader election requires successful mTLS handshakes between every pair of nodes.
    let mut elected = false;
    let deadline = Instant::now() + ELECTION_BUDGET;
    while Instant::now() < deadline {
        if coords.iter().any(|c| c.is_leader()) {
            elected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        elected,
        "cluster did not elect a leader over mTLS in {ELECTION_BUDGET:?}"
    );

    let leader = coords
        .iter()
        .find(|c| c.is_leader())
        .expect("a leader coordinator");
    let ev = ecphoria_core::memory::episodic::Event::new("tls", "e", serde_json::json!({"t": 1}));
    leader
        .client_write(AppRequest::Ingest {
            events: vec![ev],
            tenant: None,
        })
        .await
        .unwrap();

    // The committed write converges on every node — over real TLS sockets.
    for (i, engine) in engines.iter().enumerate() {
        let mut converged = false;
        let deadline = Instant::now() + CONVERGENCE_BUDGET;
        while Instant::now() < deadline {
            if engine.event_count().await.unwrap() == 1 {
                converged = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            converged,
            "node {} did not converge over mTLS in {:?} — it holds {} event(s), expected 1",
            i + 1,
            CONVERGENCE_BUDGET,
            engine.event_count().await.unwrap()
        );
    }

    for mut c in coords {
        let _ = c.shutdown().await;
    }
}
