//! A server without module behaves as before: same `/health` body, same metrics, same stop order.
//! This file installs the process-global recorder once (the `run` wiring, minus the signal wait).

mod support;

use std::sync::OnceLock;

use ecphoria_server::{described_metric_names, Server};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use support::{server_config, url};

fn recorder() -> PrometheusHandle {
    static HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();
    HANDLE
        .get_or_init(|| {
            let handle = PrometheusBuilder::new().install_recorder().unwrap();
            ecphoria_server::describe_metrics();
            handle
        })
        .clone()
}

async fn get(ports: &support::Ports, path: &str, key: Option<&str>) -> (u16, String) {
    let mut req = reqwest::Client::new().get(url(ports, path));
    if let Some(k) = key {
        req = req.bearer_auth(k);
    }
    let r = req.send().await.unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn health_has_no_modules_key_and_nothing_lives_under_the_module_prefix() {
    let (config, ports) = server_config(true);
    let server = Server::start(config, vec![], Some(recorder()))
        .await
        .unwrap();

    let (status, body) = get(&ports, "/health", None).await;
    assert_eq!(status, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let mut keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort();
    assert_eq!(keys, ["status", "subsystems", "version"]);

    for key in [None, Some("k-admin")] {
        assert_eq!(get(&ports, "/api/v1/modules/anything", key).await.0, 404);
    }

    let (_, metrics) = get(&ports, "/metrics", None).await;
    assert!(!metrics.contains("ecphoria_module"), "{metrics}");

    let report = server.shutdown().await.unwrap();
    assert_eq!(
        report.steps,
        ["tiering", "coordinator", "gateway", "persist", "loops"]
    );
}

/// The names `describe_metrics` declared in `main.rs` before the server became a library.
#[test]
fn the_described_metrics_are_unchanged() {
    assert_eq!(
        described_metric_names(),
        [
            "ecphoria_episodic_events_ingested_total",
            "ecphoria_episodic_queries_total",
            "ecphoria_rest_requests_total",
            "ecphoria_llm_cache_hits_total",
            "ecphoria_llm_cache_misses_total",
            "ecphoria_memory_embed_failures_total",
            "ecphoria_runs_created_total",
            "ecphoria_runs_completed_total",
            "ecphoria_run_steps_total",
            "ecphoria_retention_events_deleted_total",
            "ecphoria_state_expired_total",
            "ecphoria_raft_leader_changes_total",
            "ecphoria_episodic_append_duration_seconds",
            "ecphoria_episodic_query_duration_seconds",
            "ecphoria_rest_request_duration_seconds",
            "ecphoria_raft_snapshot_build_duration_seconds",
            "ecphoria_raft_snapshot_install_duration_seconds",
            "ecphoria_raft_is_leader",
            "ecphoria_raft_term",
            "ecphoria_raft_last_log_index",
            "ecphoria_raft_last_applied_index",
            "ecphoria_raft_replication_lag",
        ]
    );
}
