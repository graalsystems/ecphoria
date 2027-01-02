//! Metric metadata.

/// Register HELP/TYPE metadata (and units) for the metrics Ecphoria emits, so `/metrics` is
/// self-describing for Prometheus scraping and Grafana. Descriptions are attached to the recorder
/// once at startup; the values are recorded lazily at the emission sites across the crates.
pub fn describe_metrics() {
    use metrics::{describe_counter, describe_gauge, describe_histogram, Unit};

    // Counters.
    describe_counter!(
        "ecphoria_episodic_events_ingested_total",
        "Episodic events ingested."
    );
    describe_counter!(
        "ecphoria_episodic_queries_total",
        "SQL queries executed against episodic memory."
    );
    describe_counter!(
        "ecphoria_rest_requests_total",
        "REST requests, labelled by endpoint."
    );
    describe_counter!(
        "ecphoria_llm_cache_hits_total",
        "LLM-proxy semantic response-cache hits."
    );
    describe_counter!(
        "ecphoria_llm_cache_misses_total",
        "LLM-proxy semantic response-cache misses."
    );
    describe_counter!(
        "ecphoria_memory_embed_failures_total",
        "Embedding failures, labelled by op (ingest|query); each degrades search to BM25-only."
    );
    describe_counter!("ecphoria_runs_created_total", "Agent runs created.");
    describe_counter!(
        "ecphoria_runs_completed_total",
        "Agent runs that reached a terminal status, labelled by status."
    );
    describe_counter!(
        "ecphoria_run_steps_total",
        "Agent run steps, labelled by type."
    );
    describe_counter!(
        "ecphoria_retention_events_deleted_total",
        "Events deleted by retention enforcement."
    );
    describe_counter!("ecphoria_state_expired_total", "State keys expired by TTL.");
    describe_counter!(
        "ecphoria_raft_leader_changes_total",
        "Raft leadership changes observed by this node."
    );

    // Histograms (seconds).
    describe_histogram!(
        "ecphoria_episodic_append_duration_seconds",
        Unit::Seconds,
        "Episodic append latency."
    );
    describe_histogram!(
        "ecphoria_episodic_query_duration_seconds",
        Unit::Seconds,
        "Episodic SQL query latency."
    );
    describe_histogram!(
        "ecphoria_rest_request_duration_seconds",
        Unit::Seconds,
        "REST request latency, labelled by endpoint."
    );
    describe_histogram!(
        "ecphoria_raft_snapshot_build_duration_seconds",
        Unit::Seconds,
        "Raft snapshot build latency."
    );
    describe_histogram!(
        "ecphoria_raft_snapshot_install_duration_seconds",
        Unit::Seconds,
        "Raft snapshot install latency."
    );

    // Gauges (Raft state).
    describe_gauge!(
        "ecphoria_raft_is_leader",
        "1 if this node is the Raft leader, else 0."
    );
    describe_gauge!("ecphoria_raft_term", "Current Raft term.");
    describe_gauge!(
        "ecphoria_raft_last_log_index",
        "Index of the last Raft log entry."
    );
    describe_gauge!(
        "ecphoria_raft_last_applied_index",
        "Index of the last applied Raft log entry."
    );
    describe_gauge!(
        "ecphoria_raft_replication_lag",
        "Replication lag (last_log_index − last_applied_index)."
    );
}

/// The names [`describe_metrics`] declares, in declaration order (what `/metrics` documents at
/// startup). Used by the tests that pin the set for a server without module.
pub fn described_metric_names() -> Vec<String> {
    use metrics::{
        Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
    };
    use std::sync::Mutex;

    #[derive(Default)]
    struct Names(Mutex<Vec<String>>);
    impl Names {
        fn push(&self, key: KeyName) {
            self.0.lock().unwrap().push(key.as_str().to_string());
        }
    }
    impl Recorder for Names {
        fn describe_counter(&self, key: KeyName, _: Option<Unit>, _: SharedString) {
            self.push(key);
        }
        fn describe_gauge(&self, key: KeyName, _: Option<Unit>, _: SharedString) {
            self.push(key);
        }
        fn describe_histogram(&self, key: KeyName, _: Option<Unit>, _: SharedString) {
            self.push(key);
        }
        fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> Counter {
            Counter::noop()
        }
        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }
        fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::noop()
        }
    }

    let recorder = Names::default();
    metrics::with_local_recorder(&recorder, describe_metrics);
    recorder.0.into_inner().unwrap()
}
