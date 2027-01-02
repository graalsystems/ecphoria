//! `run` installs process-global pieces (tracing subscriber, Prometheus recorder): one call per
//! process, hence its own test file.

mod support;

use std::time::Duration;

use support::test_modules::{events, snapshot, Probe};

#[tokio::test(flavor = "multi_thread")]
async fn run_returns_the_start_error_before_waiting_for_a_signal() {
    // In-memory stores, so that nothing is created under the crate directory.
    for key in [
        "ECPHORIA_MEMORY__EPISODIC__DB_PATH",
        "ECPHORIA_MEMORY__STATE__DB_PATH",
        "ECPHORIA_MEMORY__COGNITION__DB_PATH",
        "ECPHORIA_RUNTIME__DB_PATH",
    ] {
        std::env::set_var(key, ":memory:");
    }
    let ev = events();
    let mut failing = Probe::new("failing", &ev);
    failing.fail_start = Some("disk full");

    let result = tokio::time::timeout(
        Duration::from_secs(120),
        ecphoria_server::run(vec![Box::new(failing)]),
    )
    .await
    .expect("run must return, not wait for a signal");

    let err = result
        .expect_err("a module that fails to start fails the run")
        .to_string();
    for part in ["\"failing\"", "1.0.0", "disk full"] {
        assert!(err.contains(part), "{err}");
    }
    assert_eq!(snapshot(&ev), ["start failing"]);
}
