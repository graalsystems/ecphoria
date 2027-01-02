//! The process entry point: what the `ecphoria-server` binary does.

use crate::modules::Module;
use crate::{banner, config, describe_metrics, signals, telemetry, Server};

/// Run the server until a shutdown signal (Ctrl+C or SIGTERM).
///
/// Installs the process-global pieces (tracing subscriber, Prometheus recorder), so call it once
/// per process. Returns `Err` as soon as startup fails, before waiting for any signal, with every
/// part that had started already stopped.
pub async fn run(modules: Vec<Box<dyn Module>>) -> anyhow::Result<()> {
    let telemetry = telemetry::init();

    // Install Prometheus metrics recorder
    let prometheus_handle = metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .expect("failed to install Prometheus recorder");
    describe_metrics();

    banner::print();

    let mut server_config = config::load()?;

    // Support the `_FILE` secret convention for the Raft shared secret (like other secrets), so it
    // can be mounted from a Docker/K8s secret file instead of a plaintext env var. Only fills in
    // when not already set via TOML or the direct `ECPHORIA_CLUSTER__SECRET` env.
    if server_config.cluster.secret.is_none() {
        let s = ecphoria_core::config::resolve_secret("ECPHORIA_CLUSTER__SECRET");
        if !s.is_empty() {
            server_config.cluster.secret = Some(s);
        }
    }

    let server = match Server::start(server_config, modules, Some(prometheus_handle)).await {
        Ok(server) => server,
        Err(e) => {
            telemetry.shutdown();
            return Err(e.into());
        }
    };

    signals::wait_for_shutdown().await;

    let result = server.shutdown().await;
    tracing::info!("Ecphoria shutdown complete");
    telemetry.shutdown();
    result?;
    Ok(())
}
