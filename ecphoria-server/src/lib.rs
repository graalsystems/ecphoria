//! The Ecphoria server as a library.
//!
//! - [`run`] does what the `ecphoria-server` binary does: telemetry, Prometheus recorder,
//!   configuration, start, wait for a signal, shut down. Pass the add-on [`Module`]s compiled into
//!   your binary, or nothing for the stock server.
//! - [`Server::start`] is the same wiring without the process-global parts (tracing subscriber,
//!   recorder, signals), so several servers can run in one process, e.g. in tests.
//!
//! See `docs/modules.md` for how to write a module.

mod banner;
pub mod config;
mod error;
mod metrics_desc;
pub mod modules;
mod run;
mod server;
mod signals;
mod telemetry;

pub use async_trait::async_trait;
pub use axum;
pub use config::ServerConfig;
pub use ecphoria_core;
pub use ecphoria_gateway as gateway;
pub use error::Error;
pub use metrics_desc::{describe_metrics, described_metric_names};
pub use modules::{Module, ModuleContext, ModuleError};
pub use run::run;
pub use server::{RunningServer, Server, ShutdownReport};
