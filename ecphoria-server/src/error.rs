//! Errors of the server library.

use crate::modules::ModuleError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A module name that is not `^[a-z][a-z0-9-]{0,31}$`, or used twice.
    #[error("{0}")]
    InvalidModule(#[from] ecphoria_gateway::ModuleMountError),

    /// `Module::start` failed: the server does not start without a module it was built with.
    #[error("module {name:?} {version} failed to start: {source}")]
    ModuleStart {
        name: String,
        version: String,
        source: ModuleError,
    },

    #[error(transparent)]
    Core(#[from] ecphoria_core::Error),

    #[error(transparent)]
    Cluster(#[from] ecphoria_cluster::Error),

    #[error(transparent)]
    Gateway(#[from] ecphoria_gateway::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
