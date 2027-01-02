use ecphoria_server::axum::extract::Extension;
use ecphoria_server::axum::routing::{get, post};
use ecphoria_server::axum::Router;
use ecphoria_server::gateway::auth::middleware::AuthContext;
use ecphoria_server::gateway::{effective_tenant, TenantHeader};
use ecphoria_server::{async_trait, Module, ModuleContext};

/// A module with four routes, served under `/api/v1/modules/example`.
pub struct Example;

#[async_trait]
impl Module for Example {
    fn name(&self) -> &str {
        "example"
    }

    fn version(&self) -> &str {
        "0.1.0"
    }

    fn routes(&self, _ctx: &ModuleContext) -> Router {
        Router::new()
            .route("/ping", get(|| async { "pong" }))
            .route("/echo", post(|body: String| async move { body }))
            .route("/whoami", get(whoami))
            .route("/health", get(|| async { "module-ok" }))
    }
}

/// The tenant is resolved by the same rule as the built-in routes.
async fn whoami(
    auth: Option<Extension<AuthContext>>,
    header: Option<Extension<TenantHeader>>,
) -> String {
    let tenant = effective_tenant(&auth, &header).unwrap_or_else(|| "none".into());
    let identity = auth.map(|Extension(a)| a.identity).unwrap_or_default();
    format!("tenant={tenant} identity={identity}")
}
