//! Configuration loading — layers defaults, ecphoria.toml, and environment variables.

use ecphoria_cluster::ClusterConfig;
use ecphoria_core::CoreConfig;
use ecphoria_gateway::rest::ui::UiConfig;
use ecphoria_gateway::server::GatewayConfig;
use serde::Deserialize;

#[derive(Debug, Default, Clone)]
pub struct ServerConfig {
    /// Core sub-configs addressable at the top level as documented, e.g.
    /// `ECPHORIA_STORAGE__DATA_DIR` / `ECPHORIA_EMBEDDING__PROVIDER` (not `ECPHORIA_CORE__STORAGE__…`).
    pub core: CoreConfig,
    pub gateway: GatewayConfig,
    pub cluster: ClusterConfig,
}

/// Gateway + cluster sections, deserialized separately from `core` (see [`load`]).
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct GatewayAndCluster {
    gateway: GatewayConfig,
    cluster: ClusterConfig,
    /// Admin console theme (`[ui]`, `ECPHORIA_UI__THEME_CSS` / `ECPHORIA_UI__THEME_ID`); handed to
    /// the gateway as `gateway.ui`.
    ui: UiConfig,
}

/// Load configuration from ecphoria.toml + ECPHORIA_ env vars.
pub fn load() -> anyhow::Result<ServerConfig> {
    load_with_env(None)
}

/// [`load`], reading the `ECPHORIA_*` variables from `env` instead of the process environment when
/// given (tests: no global state to race on).
fn load_with_env(
    env: Option<std::collections::HashMap<String, String>>,
) -> anyhow::Result<ServerConfig> {
    let config = config::Config::builder()
        .add_source(config::File::with_name("ecphoria").required(false))
        // `prefix_separator("_")` so the documented single-underscore form works
        // (`ECPHORIA_GATEWAY__LISTEN`), while `separator("__")` splits nested keys. Without the
        // explicit prefix separator, the `config` crate reuses `__` after the prefix too and
        // silently ignores every `ECPHORIA_*` var — booting nodes on default ports.
        .add_source(
            config::Environment::with_prefix("ECPHORIA")
                .prefix_separator("_")
                .separator("__")
                .source(env),
        )
        .build()?;

    // Propagate deserialization errors instead of silently falling back to ALL defaults — a single
    // bad env var (e.g. a malformed ECPHORIA_CLUSTER__PEERS) must fail loudly, not boot a misconfigured
    // node on default ports.
    //
    // Deserialize `core` and `gateway`/`cluster` SEPARATELY rather than via one `#[serde(flatten)]`
    // struct. serde's `flatten` buffers every value as an opaque `Content` and re-deserializes it,
    // which bypasses the `config` crate's lenient string→number coercion — so a numeric env var like
    // `ECPHORIA_QUERY__MAX_ROWS=5000` or `ECPHORIA_EMBEDDING__DIMENSION=1024` under a flattened section
    // would fail with "invalid type: string, expected u64". Reading each sub-config directly (no
    // flatten) keeps that coercion, so numeric env overrides work for every section. Each
    // deserialization ignores the other's top-level keys (serde ignores unknown fields).
    let core: CoreConfig = config.clone().try_deserialize().map_err(|e| {
        anyhow::anyhow!("invalid configuration (check ECPHORIA_* env vars / ecphoria.toml): {e}")
    })?;
    let rest: GatewayAndCluster = config.try_deserialize().map_err(|e| {
        anyhow::anyhow!("invalid configuration (check ECPHORIA_* env vars / ecphoria.toml): {e}")
    })?;
    let mut gateway = rest.gateway;
    gateway.ui = rest.ui;
    Ok(ServerConfig {
        core,
        gateway,
        cluster: rest.cluster,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_defaults() {
        let config = load().unwrap();
        assert_eq!(config.gateway.listen, "0.0.0.0:8432");
        assert_eq!(config.gateway.ui, UiConfig::default());
    }

    fn env(pairs: &[(&str, &str)]) -> Option<std::collections::HashMap<String, String>> {
        Some(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        )
    }

    #[test]
    fn ui_section_reads_the_env_overrides() {
        let c = load_with_env(env(&[
            ("ECPHORIA_UI__THEME_CSS", "/etc/ecphoria/theme.css"),
            ("ECPHORIA_UI__THEME_ID", "acme"),
        ]))
        .unwrap();
        assert_eq!(
            c.gateway.ui.theme_css.as_deref(),
            Some("/etc/ecphoria/theme.css")
        );
        assert_eq!(c.gateway.ui.theme_id.as_deref(), Some("acme"));
    }

    #[test]
    fn ui_section_reads_toml() {
        let ui: GatewayAndCluster = toml::from_str(
            "[ui]\ntheme_css = \"/t.css\"\ntheme_id = \"night\"\n[gateway]\nlisten = \"127.0.0.1:1\"",
        )
        .unwrap();
        assert_eq!(ui.ui.theme_css.as_deref(), Some("/t.css"));
        assert_eq!(ui.ui.theme_id.as_deref(), Some("night"));
        assert_eq!(ui.gateway.listen, "127.0.0.1:1");
    }
}
