//! Admin console assets: the embedded page, the design-system stylesheet and the optional
//! per-deployment theme.
//!
//! The page (`admin_ui.html`) carries no colour of its own. Its stylesheet is the graal design
//! system's `standalone.css` (generated into `graal-standalone.css` by `scripts/sync-graal-css.sh`,
//! committed so the Rust build never needs Node), injected once at first use. A deployment may
//! restyle it with `[ui] theme_css` (a file produced by `graal-theme build`, i.e. a
//! `[data-theme="<id>"]` block) and `theme_id`; the page then sets `data-theme` on `<html>` and links
//! `GET /ui/theme.css`, served from that file (read once, at startup).

use std::sync::{Arc, LazyLock};

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Extension;
use serde::Deserialize;

const PAGE: &str = include_str!("admin_ui.html");
const GRAAL_CSS: &str = include_str!("graal-standalone.css");

const CSS_PLACEHOLDER: &str = "/*GRAAL_CSS*/";
const THEME_ATTR_PLACEHOLDER: &str = "{{THEME_ATTR}}";
const THEME_LINK_PLACEHOLDER: &str = "{{THEME_LINK}}";

/// Page with the design-system stylesheet injected; the theme placeholders are still in it.
static PAGE_WITH_CSS: LazyLock<String> = LazyLock::new(|| PAGE.replace(CSS_PLACEHOLDER, GRAAL_CSS));

/// `[ui]` section of the configuration (`ECPHORIA_UI__THEME_CSS`, `ECPHORIA_UI__THEME_ID`).
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct UiConfig {
    /// Path to a CSS file produced by `graal-theme build` (a `[data-theme="<id>"]` block).
    /// Unset = the default graal theme, and `/ui/theme.css` answers 404.
    pub theme_css: Option<String>,
    /// Theme id set as `data-theme` on `<html>` (`[A-Za-z0-9_-]`, at most 64 characters).
    pub theme_id: Option<String>,
}

impl UiConfig {
    fn theme_css_path(&self) -> Option<&str> {
        self.theme_css
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
    }

    fn theme_id(&self) -> Option<&str> {
        self.theme_id
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
    }
}

/// What the admin routes serve, built once from a [`UiConfig`].
#[derive(Debug, Clone)]
pub struct UiAssets {
    html: String,
    theme_css: Option<String>,
}

impl UiAssets {
    /// Build the assets, reading the theme file. Fails (so the server refuses to start rather than
    /// silently serving the default look) when the file cannot be read or the id is malformed.
    pub fn load(cfg: &UiConfig) -> Result<Self, String> {
        let theme_css = match cfg.theme_css_path() {
            Some(path) => Some(
                std::fs::read_to_string(path)
                    .map_err(|e| format!("ui.theme_css {path:?} cannot be read: {e}"))?,
            ),
            None => None,
        };
        let id = cfg.theme_id();
        if let Some(id) = id {
            let ok = id.len() <= 64
                && id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
            if !ok {
                return Err(format!(
                    "ui.theme_id {id:?} must be 1-64 characters of [A-Za-z0-9_-]"
                ));
            }
        }
        let attr = id
            .map(|i| format!(" data-theme=\"{i}\""))
            .unwrap_or_default();
        let link = if theme_css.is_some() {
            "<link rel=\"stylesheet\" href=\"/ui/theme.css\" />"
        } else {
            ""
        };
        let html = PAGE_WITH_CSS
            .replace(THEME_ATTR_PLACEHOLDER, &attr)
            .replace(THEME_LINK_PLACEHOLDER, link);
        if theme_css.is_some() || id.is_some() {
            tracing::info!(theme_id = id, theme_css = ?cfg.theme_css_path(), "admin console theme configured");
        }
        Ok(Self { html, theme_css })
    }

    /// The assets for a config; a bad `[ui]` section is logged and the default look is served.
    /// [`crate::GatewayServer::start`] calls [`UiAssets::load`] first, so a bad section stops the
    /// server there; this only keeps the router builders infallible.
    pub fn from_config_lenient(cfg: &UiConfig) -> Self {
        Self::load(cfg).unwrap_or_else(|e| {
            tracing::error!(error = %e, "invalid [ui] configuration, serving the default theme");
            Self::load(&UiConfig::default()).expect("default UI config always loads")
        })
    }

    /// The page as served at `/ui`.
    pub fn html(&self) -> &str {
        &self.html
    }
}

/// `GET /ui`: the embedded admin console (public; it talks to the API with the key the operator enters).
pub async fn admin_ui(Extension(ui): Extension<Arc<UiAssets>>) -> Response {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        ui.html().to_owned(),
    )
        .into_response()
}

/// `GET /ui/theme.css`: the deployment theme, or 404 when `[ui] theme_css` is not configured.
pub async fn theme_css(Extension(ui): Extension<Arc<UiAssets>>) -> Response {
    match &ui.theme_css {
        Some(css) => (
            [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
            css.clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(css: Option<&str>, id: Option<&str>) -> UiConfig {
        UiConfig {
            theme_css: css.map(Into::into),
            theme_id: id.map(Into::into),
        }
    }

    /// Byte offsets of every CSS colour literal in `s` (`#rgb[a]`/`#rrggbb[aa]`, `rgb(`, `hsl(`,
    /// `oklch(`, `oklab(`, `lab(`, `lch(`); `&#39;` style entities are not colours.
    fn colour_literals(s: &str) -> Vec<usize> {
        let b = s.as_bytes();
        let mut hits = Vec::new();
        for (i, &c) in b.iter().enumerate() {
            if c == b'#' && (i == 0 || b[i - 1] != b'&') {
                let n = b[i + 1..]
                    .iter()
                    .take_while(|c| c.is_ascii_hexdigit())
                    .count();
                let next_is_word = b.get(i + 1 + n).is_some_and(|c| c.is_ascii_alphanumeric());
                if matches!(n, 3 | 4 | 6 | 8) && !next_is_word {
                    hits.push(i);
                }
            }
        }
        for f in [
            "rgb(", "rgba(", "hsl(", "hsla(", "oklch(", "oklab(", "lab(", "lch(",
        ] {
            hits.extend(s.match_indices(f).map(|(i, _)| i));
        }
        hits
    }

    #[test]
    fn page_has_no_colour_literal_outside_the_embedded_graal_css() {
        let ui = UiAssets::load(&UiConfig::default()).unwrap();
        assert!(
            ui.html().contains("--g-background"),
            "graal css is embedded"
        );
        assert!(
            !ui.html().contains(CSS_PLACEHOLDER),
            "css placeholder replaced"
        );
        // The generated sheet is the one place colours live: take it out, then look.
        let rest = ui.html().replace(GRAAL_CSS, "");
        assert!(rest.len() < ui.html().len(), "css block was removed");
        let hits = colour_literals(&rest);
        assert!(
            hits.is_empty(),
            "colour literals in the page: {:?}",
            hits.iter()
                .map(|&i| &rest[i..(i + 24).min(rest.len())])
                .collect::<Vec<_>>()
        );
        // And the detector itself sees what it should.
        assert!(!colour_literals("a{color:#58a6ff}").is_empty());
        assert!(!colour_literals("a{color:rgb(1,2,3)}").is_empty());
        assert!(colour_literals("x.replace(/'/g, \"&#39;\")").is_empty());
    }

    #[test]
    fn no_placeholder_survives_and_default_page_has_no_theme() {
        let ui = UiAssets::load(&UiConfig::default()).unwrap();
        for p in [
            THEME_ATTR_PLACEHOLDER,
            THEME_LINK_PLACEHOLDER,
            CSS_PLACEHOLDER,
        ] {
            assert!(!ui.html().contains(p), "{p} left in the page");
        }
        assert!(!ui.html().contains("data-theme="));
        assert!(!ui.html().contains("/ui/theme.css"));
    }

    #[test]
    fn theme_sets_data_theme_and_links_the_route() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("t.css");
        std::fs::write(&f, "[data-theme=\"acme\"]{--g-primary:red}").unwrap();
        let ui = UiAssets::load(&cfg(f.to_str(), Some("acme"))).unwrap();
        assert!(ui.html().contains("<html lang=\"en\" data-theme=\"acme\">"));
        assert!(ui
            .html()
            .contains("<link rel=\"stylesheet\" href=\"/ui/theme.css\" />"));
        // The theme link comes after the design-system sheet so an equal-specificity block wins.
        assert!(
            ui.html().find("--g-background").unwrap() < ui.html().find("/ui/theme.css").unwrap()
        );
    }

    #[test]
    fn data_theme_is_only_set_when_configured() {
        let id_only = UiAssets::load(&cfg(None, Some("acme"))).unwrap();
        assert!(id_only.html().contains("data-theme=\"acme\""));
        assert!(!id_only.html().contains("/ui/theme.css"));
        let blank = UiAssets::load(&cfg(Some("  "), Some(""))).unwrap();
        assert!(!blank.html().contains("data-theme="));
        assert!(blank.theme_css.is_none());
    }

    #[test]
    fn bad_config_is_refused() {
        assert!(UiAssets::load(&cfg(Some("/nonexistent/theme.css"), None)).is_err());
        for bad in ["a\"b", "a b", "<x>", &"x".repeat(65)] {
            assert!(UiAssets::load(&cfg(None, Some(bad))).is_err(), "{bad}");
        }
        // The lenient builder falls back to the default look.
        let ui = UiAssets::from_config_lenient(&cfg(Some("/nonexistent/theme.css"), Some("x y")));
        assert!(!ui.html().contains("data-theme="));
    }
}
