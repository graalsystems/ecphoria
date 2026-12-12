//! Who may say "this request is on behalf of principals P".
//!
//! Document ACLs are enforced by Ecphoria, but *which principals a person holds* is knowledge of
//! the calling integration (it has resolved the user and their groups). So a trusted caller
//! asserts them with the request — and only roles meant for that may: `Service` (a server-side
//! integration holding a read-only key) and `Admin`. Everyone else sending principals is refused
//! with 403, so a `reader`/`writer`/`agent` key can never widen its own view by claiming
//! `org:all`.
//!
//! A caller that asserts nothing sees only unrestricted rows ([`ecphoria_core::memory::acl::AclView`]
//! built from an empty principal list). When auth is disabled (dev mode, no `AuthContext`) the
//! caller is as trusted as an admin, exactly like every other check in the gateway.

use axum::http::StatusCode;

use super::middleware::{AuthContext, Role};

/// Header carrying comma-separated principals (the request body field `principals` wins).
pub const PRINCIPALS_HEADER: &str = "x-ecphoria-principals";

/// More principals than this in one request is a bug or an attack, not a person.
pub const MAX_PRINCIPALS: usize = 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthzError {
    /// The role may not assert principals (403).
    PrincipalsNotAllowed(String),
    /// Too many principals (400).
    TooManyPrincipals(usize),
}

impl AuthzError {
    pub fn status(&self) -> StatusCode {
        match self {
            Self::PrincipalsNotAllowed(_) => StatusCode::FORBIDDEN,
            Self::TooManyPrincipals(_) => StatusCode::BAD_REQUEST,
        }
    }

    /// Stable machine-readable error code.
    pub fn code(&self) -> &'static str {
        match self {
            Self::PrincipalsNotAllowed(_) => "PRINCIPALS_NOT_ALLOWED",
            Self::TooManyPrincipals(_) => "TOO_MANY_PRINCIPALS",
        }
    }
}

impl std::fmt::Display for AuthzError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PrincipalsNotAllowed(role) => write!(
                f,
                "role `{role}` may not assert principals (only service and admin keys may)"
            ),
            Self::TooManyPrincipals(n) => {
                write!(f, "{n} principals asserted; the limit is {MAX_PRINCIPALS}")
            }
        }
    }
}

impl std::error::Error for AuthzError {}

/// The principals a request asserts, after checking the caller may assert any.
///
/// - `auth = None` is dev mode (auth disabled): trusted.
/// - `body` (the `principals` field) wins over `header` when present, even if empty.
/// - Sending either (even empty) as a role other than `Service`/`Admin` is refused.
/// - Entries are trimmed, empty ones dropped, duplicates removed (order kept).
pub fn asserted_principals(
    auth: Option<&AuthContext>,
    header: Option<&str>,
    body: Option<&[String]>,
) -> Result<Vec<String>, AuthzError> {
    let sent = header.is_some() || body.is_some();
    if sent {
        if let Some(ctx) = auth {
            if !matches!(ctx.role, Role::Service | Role::Admin) {
                return Err(AuthzError::PrincipalsNotAllowed(role_name(&ctx.role)));
            }
        }
    }
    let raw: Vec<String> = match (body, header) {
        (Some(b), _) => b.to_vec(),
        (None, Some(h)) => h.split(',').map(str::to_string).collect(),
        (None, None) => Vec::new(),
    };
    let mut seen = std::collections::HashSet::new();
    let out: Vec<String> = raw
        .into_iter()
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())
        .filter(|p| seen.insert(p.clone()))
        .collect();
    if out.len() > MAX_PRINCIPALS {
        return Err(AuthzError::TooManyPrincipals(out.len()));
    }
    Ok(out)
}

fn role_name(role: &Role) -> String {
    format!("{role:?}").to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx(role: Role) -> AuthContext {
        AuthContext {
            identity: "k".into(),
            role,
            agent_id: None,
            tenant_id: Some("t".into()),
        }
    }

    fn p(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn role_by_principals_matrix() {
        let body = p(&["user:a@x.fr"]);
        for (role, may_assert) in [
            (Role::Admin, true),
            (Role::Service, true),
            (Role::Writer, false),
            (Role::Reader, false),
            (Role::Agent, false),
        ] {
            let c = ctx(role.clone());
            let via_body = asserted_principals(Some(&c), None, Some(&body));
            let via_header = asserted_principals(Some(&c), Some("user:a@x.fr"), None);
            let via_empty_body = asserted_principals(Some(&c), None, Some(&[]));
            let none = asserted_principals(Some(&c), None, None);
            if may_assert {
                assert_eq!(via_body.unwrap(), body, "{role:?} body");
                assert_eq!(via_header.unwrap(), body, "{role:?} header");
                assert!(via_empty_body.unwrap().is_empty());
            } else {
                for r in [via_body, via_header, via_empty_body] {
                    let e = r.unwrap_err();
                    assert_eq!(e.status(), StatusCode::FORBIDDEN, "{role:?}");
                    assert_eq!(e.code(), "PRINCIPALS_NOT_ALLOWED");
                }
            }
            // Asserting nothing is always fine, for every role: unrestricted rows only.
            assert!(none.unwrap().is_empty(), "{role:?} none");
        }
    }

    #[test]
    fn dev_mode_without_auth_context_is_trusted() {
        assert_eq!(
            asserted_principals(None, Some("org:all"), None).unwrap(),
            p(&["org:all"])
        );
        assert!(asserted_principals(None, None, None).unwrap().is_empty());
    }

    #[test]
    fn body_wins_over_header() {
        let c = ctx(Role::Service);
        let body = p(&["user:b@x.fr"]);
        assert_eq!(
            asserted_principals(Some(&c), Some("user:a@x.fr"), Some(&body)).unwrap(),
            body
        );
        // An explicit empty body wins too: "I assert nobody".
        assert!(
            asserted_principals(Some(&c), Some("user:a@x.fr"), Some(&[]))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn header_is_split_trimmed_and_deduplicated() {
        let c = ctx(Role::Service);
        assert_eq!(
            asserted_principals(
                Some(&c),
                Some(" user:a@x.fr , group:g1,,user:a@x.fr "),
                None
            )
            .unwrap(),
            p(&["user:a@x.fr", "group:g1"])
        );
    }

    #[test]
    fn principals_are_compared_exactly_never_case_folded() {
        let c = ctx(Role::Service);
        assert_eq!(
            asserted_principals(Some(&c), Some("User:A@x.fr"), None).unwrap(),
            p(&["User:A@x.fr"])
        );
    }

    #[test]
    fn too_many_principals_is_a_400() {
        let c = ctx(Role::Service);
        let many: Vec<String> = (0..=MAX_PRINCIPALS).map(|i| format!("group:{i}")).collect();
        let e = asserted_principals(Some(&c), None, Some(&many)).unwrap_err();
        assert_eq!(e.status(), StatusCode::BAD_REQUEST);
    }
}
