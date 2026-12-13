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

use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::StatusCode;
use ecphoria_core::memory::acl::AclView;
use ecphoria_core::memory::cognition::{Memory, MemoryHit};
use ecphoria_core::EcphoriaEngine;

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

/// The raw `X-Ecphoria-Principals` header of a request (`None` = not sent). Extract it in a
/// handler and hand it to [`resolve_view`]; a header that is present but empty means "I assert
/// nobody", which is *not* the same as not sending it for a caller that bypasses by default.
#[derive(Debug, Clone, Default)]
pub struct PrincipalsHeader(pub Option<String>);

impl PrincipalsHeader {
    /// Read the header from a header map (a non-UTF-8 value is read lossily: it still counts as
    /// sent, so a role that may not assert principals is refused rather than let through).
    pub fn from_headers(headers: &axum::http::HeaderMap) -> Self {
        Self(
            headers
                .get(PRINCIPALS_HEADER)
                .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned()),
        )
    }

    pub fn as_deref(&self) -> Option<&str> {
        self.0.as_deref()
    }
}

impl<S: Send + Sync> FromRequestParts<S> for PrincipalsHeader {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self::from_headers(&parts.headers))
    }
}

/// **The** visibility rule: what a caller may see of `tenant`'s memories, resolved once per
/// request and passed down to every read.
///
/// | Caller | Asserted principals | View |
/// |---|---|---|
/// | auth disabled (dev) or `Admin` | none | [`AclView::Bypass`] |
/// | auth disabled or `Admin` | some, even `[]` | the sets intersecting them |
/// | `Service` | none or some | the sets intersecting them (none ⇒ unrestricted rows only) |
/// | `Writer`, `Reader`, `Agent` | none | unrestricted rows only |
/// | `Writer`, `Reader`, `Agent` | some | refused (`PRINCIPALS_NOT_ALLOWED`) |
///
/// Nothing in the gateway builds an [`AclView`] any other way; a read path that does not call this
/// has no view to pass, which is how the compiler finds the ones that were missed.
pub fn resolve_view(
    engine: &EcphoriaEngine,
    auth: Option<&AuthContext>,
    tenant: &str,
    header: Option<&str>,
    body: Option<&[String]>,
) -> Result<AclView, AuthzError> {
    let asserted = asserted_principals(auth, header, body)?;
    let sent = header.is_some() || body.is_some();
    Ok(match auth.map(|c| &c.role) {
        None | Some(Role::Admin) if !sent => AclView::Bypass,
        None | Some(Role::Admin) | Some(Role::Service) => engine.acl_view(tenant, &asserted),
        Some(Role::Writer | Role::Reader | Role::Agent) => AclView::unrestricted_only(),
    })
}

/// [`resolve_view`] for a request that names one memory by id and may carry no tenant (auth
/// disabled, no header): the tenant is then the row's own, found with an internal look-up whose
/// result is never returned. A row that does not exist resolves to the strictest view — the read
/// that follows answers "not found" either way.
pub async fn resolve_view_for_memory(
    engine: &EcphoriaEngine,
    auth: Option<&AuthContext>,
    tenant: Option<&str>,
    id: uuid::Uuid,
    header: Option<&str>,
    body: Option<&[String]>,
) -> Result<AclView, AuthzError> {
    let tenant = match tenant {
        Some(t) => t.to_string(),
        None => match engine
            .memory_get_with_view(id, None, &AclView::Bypass)
            .await
        {
            Ok(Some(m)) => m.scope.tenant_id,
            _ => return Ok(AclView::unrestricted_only()),
        },
    };
    resolve_view(engine, auth, &tenant, header, body)
}

/// The view of a caller of the **SQL** paths (REST `/query`, PG-wire, gRPC `Query`, MCP `query`).
/// SQL cannot assert principals, so the only distinction is the administrative one: an admin (or
/// dev mode) reads everything, everybody else reads rows without an ACL.
pub fn sql_view(auth: Option<&AuthContext>) -> AclView {
    match auth.map(|c| &c.role) {
        None | Some(Role::Admin) => AclView::Bypass,
        Some(_) => AclView::unrestricted_only(),
    }
}

/// Response hygiene: `Memory.acl` is the list of principals (e-mail addresses) a row is shared
/// with. It is for whoever manages the corpus, not for whoever reads it, so it is cleared from
/// everything serialised to a caller whose view is not [`AclView::Bypass`]. Done at the gateway's
/// response boundary — never in core, whose Raft path needs the field.
pub fn scrub_memory(view: &AclView, m: &mut Memory) {
    if !view.is_bypass() {
        m.acl = None;
    }
}

/// [`scrub_memory`] over a list.
pub fn scrub_memories(view: &AclView, ms: &mut [Memory]) {
    for m in ms {
        scrub_memory(view, m);
    }
}

/// [`scrub_memory`] over search hits.
pub fn scrub_hits(view: &AclView, hits: &mut [MemoryHit]) {
    for h in hits {
        scrub_memory(view, &mut h.memory);
    }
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

    async fn engine_with_acls() -> EcphoriaEngine {
        let mut c = ecphoria_core::CoreConfig::in_memory();
        c.memory.episodic.db_path = ":memory:".into();
        c.memory.state.db_path = ":memory:".into();
        c.memory.cognition.db_path = ":memory:".into();
        let e = EcphoriaEngine::new(c).await.unwrap();
        // Register the ACL sets the table below distinguishes.
        for (subject, acl) in [
            ("a", p(&["user:a@x.fr"])),
            ("b", p(&["user:b@x.fr"])),
            ("nobody", vec![]),
        ] {
            e.memory_add(
                ecphoria_core::memory::cognition::MemoryInput::new(
                    ecphoria_core::memory::cognition::MemoryScope::tenant("t"),
                    subject,
                )
                .with_subject(subject)
                .with_acl(acl),
            )
            .await
            .unwrap();
        }
        e
    }

    /// What a view lets through: (unrestricted, a's row, b's row, the `[]` row).
    fn shape(v: &AclView) -> (bool, bool, bool, bool) {
        (
            v.permits_acl(None),
            v.permits_acl(Some(&p(&["user:a@x.fr"]))),
            v.permits_acl(Some(&p(&["user:b@x.fr"]))),
            v.permits_acl(Some(&[])),
        )
    }

    /// The one visibility rule, as a table: caller x asserted principals -> view.
    #[tokio::test]
    async fn resolve_view_is_the_documented_table() {
        let e = engine_with_acls().await;
        let everything = (true, true, true, true);
        let open_only = (true, false, false, false);
        let a_only = (true, true, false, false);
        let a = p(&["user:a@x.fr"]);
        let header_a = Some("user:a@x.fr");

        let view = |role: Option<Role>, header: Option<&str>, body: Option<&[String]>| {
            let c = role.map(ctx);
            resolve_view(&e, c.as_ref(), "t", header, body)
        };

        // Auth disabled (dev mode) behaves like an admin.
        for role in [None, Some(Role::Admin)] {
            let who = format!("{role:?}");
            assert_eq!(
                shape(&view(role.clone(), None, None).unwrap()),
                everything,
                "{who}"
            );
            assert!(view(role.clone(), None, None).unwrap().is_bypass(), "{who}");
            assert_eq!(
                shape(&view(role.clone(), header_a, None).unwrap()),
                a_only,
                "{who}"
            );
            assert_eq!(
                shape(&view(role.clone(), None, Some(&a)).unwrap()),
                a_only,
                "{who}"
            );
            // Asserting nobody (even an empty list) is a restriction, not "nothing asserted".
            assert_eq!(
                shape(&view(role.clone(), Some(""), None).unwrap()),
                open_only,
                "{who}"
            );
            assert_eq!(
                shape(&view(role.clone(), None, Some(&[])).unwrap()),
                open_only,
                "{who}"
            );
            // The body wins over the header.
            assert_eq!(
                shape(&view(role.clone(), Some("user:b@x.fr"), Some(&a)).unwrap()),
                a_only,
                "{who}"
            );
        }

        // Service: never bypasses; asserts or sees unrestricted rows only.
        let r = Some(Role::Service);
        assert_eq!(shape(&view(r.clone(), None, None).unwrap()), open_only);
        assert!(!view(r.clone(), None, None).unwrap().is_bypass());
        assert_eq!(shape(&view(r.clone(), header_a, None).unwrap()), a_only);
        assert_eq!(shape(&view(r.clone(), None, Some(&a)).unwrap()), a_only);
        assert_eq!(shape(&view(r.clone(), Some(""), None).unwrap()), open_only);

        // Writer / Reader / Agent: unrestricted rows only; asserting principals is a 403.
        for role in [Role::Writer, Role::Reader, Role::Agent] {
            let r = Some(role.clone());
            assert_eq!(
                shape(&view(r.clone(), None, None).unwrap()),
                open_only,
                "{role:?}"
            );
            for (h, b) in [(header_a, None), (None, Some(&a[..])), (Some(""), None)] {
                assert_eq!(
                    view(r.clone(), h, b).unwrap_err().status(),
                    StatusCode::FORBIDDEN,
                    "{role:?}"
                );
            }
        }

        // SQL cannot assert principals: all or nothing.
        assert!(sql_view(None).is_bypass());
        assert!(sql_view(Some(&ctx(Role::Admin))).is_bypass());
        for role in [Role::Service, Role::Writer, Role::Reader, Role::Agent] {
            assert_eq!(shape(&sql_view(Some(&ctx(role)))), open_only);
        }
    }

    /// A by-id request without a tenant resolves against the row's own tenant, and an unknown id
    /// resolves to the strictest view.
    #[tokio::test]
    async fn resolve_view_for_memory_finds_the_rows_tenant() {
        let e = engine_with_acls().await;
        let any = e
            .memory_all_with_view(
                &ecphoria_core::memory::cognition::MemoryScope::tenant("t"),
                10,
                &AclView::Bypass,
            )
            .await
            .unwrap()
            .remove(0)
            .id;
        let svc = ctx(Role::Service);
        let v = resolve_view_for_memory(&e, Some(&svc), None, any, Some("user:a@x.fr"), None)
            .await
            .unwrap();
        assert_eq!(shape(&v), (true, true, false, false));
        let v = resolve_view_for_memory(
            &e,
            Some(&svc),
            None,
            uuid::Uuid::new_v4(),
            Some("user:a@x.fr"),
            None,
        )
        .await
        .unwrap();
        assert_eq!(shape(&v), (true, false, false, false));
    }

    #[test]
    fn scrubbing_clears_the_acl_unless_the_view_bypasses() {
        let mut m = ecphoria_core::memory::cognition::Memory::new(
            ecphoria_core::memory::cognition::MemoryScope::tenant("t"),
            "x",
        );
        m.acl = Some(p(&["user:a@x.fr"]));
        let mut kept = m.clone();
        scrub_memory(&AclView::Bypass, &mut kept);
        assert!(kept.acl.is_some());
        scrub_memory(&AclView::unrestricted_only(), &mut m);
        assert!(m.acl.is_none());
    }
}
