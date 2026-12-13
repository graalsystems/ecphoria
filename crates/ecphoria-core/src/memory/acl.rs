//! Per-memory access control lists and document facets.
//!
//! A memory may carry an ACL: a list of opaque *principals* (`user:a@x.fr`, `group:<id>`,
//! `org:all`, …). Ecphoria never interprets them — comparison is exact and case-sensitive. A
//! caller holding a principal set `P` may see a memory iff its ACL is absent (unrestricted) or
//! intersects `P`. An **empty** ACL is not the same as an absent one: it means "visible to nobody"
//! (fail closed).
//!
//! # Storage: interned sets
//!
//! Corpora have a handful of distinct ACLs shared by millions of rows, so a row stores only a
//! `BIGINT` set id (`memories.acl_set`, `NULL` = unrestricted) and the principal lists live once in
//! `memory_acl_sets`. The id is **content-addressed** ([`acl_set_id`]): the same principals give
//! the same id on every node and across restarts, which is what makes the write Raft-safe — a
//! follower derives the id from the replicated `Memory.acl`, it never has to agree with the leader
//! on a counter.
//!
//! [`AclRegistry`] is the in-memory mirror: `set_id -> principals` for hydrating rows on read, and
//! an inverted index `principal -> set ids` so a caller's allowed sets are computed from its
//! (few) principals instead of by scanning every set. Retrieval (E2) turns that into an
//! [`AclView`] and filters candidates with it.

use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Sort + de-duplicate: the canonical form of a principal list.
pub fn normalize_principals(principals: &[String]) -> Vec<String> {
    let mut v: Vec<String> = principals.to_vec();
    v.sort();
    v.dedup();
    v
}

/// Content-addressed id of an ACL set: the first 8 bytes (big-endian, as `i64`) of the SHA-256 of
/// the sorted, de-duplicated principals joined with `\x1f`.
///
/// Order- and duplicate-insensitive. The empty list hashes the empty string and so has an id of
/// its own, distinct from "no ACL" (which is `None`, i.e. a `NULL` column, never an id).
pub fn acl_set_id(principals: &[String]) -> i64 {
    let joined = normalize_principals(principals).join("\u{1f}");
    let digest = Sha256::digest(joined.as_bytes());
    let mut first8 = [0u8; 8];
    first8.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(first8)
}

#[derive(Default)]
struct TenantAcl {
    sets: HashMap<i64, Arc<[String]>>,
    by_principal: HashMap<String, Vec<i64>>,
}

/// Per-tenant interned ACL sets, held in memory. Persistence is the store's job
/// (`memory_acl_sets`); this is the read-side index.
#[derive(Default)]
pub struct AclRegistry {
    tenants: RwLock<HashMap<String, TenantAcl>>,
}

impl std::fmt::Debug for AclRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AclRegistry")
            .field("tenants", &self.tenants.read().len())
            .finish()
    }
}

impl AclRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Intern a principal list for `tenant` and return its set id. Idempotent.
    pub fn register(&self, tenant: &str, principals: &[String]) -> i64 {
        let normalized = normalize_principals(principals);
        let id = acl_set_id(&normalized);
        let mut guard = self.tenants.write();
        let t = guard.entry(tenant.to_string()).or_default();
        if t.sets.contains_key(&id) {
            return id;
        }
        for p in &normalized {
            t.by_principal.entry(p.clone()).or_default().push(id);
        }
        t.sets.insert(id, normalized.into());
        id
    }

    /// Whether `set_id` is already interned for `tenant`.
    pub fn contains(&self, tenant: &str, set_id: i64) -> bool {
        self.tenants
            .read()
            .get(tenant)
            .is_some_and(|t| t.sets.contains_key(&set_id))
    }

    /// The principals of a set (sorted, de-duplicated), if known.
    pub fn principals(&self, tenant: &str, set_id: i64) -> Option<Arc<[String]>> {
        self.tenants
            .read()
            .get(tenant)
            .and_then(|t| t.sets.get(&set_id).cloned())
    }

    /// Every set of `tenant` that intersects `principals`. The empty set never intersects
    /// anything, so a row restricted to `[]` is allowed to nobody.
    pub fn allowed_sets(&self, tenant: &str, principals: &[String]) -> HashSet<i64> {
        let guard = self.tenants.read();
        let Some(t) = guard.get(tenant) else {
            return HashSet::new();
        };
        let mut out = HashSet::new();
        for p in principals {
            // An empty principal is meaningless; it must never match (`[""]` hashes like `[]`).
            if p.is_empty() {
                continue;
            }
            if let Some(ids) = t.by_principal.get(p) {
                out.extend(ids.iter().copied());
            }
        }
        out
    }

    /// Number of interned sets for a tenant.
    pub fn len(&self, tenant: &str) -> usize {
        self.tenants.read().get(tenant).map_or(0, |t| t.sets.len())
    }

    /// Whether the tenant has no interned set.
    pub fn is_empty(&self, tenant: &str) -> bool {
        self.len(tenant) == 0
    }

    /// Forget every set of a tenant (tenant erasure).
    pub fn clear_tenant(&self, tenant: &str) {
        self.tenants.write().remove(tenant);
    }

    /// Forget everything (before a reload from disk).
    pub fn clear(&self) {
        self.tenants.write().clear();
    }
}

/// What a caller may see, resolved once per request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AclView {
    /// No ACL filtering (internal callers, tenant-wide admin tooling).
    Bypass,
    /// Only unrestricted rows and rows whose set id is in this set.
    Allowed(HashSet<i64>),
}

impl AclView {
    /// The view of a caller that asserts no principals: unrestricted rows only.
    pub fn unrestricted_only() -> Self {
        AclView::Allowed(HashSet::new())
    }

    /// May a row with this `acl_set` be shown? `None` (unrestricted) is always permitted.
    pub fn permits(&self, acl_set: Option<i64>) -> bool {
        match (self, acl_set) {
            (AclView::Bypass, _) => true,
            (_, None) => true,
            (AclView::Allowed(s), Some(id)) => s.contains(&id),
        }
    }

    /// Whether this view applies no ACL filtering at all.
    pub fn is_bypass(&self) -> bool {
        matches!(self, AclView::Bypass)
    }

    /// May a memory carrying this (hydrated) `Memory.acl` be shown? `None` is unrestricted; an
    /// unknown set hydrates to `Some([])`, whose id is in nobody's allowed list. The set id is
    /// only hashed for a restricted row under a non-bypass view, so an unrestricted corpus pays
    /// one `Option` check per row.
    pub fn permits_acl(&self, acl: Option<&[String]>) -> bool {
        match (self, acl) {
            (AclView::Bypass, _) | (_, None) => true,
            (AclView::Allowed(s), Some(p)) => s.contains(&acl_set_id(p)),
        }
    }

    /// SQL fragment (`" AND (acl_set IS NULL OR acl_set IN (…))"`, or `""` for [`Self::Bypass`])
    /// restricting a query over `memories` to the rows this view permits. `col` is the (possibly
    /// alias-qualified) `acl_set` column. Ids are `i64`s formatted by us, never caller text.
    pub fn sql_clause(&self, col: &str) -> String {
        match self {
            AclView::Bypass => String::new(),
            AclView::Allowed(s) if s.is_empty() => format!(" AND {col} IS NULL"),
            AclView::Allowed(s) => {
                let mut ids: Vec<i64> = s.iter().copied().collect();
                ids.sort_unstable();
                let list = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
                format!(" AND ({col} IS NULL OR {col} IN ({list}))")
            }
        }
    }
}

/// The filterable facets of a document-derived memory. Stored as columns (`doc_source`,
/// `doc_container`, `doc_lang`, `doc_modified`); the other facets (title, url, …) live in
/// `metadata`.
///
/// Appending a field is safe; reordering or removing one is not (MessagePack structs are
/// positional, so keep every new field at the end and never `skip_serializing_if` here).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocFacets {
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub container: Option<String>,
    #[serde(default)]
    pub lang: Option<String>,
    #[serde(default)]
    pub modified_at: Option<DateTime<Utc>>,
}

impl DocFacets {
    /// True when no facet is set (used to keep the wire form of plain memories unchanged).
    pub fn is_empty(&self) -> bool {
        self.source.is_none()
            && self.container.is_none()
            && self.lang.is_none()
            && self.modified_at.is_none()
    }
}

/// Facet / project / path predicates for retrieval (applied by E2). Every empty field is
/// "no constraint"; set fields are ANDed; the values inside a list are ORed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchFilter {
    pub project: Option<String>,
    pub sources: Vec<String>,
    pub containers: Vec<String>,
    pub langs: Vec<String>,
    /// Inclusive lower bound on `modified_at`.
    pub modified_after: Option<DateTime<Utc>>,
    /// Exclusive upper bound on `modified_at`.
    pub modified_before: Option<DateTime<Utc>>,
    /// Prefix of the document path (the part of a section subject before `#`).
    pub path_prefix: Option<String>,
}

impl SearchFilter {
    /// Whether no constraint is set.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Does a memory with this `project`, `facets` and `subject` pass the filter?
    ///
    /// A constraint on a facet the memory does not have fails (a row without `modified_at` is
    /// never "after" anything). The document path of a section subject `path#Heading > Sub` is
    /// the part before the first `#`.
    pub fn matches_facets(
        &self,
        project: Option<&str>,
        facets: &DocFacets,
        subject: Option<&str>,
    ) -> bool {
        if let Some(p) = &self.project {
            if project != Some(p.as_str()) {
                return false;
            }
        }
        let one_of = |wanted: &[String], have: &Option<String>| {
            wanted.is_empty() || have.as_ref().is_some_and(|h| wanted.iter().any(|w| w == h))
        };
        if !one_of(&self.sources, &facets.source)
            || !one_of(&self.containers, &facets.container)
            || !one_of(&self.langs, &facets.lang)
        {
            return false;
        }
        if let Some(after) = self.modified_after {
            if !facets.modified_at.is_some_and(|m| m >= after) {
                return false;
            }
        }
        if let Some(before) = self.modified_before {
            if !facets.modified_at.is_some_and(|m| m < before) {
                return false;
            }
        }
        if let Some(prefix) = &self.path_prefix {
            let path = subject.map(|s| s.split('#').next().unwrap_or(s));
            if !path.is_some_and(|p| p.starts_with(prefix.as_str())) {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn set_id_ignores_order_and_duplicates() {
        let a = acl_set_id(&s(&["user:a@x.fr", "group:g1"]));
        let b = acl_set_id(&s(&["group:g1", "user:a@x.fr", "group:g1"]));
        assert_eq!(a, b);
        assert_ne!(a, acl_set_id(&s(&["user:a@x.fr"])));
    }

    #[test]
    fn set_id_is_stable_across_releases() {
        // Pinned: the id is persisted and replicated, so changing the derivation would orphan
        // every stored row. First 8 bytes of SHA-256("") are e3b0c44298fc1c14.
        assert_eq!(acl_set_id(&[]), 0xe3b0_c442_98fc_1c14_u64 as i64);
        // SHA-256("org:all") = ... computed independently with `sha256sum`.
        let direct = {
            let d = Sha256::digest(b"org:all");
            i64::from_be_bytes(d[..8].try_into().unwrap())
        };
        assert_eq!(acl_set_id(&s(&["org:all"])), direct);
    }

    #[test]
    fn empty_list_has_its_own_id_distinct_from_any_real_set() {
        let empty = acl_set_id(&[]);
        assert_ne!(empty, acl_set_id(&s(&["org:all"])));
        // `[]` and `[""]` both join to the empty string and so collide; an empty principal is
        // meaningless and matches nobody either way, so the collision is harmless.
        assert_eq!(empty, acl_set_id(&s(&[""])));
    }

    #[test]
    fn registry_allowed_sets_intersect() {
        let r = AclRegistry::new();
        let eng = r.register("t", &s(&["group:eng", "user:a@x.fr"]));
        let hr = r.register("t", &s(&["group:hr"]));
        let all = r.register("t", &s(&["org:all"]));
        let nobody = r.register("t", &[]);

        let a = r.allowed_sets("t", &s(&["user:a@x.fr", "org:all"]));
        assert_eq!(a, HashSet::from([eng, all]));
        assert!(!a.contains(&hr));
        assert!(!a.contains(&nobody));

        // The empty set is allowed to nobody, whatever the caller holds.
        assert!(!r
            .allowed_sets("t", &s(&["group:eng", "group:hr", "org:all"]))
            .contains(&nobody));
        // No principals => no set at all.
        assert!(r.allowed_sets("t", &[]).is_empty());
    }

    #[test]
    fn registry_is_tenant_isolated_and_idempotent() {
        let r = AclRegistry::new();
        let id = r.register("t1", &s(&["org:all"]));
        assert_eq!(id, r.register("t1", &s(&["org:all"])));
        assert_eq!(r.len("t1"), 1);
        assert!(r.allowed_sets("t2", &s(&["org:all"])).is_empty());
        assert!(r.principals("t2", id).is_none());
        assert_eq!(
            r.principals("t1", id).unwrap().as_ref(),
            &["org:all".to_string()]
        );
        r.clear_tenant("t1");
        assert!(r.is_empty("t1"));
    }

    #[test]
    fn view_permits() {
        let r = AclRegistry::new();
        let eng = r.register("t", &s(&["group:eng"]));
        let nobody = r.register("t", &[]);

        let bypass = AclView::Bypass;
        assert!(bypass.permits(None) && bypass.permits(Some(eng)) && bypass.permits(Some(nobody)));

        let only_unrestricted = AclView::unrestricted_only();
        assert!(only_unrestricted.permits(None));
        assert!(!only_unrestricted.permits(Some(eng)));

        let eng_member = AclView::Allowed(r.allowed_sets("t", &s(&["group:eng"])));
        assert!(eng_member.permits(None));
        assert!(eng_member.permits(Some(eng)));
        assert!(!eng_member.permits(Some(nobody)));
    }

    #[test]
    fn empty_principal_matches_nothing_and_acl_checks_agree_with_set_ids() {
        let r = AclRegistry::new();
        let blank = r.register("t", &s(&[""]));
        let nobody = r.register("t", &[]);
        assert_eq!(blank, nobody, "[\"\"] and [] share an id by construction");
        // A caller asserting "" must not read the rows of that id.
        assert!(r.allowed_sets("t", &s(&[""])).is_empty());

        let eng = r.register("t", &s(&["group:eng"]));
        r.register("t", &s(&["group:eng", "user:z@x.fr"]));
        let v = AclView::Allowed(r.allowed_sets("t", &s(&["group:eng"])));
        assert!(v.permits_acl(None));
        assert!(v.permits_acl(Some(&s(&["group:eng", "user:z@x.fr"]))));
        assert!(!v.permits_acl(Some(&s(&["group:hr"]))));
        assert!(!v.permits_acl(Some(&[])), "[] is visible to nobody");
        assert!(AclView::Bypass.permits_acl(Some(&[])));
        assert!(v.permits(Some(eng)));
    }

    #[test]
    fn sql_clause_shapes() {
        assert_eq!(AclView::Bypass.sql_clause("acl_set"), "");
        assert_eq!(
            AclView::unrestricted_only().sql_clause("m.acl_set"),
            " AND m.acl_set IS NULL"
        );
        let v = AclView::Allowed(HashSet::from([5, -3]));
        assert_eq!(
            v.sql_clause("acl_set"),
            " AND (acl_set IS NULL OR acl_set IN (-3,5))"
        );
    }

    fn ts(d: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, d, 0, 0, 0).unwrap()
    }

    #[test]
    fn filter_matches_facets() {
        let facets = DocFacets {
            source: Some("confluence".into()),
            container: Some("ENG".into()),
            lang: Some("fr".into()),
            modified_at: Some(ts(15)),
        };
        let subj = Some("confluence/acme.atlassian.net/ENG/42#Setup > Install");

        assert!(SearchFilter::default().matches_facets(None, &DocFacets::default(), None));
        assert!(SearchFilter::default().is_empty());

        let f = SearchFilter {
            project: Some("kb".into()),
            sources: s(&["sharepoint", "confluence"]),
            containers: s(&["ENG"]),
            langs: s(&["fr"]),
            modified_after: Some(ts(15)),
            modified_before: Some(ts(16)),
            path_prefix: Some("confluence/acme.atlassian.net/ENG/".into()),
        };
        assert!(f.matches_facets(Some("kb"), &facets, subj));
        // Each constraint, broken in turn.
        assert!(!f.matches_facets(Some("other"), &facets, subj));
        assert!(!f.matches_facets(None, &facets, subj));
        let mut g = facets.clone();
        g.source = Some("jira".into());
        assert!(!f.matches_facets(Some("kb"), &g, subj));
        g = facets.clone();
        g.container = Some("OPS".into());
        assert!(!f.matches_facets(Some("kb"), &g, subj));
        g = facets.clone();
        g.lang = None;
        assert!(!f.matches_facets(Some("kb"), &g, subj));
        g = facets.clone();
        g.modified_at = Some(ts(14));
        assert!(!f.matches_facets(Some("kb"), &g, subj)); // before `after`
        g.modified_at = Some(ts(16));
        assert!(!f.matches_facets(Some("kb"), &g, subj)); // `before` is exclusive
        g.modified_at = None;
        assert!(!f.matches_facets(Some("kb"), &g, subj)); // unknown date never matches a bound
        assert!(!f.matches_facets(
            Some("kb"),
            &facets,
            Some("confluence/acme.atlassian.net/OPS/1")
        ));
        assert!(!f.matches_facets(Some("kb"), &facets, None));
    }

    #[test]
    fn path_prefix_ignores_the_section_part() {
        let f = SearchFilter {
            path_prefix: Some("a/b".into()),
            ..Default::default()
        };
        let none = DocFacets::default();
        assert!(f.matches_facets(None, &none, Some("a/b/c#x")));
        assert!(f.matches_facets(None, &none, Some("a/b/c")));
        // The prefix must match the path, not the heading trail after `#`.
        assert!(!f.matches_facets(None, &none, Some("z#a/b")));
    }

    #[test]
    fn facets_default_is_empty_and_json_roundtrips() {
        assert!(DocFacets::default().is_empty());
        let f = DocFacets {
            source: Some("confluence".into()),
            modified_at: Some(ts(1)),
            ..Default::default()
        };
        assert!(!f.is_empty());
        let back: DocFacets = serde_json::from_str(&serde_json::to_string(&f).unwrap()).unwrap();
        assert_eq!(back, f);
        let sparse: DocFacets = serde_json::from_str("{}").unwrap();
        assert!(sparse.is_empty());
    }
}
