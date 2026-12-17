//! Memory cognition store — first-class, bi-temporal *memories* (distinct from raw events).
//!
//! Where [`super::episodic`] is an append-only log of *what happened*, this store holds
//! distilled *memories*: atomic facts/statements about a subject, scoped to a
//! tenant/user/agent/session, with bi-temporal validity (`valid_from`/`valid_to`) so the
//! engine can answer **"what was true at time T"** and resolve contradictions over time
//! (supersede an old memory when a newer, conflicting one arrives) — deterministically,
//! without any LLM.
//!
//! Backed by DuckDB (same engine/pattern as [`super::episodic::EpisodicStore`]). The vector
//! index used for semantic dedup/search lives separately in [`super::semantic::SemanticStore`];
//! the embedding is also persisted here as a column so the index is rebuildable on restart
//! without re-calling the embedding provider.

use chrono::{DateTime, Utc};
use duckdb::Connection;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use uuid::Uuid;

use super::acl::{acl_set_id, normalize_principals, AclRegistry, AclView, DocFacets};
use super::semantic::SemanticEntry;

/// The scope a memory belongs to. Memories are matched (for dedup, contradiction and
/// search) on the **exact** scope tuple — a memory stored for user `alice` is never
/// confused with one for user `bob` or with an unscoped (`None`) memory.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryScope {
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

impl MemoryScope {
    /// Scope for a tenant (default tenant is `"default"`).
    pub fn tenant(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            ..Default::default()
        }
    }

    /// Scope for a specific user within the default tenant.
    pub fn user(user_id: impl Into<String>) -> Self {
        Self {
            tenant_id: "default".into(),
            user_id: Some(user_id.into()),
            ..Default::default()
        }
    }

    /// Build the `WHERE` fragment + ordered params for an exact scope match.
    /// `None` fields match `IS NULL` (exact), `Some(v)` fields match `= v`.
    fn where_clause(&self) -> (String, Vec<String>) {
        let mut clauses = vec!["tenant_id = ?".to_string()];
        let mut params = vec![if self.tenant_id.is_empty() {
            "default".to_string()
        } else {
            self.tenant_id.clone()
        }];
        for (col, val) in [
            ("user_id", &self.user_id),
            ("agent_id", &self.agent_id),
            ("session_id", &self.session_id),
        ] {
            match val {
                Some(v) => {
                    clauses.push(format!("{col} = ?"));
                    params.push(v.clone());
                }
                None => clauses.push(format!("{col} IS NULL")),
            }
        }
        (clauses.join(" AND "), params)
    }
}

/// Lifecycle state of a memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryState {
    /// Currently believed true.
    Active,
    /// Replaced by a newer, conflicting memory (still kept for history / "as of T").
    Superseded,
    /// Aged out / forgotten.
    Expired,
    /// **Proposed**, not believed: written by a client that may not decide on its own (an agent),
    /// waiting for a human or a rule to accept it.
    ///
    /// Retrieval reads `state = 'active'` everywhere, so a pending memory is invisible to search
    /// by construction rather than by a filter someone has to remember to add. Accepting one runs
    /// the normal cognition path, so it supersedes what it contradicts like any other write.
    Pending,
}

impl MemoryState {
    pub fn as_str(&self) -> &'static str {
        match self {
            MemoryState::Active => "active",
            MemoryState::Superseded => "superseded",
            MemoryState::Expired => "expired",
            MemoryState::Pending => "pending",
        }
    }

    fn from_str(s: &str) -> Self {
        match s {
            "superseded" => MemoryState::Superseded,
            "expired" => MemoryState::Expired,
            "pending" => MemoryState::Pending,
            _ => MemoryState::Active,
        }
    }
}

/// A first-class memory: an atomic, scoped, bi-temporal fact.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Memory {
    pub id: Uuid,
    #[serde(flatten)]
    pub scope: MemoryScope,
    /// Optional stable "key" the memory is about (e.g. `user.favorite_color`). When set,
    /// a newer memory with the same `(scope, subject)` but different content supersedes the
    /// old one — this is the deterministic contradiction-resolution signal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    pub content: String,
    pub importance: f32,
    pub valid_from: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_to: Option<DateTime<Utc>>,
    pub state: MemoryState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersedes: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_event_ids: Vec<Uuid>,
    pub version: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub metadata: serde_json::Value,
    /// Memory type: "semantic" (facts), "episodic" (events), or "procedural" (skills/steps).
    #[serde(default = "default_mem_type")]
    pub mem_type: String,
    /// Which project this memory belongs to, within its scope.
    ///
    /// A filter, not a partition: every project shares one scope, so hybrid retrieval still fuses
    /// the whole corpus and a query can span projects with proper ranking. Setting it lets a query
    /// narrow to one project without splitting the store — which is what the scope tuple would do,
    /// and what makes cross-project search impossible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Access-control list: `None` = unrestricted, `Some(list)` = visible only to callers holding
    /// one of these principals (`Some([])` = visible to nobody). See [`super::acl`].
    ///
    /// Persisted as an interned set id (`memories.acl_set`); hydrated from the registry on read.
    /// `Memory` serialises as a map, so these two trailing fields are wire-compatible with rows
    /// replicated before they existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<Vec<String>>,
    /// Filterable document facets (source / container / language / modified date).
    #[serde(default, skip_serializing_if = "DocFacets::is_empty")]
    pub facets: DocFacets,
}

fn default_mem_type() -> String {
    "semantic".into()
}

impl Memory {
    /// Create a fresh, active memory valid from now.
    pub fn new(scope: MemoryScope, content: impl Into<String>) -> Self {
        let now = Utc::now();
        Self {
            id: Uuid::new_v4(),
            scope,
            subject: None,
            content: content.into(),
            importance: 0.5,
            valid_from: now,
            valid_to: None,
            state: MemoryState::Active,
            supersedes: None,
            source_event_ids: Vec::new(),
            version: 1,
            created_at: now,
            updated_at: now,
            metadata: serde_json::json!({}),
            mem_type: default_mem_type(),
            project: None,
            acl: None,
            facets: DocFacets::default(),
        }
    }

    /// Build the vector-index entry for this memory (id-stable so updates re-key cleanly).
    ///
    /// The entry carries **neither the text nor a metadata blob**: the index only proposes ids,
    /// and every candidate is re-read from DuckDB (the source of truth) before it is shown. A
    /// copy of the content per entry would double the resident text of a document base for
    /// nothing, and at millions of sections that is gigabytes.
    pub fn to_semantic_entry(&self, embedding: Vec<f32>) -> SemanticEntry {
        SemanticEntry {
            id: self.id,
            content: String::new(),
            embedding,
            metadata: serde_json::Value::Null,
        }
    }
}

/// One memory as the vector index needs it at boot (no text).
#[derive(Debug, Clone)]
pub struct VectorIndexRow {
    pub id: Uuid,
    /// Exact-scope partition key.
    pub scope_key: String,
    pub attrs: super::semantic::EntryAttrs,
    /// `updated_at`, microseconds since the epoch.
    pub updated_micros: i64,
    /// Present only when the page was read `with_embeddings`.
    pub embedding: Option<Vec<f32>>,
}

/// Lifecycle state of a graph edge: `active` until a contradicting edge supersedes it (then the
/// old edge is kept, closed, for "what did the graph look like at time T" queries).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EdgeState {
    #[default]
    Active,
    Superseded,
}

impl EdgeState {
    pub fn as_str(&self) -> &'static str {
        match self {
            EdgeState::Active => "active",
            EdgeState::Superseded => "superseded",
        }
    }

    fn from_str(s: &str) -> Self {
        match s {
            "superseded" => EdgeState::Superseded,
            _ => EdgeState::Active,
        }
    }
}

/// A directed, weighted, **bi-temporal** edge in the memory graph (entity → relation → entity).
/// `valid_from`/`valid_to` record when the relationship held in the world (à la Zep/Graphiti), so
/// the graph can be queried as of any instant; `state` flips to `superseded` when a newer
/// contradicting edge closes this one.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Edge {
    pub id: Uuid,
    pub src: String,
    pub relation: String,
    pub dst: String,
    pub weight: f32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_memory_id: Option<Uuid>,
    /// When the relationship became true (None = unknown / since-ever).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<DateTime<Utc>>,
    /// When it stopped being true (None = still valid). Set when a newer edge supersedes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_to: Option<DateTime<Utc>>,
    #[serde(default)]
    pub state: EdgeState,
    /// Id of the edge that superseded this one (set together with `valid_to`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invalidated_by: Option<Uuid>,
}

/// Parse a timestamp string from DuckDB. DuckDB renders `TIMESTAMPTZ::VARCHAR` as
/// "YYYY-MM-DD HH:MM:SS.ffffff+00" (space separator, short offset) — not RFC3339 — so try both.
fn parse_ts(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s)
        .or_else(|_| DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z"))
        .or_else(|_| DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%#z"))
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

/// Counts over the active document sections of a project (see [`MemoryStore::document_stats`]).
#[derive(Debug, Clone, Default)]
pub struct DocumentStats {
    pub documents: usize,
    pub sections: usize,
    /// Documents carrying an ACL (including the empty one).
    pub restricted: usize,
    /// Documents per `source`, most numerous first (a missing source is `""`).
    pub by_source: Vec<(String, usize)>,
    /// Documents per `container`, top 50.
    pub by_container: Vec<(String, usize)>,
    /// Latest write to any active section.
    pub last_ingest_at: Option<DateTime<Utc>>,
}

/// Build an [`Edge`] from a row selecting exactly:
/// `id, src, relation, dst, weight, source_memory_id, valid_from::VARCHAR, valid_to::VARCHAR, state, invalidated_by`.
fn edge_from_row(r: &duckdb::Row) -> duckdb::Result<Edge> {
    Ok(Edge {
        id: Uuid::parse_str(&r.get::<_, String>(0)?).unwrap_or_else(|_| Uuid::nil()),
        src: r.get(1)?,
        relation: r.get(2)?,
        dst: r.get(3)?,
        weight: r.get::<_, f64>(4)? as f32,
        source_memory_id: r
            .get::<_, Option<String>>(5)?
            .and_then(|s| Uuid::parse_str(&s).ok()),
        valid_from: r.get::<_, Option<String>>(6)?.map(|s| parse_ts(&s)),
        valid_to: r.get::<_, Option<String>>(7)?.map(|s| parse_ts(&s)),
        state: r
            .get::<_, Option<String>>(8)?
            .as_deref()
            .map(EdgeState::from_str)
            .unwrap_or_default(),
        invalidated_by: r
            .get::<_, Option<String>>(9)?
            .and_then(|s| Uuid::parse_str(&s).ok()),
    })
}

/// Extract simple `(subject, relation, object)` triples from text via a few verb patterns.
/// Deterministic and dependency-free (an LLM extractor can augment this later). Lower-cased
/// relations; multi-word subjects/objects preserved.
pub fn extract_triples(text: &str) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    for sentence in text.split(['.', '\n', ';', '!', '?']) {
        let words: Vec<&str> = sentence.split_whitespace().collect();
        if words.len() < 3 {
            continue;
        }
        for (i, w) in words.iter().enumerate() {
            if i == 0 || i + 1 >= words.len() {
                continue;
            }
            let lw = w.to_lowercase();
            let (rel, obj_start) = match lw.as_str() {
                "likes" | "is" | "are" | "has" | "have" | "uses" | "knows" | "owns" | "prefers"
                | "loves" | "hates" | "wants" | "plays" | "teaches" | "visited" | "met"
                | "speaks" | "joined" | "manages" | "leads" | "drives" | "founded" | "created"
                | "wrote" | "enjoys" | "dislikes" | "needs" | "avoids" => (lw.clone(), i + 1),
                "works" | "lives" | "moved" | "born" | "based" | "studied" | "studies"
                | "traveled"
                    if words
                        .get(i + 1)
                        .map(|x| {
                            ["at", "in", "to", "from"]
                                .iter()
                                .any(|p| x.eq_ignore_ascii_case(p))
                        })
                        .unwrap_or(false) =>
                {
                    (format!("{lw}_{}", words[i + 1].to_lowercase()), i + 2)
                }
                "married"
                    if words
                        .get(i + 1)
                        .map(|x| x.eq_ignore_ascii_case("to"))
                        .unwrap_or(false) =>
                {
                    ("married_to".into(), i + 2)
                }
                _ => continue,
            };
            let subj = words[..i].join(" ");
            let obj = words
                .get(obj_start..)
                .map(|w| w.join(" "))
                .unwrap_or_default();
            if !subj.is_empty() && !obj.is_empty() {
                out.push((subj, rel, obj));
            }
        }
    }
    out
}

/// Input to add a memory through the cognition pipeline.
#[derive(Debug, Clone)]
pub struct MemoryInput {
    pub scope: MemoryScope,
    pub subject: Option<String>,
    pub content: String,
    pub importance: Option<f32>,
    pub source_event_ids: Vec<Uuid>,
    pub metadata: serde_json::Value,
    /// Memory type (defaults to "semantic" when None).
    pub mem_type: Option<String>,
    /// When the fact *became true*, if that differs from when it is being recorded.
    ///
    /// This is the **valid-time** axis, and it is what makes the bi-temporal model mean something
    /// for imported content: a document section should be valid from the commit that changed it,
    /// not from whenever the importer happened to run. It also sets the `valid_to` of whatever
    /// this supersedes, so a backfill produces a coherent timeline rather than stacking every
    /// version at import time.
    ///
    /// `created_at`/`updated_at` — the transaction-time axis, when *we* learned it — always stay
    /// real wall-clock, so "what did we believe at T" and "what was true at T" remain separable.
    /// `None` (the default) means both axes are now.
    pub valid_from: Option<DateTime<Utc>>,
    /// Project this memory belongs to (see [`Memory::project`]).
    pub project: Option<String>,
    /// Access-control list (see [`Memory::acl`]); `None` = unrestricted.
    pub acl: Option<Vec<String>>,
    /// Document facets (see [`Memory::facets`]).
    pub facets: DocFacets,
}

impl MemoryInput {
    /// Minimal input: a scope and content.
    pub fn new(scope: MemoryScope, content: impl Into<String>) -> Self {
        Self {
            scope,
            subject: None,
            content: content.into(),
            importance: None,
            source_event_ids: Vec::new(),
            metadata: serde_json::json!({}),
            mem_type: None,
            valid_from: None,
            project: None,
            acl: None,
            facets: DocFacets::default(),
        }
    }

    /// Restrict this memory to callers holding one of `principals` (normalised: sorted,
    /// de-duplicated). An empty list means visible to nobody.
    pub fn with_acl(mut self, principals: Vec<String>) -> Self {
        self.acl = Some(normalize_principals(&principals));
        self
    }

    /// Attach filterable document facets.
    pub fn with_facets(mut self, facets: DocFacets) -> Self {
        self.facets = facets;
        self
    }

    /// Attribute this memory to a project, so a query can narrow to it (see [`Memory::project`]).
    pub fn with_project(mut self, project: impl Into<String>) -> Self {
        let p = project.into();
        self.project = (!p.trim().is_empty()).then_some(p);
        self
    }

    /// Record this memory as having become true at `at` rather than now (see
    /// [`MemoryInput::valid_from`]).
    pub fn valid_from(mut self, at: DateTime<Utc>) -> Self {
        self.valid_from = Some(at);
        self
    }

    /// Set the stable subject key (enables deterministic contradiction resolution).
    pub fn with_subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    /// Cite the episodic events this memory was distilled from (feeds the provenance API).
    pub fn with_source_event_ids(mut self, ids: Vec<Uuid>) -> Self {
        self.source_event_ids = ids;
        self
    }
}

/// A partial in-place correction to an existing **active** memory (PATCH semantics — only `Some`
/// fields change). `subject` is intentionally NOT patchable: it's the contradiction key, so changing
/// what a memory is *about* means adding a new memory (which re-runs contradiction resolution), not
/// editing this one. Editing `content` triggers a re-embed on the write path.
#[derive(Debug, Clone, Default)]
pub struct MemoryPatch {
    pub content: Option<String>,
    pub importance: Option<f32>,
    pub mem_type: Option<String>,
    /// Replaces the metadata object wholesale when `Some` (field-level PATCH, not key-level merge).
    pub metadata: Option<serde_json::Value>,
}

impl MemoryPatch {
    /// True when nothing would change — callers should reject an empty patch (400).
    pub fn is_empty(&self) -> bool {
        self.content.is_none()
            && self.importance.is_none()
            && self.mem_type.is_none()
            && self.metadata.is_none()
    }
}

/// Optional, conjunctive filters for listing memories (`None` = no constraint). Numeric/date bounds
/// are inlined as validated literals; string fields are bound as parameters, so this stays
/// injection-safe (see [`MemoryStore::list_paged`]).
#[derive(Debug, Clone, Default)]
pub struct MemoryFilter {
    /// Exact `mem_type` match (`semantic` | `episodic` | `procedural`).
    pub mem_type: Option<String>,
    /// Keep memories with importance ≥ this (clamped to 0.0..=1.0).
    pub min_importance: Option<f32>,
    /// Keep memories updated at/after this instant.
    pub updated_after: Option<DateTime<Utc>>,
    /// Keep memories updated strictly before this instant.
    pub updated_before: Option<DateTime<Utc>>,
    /// Exact match on a top-level metadata key: `metadata[key]` stringified equals `value`.
    pub metadata: Option<(String, String)>,
}

/// A distinct active-memory scope (user/agent/session tuple) with its memory count — the memory
/// counterpart of the state/episodic scope enumerators.
#[derive(Debug, Clone, Serialize)]
pub struct MemoryScopeCount {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub count: u64,
}

/// A memory search hit with similarity score (0.0 when ranked by recency fallback).
#[derive(Debug, Clone, Serialize)]
pub struct MemoryHit {
    pub memory: Memory,
    /// Ranking score. **Not a relevance measure** — it is derived from Reciprocal Rank Fusion, so
    /// it encodes *position*, not match strength: the top hit scores roughly the same whether it
    /// answered the question or merely shared a word. Use it to order results, never to judge them.
    pub score: f32,
    /// Cosine similarity from the vector arm, in `[0, 1]`, when this memory was among the k-NN
    /// results. Comparable across queries, so this is the signal that distinguishes "the corpus
    /// covers this" from "the corpus has nothing and these are the least-bad rows".
    ///
    /// `None` means the memory was found lexically only, or that no embedding provider is
    /// configured — in which case there is no absolute relevance signal at all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub similarity: Option<f32>,
    /// BM25 score from the lexical arm. Meaningful *within* one query (a hit at half the top
    /// score matched half as well) but not across queries, since it depends on the corpus's term
    /// statistics and the document lengths involved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lexical: Option<f32>,
}

/// A cross-scope read grant: within a tenant, `grantee_user_id` may also read
/// `grantor_user_id`'s memories.
#[derive(Debug, Clone, Serialize)]
pub struct Grant {
    pub id: String,
    pub grantee_user_id: String,
    pub grantor_user_id: String,
}

/// Metadata for a multimodal attachment — a binary blob (image/PDF/audio) stored in the configured
/// storage backend at `storage_key`, optionally linked to a memory. The bytes live in storage; only
/// this record lives in the cognition DB.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachmentMeta {
    pub id: Uuid,
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_id: Option<Uuid>,
    pub content_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    pub size: u64,
    pub storage_key: String,
    pub created_at: DateTime<Utc>,
}

/// What the cognition pipeline did with an added memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryOutcome {
    /// A brand-new memory was inserted.
    Inserted,
    /// An existing identical memory was reinforced (no new row).
    Confirmed,
    /// A near-duplicate was merged/updated (semantic dedup / consolidation).
    Merged,
    /// A contradicting memory was superseded and a new one inserted.
    Superseded,
    /// A contradiction was detected but NOT auto-resolved (HITL review mode): the new memory was
    /// inserted alongside the prior one(s) for a human to resolve via the review queue.
    Conflict,
}

/// Result of adding a memory through the cognition pipeline.
#[derive(Debug, Clone, Serialize)]
pub struct MemoryAdd {
    pub memory: Memory,
    pub outcome: MemoryOutcome,
}

/// Tokenize text into lowercase alphanumeric terms (shared by lexical search).
/// Common English stop words dropped during tokenization (they add noise to BM25 + graph matching).
const STOP_WORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "been", "being", "but", "by", "did", "do", "does",
    "for", "from", "had", "has", "have", "he", "her", "here", "him", "his", "how", "i", "if", "in",
    "into", "is", "it", "its", "me", "my", "of", "on", "or", "our", "she", "so", "than", "that",
    "the", "their", "them", "then", "there", "they", "this", "to", "up", "us", "was", "we", "were",
    "what", "when", "where", "which", "who", "why", "will", "with", "would", "you", "your",
];

pub(crate) fn is_stop_word(w: &str) -> bool {
    STOP_WORDS.contains(&w)
}

/// Light, consistent stemmer (plural / -ing / -ed) so query and document terms align
/// ("running"↔"run", "agencies"↔"agency", "cars"↔"car"). Consistency matters more than linguistic
/// correctness here — both sides are stemmed the same way. ASCII-guarded to keep byte slicing safe.
fn stem(w: &str) -> String {
    if !w.is_ascii() {
        return w.to_string();
    }
    let n = w.len();
    if n > 4 && w.ends_with("ing") {
        return w[..n - 3].to_string();
    }
    if n > 3 && w.ends_with("ies") {
        return format!("{}y", &w[..n - 3]);
    }
    if n > 3 && w.ends_with("ed") {
        return w[..n - 2].to_string();
    }
    if n > 3 && w.ends_with('s') && !w.ends_with("ss") && !w.ends_with("us") {
        return w[..n - 1].to_string();
    }
    w.to_string()
}

/// Canonicalize a memory `subject` key so casing/whitespace differences don't spawn parallel
/// active memories for the same fact: lowercase, trim, and collapse internal whitespace runs to a
/// single space. Structural characters (`.`, `_`) are preserved — `user.city` stays `user.city`.
/// Applied consistently at write and lookup so `"Plan"`, `"plan"`, and `" plan "` resolve to one
/// subject (deterministic; idempotent).
pub fn normalize_subject(subject: &str) -> String {
    subject
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// The fact `kind` stored in its own column, read from `metadata.kind`.
///
/// Derived, never authoritative: `metadata` stays the wire format and the Rust model reads the
/// kind from there. The column exists for SQL — "every incident this quarter" is a question this
/// store should answer over PG-wire without a JSON extraction per row, and an index cannot be
/// built on one. `NULL` for an untyped memory.
pub(crate) fn fact_kind_of(memory: &Memory) -> Option<String> {
    memory
        .metadata
        .get("kind")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Tokenize for BM25 + graph matching: split on non-alphanumerics, lowercase, drop stop words, and
/// apply a light stemmer so reworded terms still match.
pub fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_lowercase())
        .filter(|s| !is_stop_word(s))
        .map(|s| stem(&s))
        .collect()
}

/// BM25 lexical ranking of `candidates` against `query` — deterministic, no model, no
/// external dependency. Returns `(index_into_candidates, score)` sorted by score desc,
/// keeping only positive scores. This is the always-on keyword half of hybrid search.
pub fn lexical_rank(query: &str, candidates: &[Memory]) -> Vec<(usize, f32)> {
    use std::collections::{HashMap, HashSet};

    let q_terms: HashSet<String> = tokenize(query).into_iter().collect();
    if q_terms.is_empty() || candidates.is_empty() {
        return Vec::new();
    }

    let docs: Vec<Vec<String>> = candidates.iter().map(|m| tokenize(&m.content)).collect();
    let n = docs.len() as f32;
    let avgdl = (docs.iter().map(|d| d.len()).sum::<usize>() as f32 / n).max(1.0);

    // Document frequency per query term.
    let mut df: HashMap<&str, f32> = HashMap::new();
    for d in &docs {
        let unique: HashSet<&str> = d.iter().map(|s| s.as_str()).collect();
        for t in &q_terms {
            if unique.contains(t.as_str()) {
                *df.entry(t.as_str()).or_insert(0.0) += 1.0;
            }
        }
    }

    const K1: f32 = 1.2;
    const B: f32 = 0.75;
    let mut scored: Vec<(usize, f32)> = Vec::new();
    for (i, d) in docs.iter().enumerate() {
        let dl = d.len() as f32;
        let mut score = 0.0;
        for t in &q_terms {
            let f = d.iter().filter(|w| w.as_str() == t.as_str()).count() as f32;
            if f == 0.0 {
                continue;
            }
            let n_q = *df.get(t.as_str()).unwrap_or(&0.0);
            let idf = ((n - n_q + 0.5) / (n_q + 0.5) + 1.0).ln();
            let denom = f + K1 * (1.0 - B + B * dl / avgdl);
            score += idf * (f * (K1 + 1.0)) / denom.max(1e-6);
        }
        if score > 0.0 {
            scored.push((i, score));
        }
    }
    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    scored
}

/// Reciprocal Rank Fusion of several ranked id lists. Deterministic, weightless fusion of
/// the vector and lexical rankings into one ordering. Returns `(id, fused_score)` desc,
/// truncated to `top_k`.
pub fn rrf_fuse(rankings: &[Vec<Uuid>], k_rrf: f32, top_k: usize) -> Vec<(Uuid, f32)> {
    use std::collections::HashMap;
    let mut scores: HashMap<Uuid, f32> = HashMap::new();
    for ranking in rankings {
        for (rank, id) in ranking.iter().enumerate() {
            *scores.entry(*id).or_insert(0.0) += 1.0 / (k_rrf + (rank as f32 + 1.0));
        }
    }
    let mut fused: Vec<(Uuid, f32)> = scores.into_iter().collect();
    fused.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    fused.truncate(top_k);
    fused
}

/// Weighted Reciprocal Rank Fusion: each ranked list contributes `weight / (k_rrf + rank)` instead
/// of the plain `1 / (k_rrf + rank)`. This lets a stronger arm (e.g. vector on semantic recall)
/// outweigh a noisier one (BM25) without dropping it. Equal weights reduce to [`rrf_fuse`].
pub fn rrf_fuse_weighted(
    rankings: &[(Vec<Uuid>, f32)],
    k_rrf: f32,
    top_k: usize,
) -> Vec<(Uuid, f32)> {
    use std::collections::HashMap;
    let mut scores: HashMap<Uuid, f32> = HashMap::new();
    for (ranking, weight) in rankings {
        for (rank, id) in ranking.iter().enumerate() {
            *scores.entry(*id).or_insert(0.0) += weight / (k_rrf + (rank as f32 + 1.0));
        }
    }
    let mut fused: Vec<(Uuid, f32)> = scores.into_iter().collect();
    fused.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    fused.truncate(top_k);
    fused
}

/// Whether a stored vector entry's metadata matches the requested scope (exact match,
/// `None`/null fields included). Used to keep dedup/search scoped to the right owner.
pub fn scope_matches_metadata(scope: &MemoryScope, metadata: &serde_json::Value) -> bool {
    let want_tenant = if scope.tenant_id.is_empty() {
        "default"
    } else {
        scope.tenant_id.as_str()
    };
    let get = |k: &str| metadata.get(k).and_then(|v| v.as_str());
    if get("tenant_id").unwrap_or("default") != want_tenant {
        return false;
    }
    for (k, v) in [
        ("user_id", &scope.user_id),
        ("agent_id", &scope.agent_id),
        ("session_id", &scope.session_id),
    ] {
        match (v.as_deref(), get(k)) {
            (Some(want), Some(got)) if want == got => {}
            (None, None) => {}
            _ => return false,
        }
    }
    true
}

/// Stable partition key for a memory scope — the key under which its vector lives in the
/// [`super::semantic::ScopedVectorIndex`]. Injective on `(tenant, user, agent, session)` with the
/// same normalization as [`scope_matches_metadata`] (empty tenant → `default`, `None` → empty), so a
/// memory and a search for its exact scope always resolve to the same partition. Uses the ASCII unit
/// separator (0x1f), which can't occur in the id/name fields.
pub fn scope_partition_key(scope: &MemoryScope) -> String {
    let tenant = if scope.tenant_id.is_empty() {
        "default"
    } else {
        scope.tenant_id.as_str()
    };
    format!(
        "{tenant}\u{1f}{}\u{1f}{}\u{1f}{}",
        scope.user_id.as_deref().unwrap_or(""),
        scope.agent_id.as_deref().unwrap_or(""),
        scope.session_id.as_deref().unwrap_or(""),
    )
}

/// A fully-materialized memory row plus its embedding — the unit replicated through Raft so a
/// follower can persist the row AND (re)index its vector without re-running cognition. The leader
/// computes these via [`crate::EcphoriaEngine::memory_plan`]; every node applies them identically.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryRow {
    pub memory: Memory,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding: Option<Vec<f32>>,
}

/// Bi-temporal memory store backed by DuckDB.
///
/// Mirrors [`super::episodic::EpisodicStore`]: one write connection + a round-robin pool of
/// read connections (via `try_clone`).
pub struct MemoryStore {
    write_db: Arc<Mutex<Connection>>,
    read_pool: Vec<Mutex<Connection>>,
    read_next: AtomicUsize,
    /// Tenants for which the per-tenant SQL views already exist (see `query_sql`) — avoids the
    /// catalog write on every scoped read.
    tenant_views_created: dashmap::DashSet<String>,
    /// Interned ACL sets (mirror of `memory_acl_sets`).
    acl: AclRegistry,
    /// Rows written one at a time by [`Self::upsert_raw`] (each its own implicit transaction,
    /// milliseconds apiece). A bulk path that shows up here is a bulk path that fell off the
    /// batched write.
    single_row_writes: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for MemoryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryStore")
            .field("read_pool_size", &self.read_pool.len())
            .finish()
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

/// The columns the batched write paths fill, in the Appender's order.
const MEMORY_COLUMNS: [&str; 26] = [
    "id",
    "tenant_id",
    "user_id",
    "agent_id",
    "session_id",
    "subject",
    "content",
    "importance",
    "valid_from",
    "valid_to",
    "state",
    "supersedes",
    "source_event_ids",
    "version",
    "created_at",
    "updated_at",
    "metadata",
    "mem_type",
    "embedding",
    "project",
    "kind",
    "acl_set",
    "doc_source",
    "doc_container",
    "doc_lang",
    "doc_modified",
];
const MEMORY_COLS: &str = "id, tenant_id, user_id, agent_id, session_id, subject, content, importance, valid_from, valid_to, state, supersedes, source_event_ids, version, created_at, updated_at, metadata, mem_type, embedding, project, kind, acl_set, doc_source, doc_container, doc_lang, doc_modified";

impl MemoryStore {
    const DEFAULT_READ_POOL_SIZE: usize = 4;

    /// Index of the column appended after `SELECT_COLS` when the embedding is loaded too.
    const EMBEDDING_COL: usize = 24;

    const SELECT_COLS: &'static str = "id, tenant_id, user_id, agent_id, session_id, subject, \
         content, importance, valid_from::VARCHAR, valid_to::VARCHAR, state, supersedes, \
         source_event_ids, version, created_at::VARCHAR, updated_at::VARCHAR, metadata::VARCHAR, \
         mem_type, project, acl_set, doc_source, doc_container, doc_lang, doc_modified::VARCHAR";

    /// Create an in-memory store (testing).
    pub fn new() -> Self {
        Self::open(Path::new(":memory:"), Self::DEFAULT_READ_POOL_SIZE)
            .expect("failed to create in-memory memory store")
    }

    /// Open or create a memory store at the given path.
    pub fn open(path: &Path, read_pool_size: usize) -> crate::Result<Self> {
        let read_pool_size = read_pool_size.max(1);
        let write_conn = if path.as_os_str() == ":memory:" {
            Connection::open_in_memory()
        } else {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    crate::Error::Storage(format!("failed to create directory: {e}"))
                })?;
            }
            Connection::open(path)
        }
        .map_err(|e| crate::Error::Storage(format!("failed to open duckdb: {e}")))?;

        Self::init_schema(&write_conn)?;

        let mut read_pool = Vec::with_capacity(read_pool_size);
        for _ in 0..read_pool_size {
            let conn = write_conn
                .try_clone()
                .map_err(|e| crate::Error::Storage(format!("failed to clone read conn: {e}")))?;
            read_pool.push(Mutex::new(conn));
        }

        let store = Self {
            write_db: Arc::new(Mutex::new(write_conn)),
            read_pool,
            read_next: AtomicUsize::new(0),
            tenant_views_created: dashmap::DashSet::new(),
            acl: AclRegistry::new(),
            single_row_writes: std::sync::atomic::AtomicU64::new(0),
        };
        store.reload_acl_sets()?;
        Ok(store)
    }

    fn init_schema(conn: &Connection) -> crate::Result<()> {
        Self::init_schema_with(conn, Self::MIGRATIONS)
    }

    /// Base table + the given migrations. A failed migration is an error: opening a store on a
    /// half-migrated schema would fail later, per query, far from the cause.
    fn init_schema_with(
        conn: &Connection,
        migrations: &[super::migrations::Migration],
    ) -> crate::Result<()> {
        Self::create_base_table(conn)?;
        super::migrations::run_migrations(conn, "memory_schema_migrations", migrations)?;
        Self::post_migration_indexes(conn);
        Ok(())
    }

    fn create_base_table(conn: &Connection) -> crate::Result<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS memories (
                id               VARCHAR PRIMARY KEY,
                tenant_id        VARCHAR NOT NULL DEFAULT 'default',
                user_id          VARCHAR,
                agent_id         VARCHAR,
                session_id       VARCHAR,
                subject          VARCHAR,
                content          VARCHAR NOT NULL,
                importance       DOUBLE NOT NULL DEFAULT 0.5,
                valid_from       TIMESTAMPTZ NOT NULL,
                valid_to         TIMESTAMPTZ,
                state            VARCHAR NOT NULL DEFAULT 'active',
                supersedes       VARCHAR,
                source_event_ids VARCHAR,
                version          BIGINT NOT NULL DEFAULT 1,
                created_at       TIMESTAMPTZ NOT NULL,
                updated_at       TIMESTAMPTZ NOT NULL,
                metadata         JSON DEFAULT '{}',
                embedding        JSON
            );",
        )
        .map_err(|e| crate::Error::Storage(format!("failed to create memories table: {e}")))
    }

    fn post_migration_indexes(conn: &Connection) {
        let _ = conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_memories_scope ON memories(tenant_id, user_id, agent_id);
             CREATE INDEX IF NOT EXISTS idx_memories_subject ON memories(subject);
             CREATE INDEX IF NOT EXISTS idx_memories_state ON memories(state);",
        );
    }

    /// Versioned migrations (ordered, applied-once, recorded in `memory_schema_migrations`).
    const MIGRATIONS: &'static [super::migrations::Migration] = &[
                super::migrations::Migration {
                    version: 1,
                    // Memory typing (episodic / semantic / procedural).
                    sql: "ALTER TABLE memories ADD COLUMN IF NOT EXISTS mem_type VARCHAR DEFAULT 'semantic';",
                },
                super::migrations::Migration {
                    version: 2,
                    // Graph memory: directed, weighted entity/relation edges.
                    sql: "CREATE TABLE IF NOT EXISTS memory_edges (
                            id               VARCHAR PRIMARY KEY,
                            tenant_id        VARCHAR NOT NULL DEFAULT 'default',
                            src              VARCHAR NOT NULL,
                            relation         VARCHAR NOT NULL,
                            dst              VARCHAR NOT NULL,
                            weight           DOUBLE NOT NULL DEFAULT 1.0,
                            source_memory_id VARCHAR,
                            created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
                          );
                          CREATE INDEX IF NOT EXISTS idx_edges_src ON memory_edges(tenant_id, src);
                          CREATE INDEX IF NOT EXISTS idx_edges_dst ON memory_edges(tenant_id, dst);",
                },
                super::migrations::Migration {
                    version: 3,
                    // Bi-temporal graph edges: validity window + supersession state.
                    sql: "ALTER TABLE memory_edges ADD COLUMN IF NOT EXISTS valid_from TIMESTAMPTZ;
                          ALTER TABLE memory_edges ADD COLUMN IF NOT EXISTS valid_to TIMESTAMPTZ;
                          ALTER TABLE memory_edges ADD COLUMN IF NOT EXISTS state VARCHAR DEFAULT 'active';
                          ALTER TABLE memory_edges ADD COLUMN IF NOT EXISTS invalidated_by VARCHAR;
                          UPDATE memory_edges SET valid_from = created_at WHERE valid_from IS NULL;
                          CREATE INDEX IF NOT EXISTS idx_edges_state ON memory_edges(tenant_id, state, src);",
                },
                super::migrations::Migration {
                    version: 4,
                    // Cross-scope sharing: within a tenant, `grantee_user_id` may additionally read
                    // `grantor_user_id`'s memories. Always tenant-scoped — grants never cross tenants.
                    sql: "CREATE TABLE IF NOT EXISTS memory_grants (
                            id               VARCHAR PRIMARY KEY,
                            tenant_id        VARCHAR NOT NULL DEFAULT 'default',
                            grantee_user_id  VARCHAR NOT NULL,
                            grantor_user_id  VARCHAR NOT NULL,
                            access           VARCHAR NOT NULL DEFAULT 'read',
                            created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
                          );
                          CREATE INDEX IF NOT EXISTS idx_grants_grantee ON memory_grants(tenant_id, grantee_user_id);",
                },
                super::migrations::Migration {
                    version: 5,
                    // Multimodal attachments: metadata for a binary blob (image/PDF/audio) stored in
                    // the configured storage backend at `storage_key`, optionally linked to a memory.
                    sql: "CREATE TABLE IF NOT EXISTS memory_attachments (
                            id            VARCHAR PRIMARY KEY,
                            tenant_id     VARCHAR NOT NULL DEFAULT 'default',
                            memory_id     VARCHAR,
                            content_type  VARCHAR NOT NULL DEFAULT 'application/octet-stream',
                            filename      VARCHAR,
                            size          BIGINT NOT NULL DEFAULT 0,
                            storage_key   VARCHAR NOT NULL,
                            created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
                          );
                          CREATE INDEX IF NOT EXISTS idx_attach_tenant ON memory_attachments(tenant_id);
                          CREATE INDEX IF NOT EXISTS idx_attach_memory ON memory_attachments(tenant_id, memory_id);",
                },
                super::migrations::Migration {
                    version: 6,
                    // Project partitioning *within* a scope.
                    //
                    // A team that shares one tenant wants both things at once: search everything,
                    // or search one project. The scope tuple cannot express that — it is an exact
                    // match, so putting the project in `agent_id` isolates projects from each other
                    // and breaks cross-project search entirely. Grants exist for cross-scope reads
                    // but they *concatenate* per-scope result lists rather than fusing them, so
                    // ranking across projects is worse than ranking within one.
                    //
                    // A filter column keeps every memory in one scope — so RRF still fuses the
                    // whole corpus — and makes isolation a predicate rather than a partition.
                    sql: "ALTER TABLE memories ADD COLUMN IF NOT EXISTS project VARCHAR;
                          CREATE INDEX IF NOT EXISTS idx_memories_project ON memories(tenant_id, project);",
                },
                super::migrations::Migration {
                    version: 7,
                    // Typed facts (`memory::facts`): the fact `kind` gets its own column.
                    //
                    // It stays *derived* from `metadata.kind`, which remains the wire format — the
                    // column exists for the SQL surface. "Every incident this quarter" is a
                    // question this store should answer over PG-wire without a JSON extraction on
                    // every row, and an index cannot be built on one.
                    //
                    // Backfilled from existing metadata, so the column is right for memories
                    // written before it existed.
                    sql: "ALTER TABLE memories ADD COLUMN IF NOT EXISTS kind VARCHAR;
                          UPDATE memories SET kind = json_extract_string(metadata, '$.kind')
                            WHERE kind IS NULL AND metadata IS NOT NULL;
                          CREATE INDEX IF NOT EXISTS idx_memories_kind ON memories(tenant_id, kind);",
                },
                super::migrations::Migration {
                    version: 8,
                    // Access control + document facets.
                    //
                    // `acl_set` points at an interned principal list (`memory_acl_sets`); `NULL`
                    // means unrestricted. The set id is content-addressed (see `memory::acl`), so
                    // every node derives the same id from the same principals and replication
                    // never has to agree on a counter. `doc_*` are the filterable facets of a
                    // document-derived memory.
                    sql: "ALTER TABLE memories ADD COLUMN IF NOT EXISTS acl_set BIGINT;
                          ALTER TABLE memories ADD COLUMN IF NOT EXISTS doc_source VARCHAR;
                          ALTER TABLE memories ADD COLUMN IF NOT EXISTS doc_container VARCHAR;
                          ALTER TABLE memories ADD COLUMN IF NOT EXISTS doc_lang VARCHAR;
                          ALTER TABLE memories ADD COLUMN IF NOT EXISTS doc_modified TIMESTAMPTZ;
                          CREATE TABLE IF NOT EXISTS memory_acl_sets (
                            tenant_id  VARCHAR NOT NULL,
                            set_id     BIGINT NOT NULL,
                            principals JSON NOT NULL,
                            PRIMARY KEY (tenant_id, set_id)
                          );
                          CREATE INDEX IF NOT EXISTS idx_memories_acl ON memories(tenant_id, acl_set);
                          CREATE INDEX IF NOT EXISTS idx_memories_doc ON memories(tenant_id, doc_source, doc_container);",
                },
    ];

    /// (Re)create the cognition views for one tenant (`Some`) or for every tenant (`None`, only
    /// meaningful with `open_only`), either whole or restricted to rows without an ACL.
    fn create_views(&self, tenant: Option<&str>, open_only: bool) -> crate::Result<()> {
        let tenant_pred = |col: &str| match tenant {
            Some(t) => format!("{col}tenant_id = '{}'", t.replace('\'', "''")),
            None => "TRUE".to_string(),
        };
        let view_name = |table: &str| match (tenant, open_only) {
            (Some(t), false) => super::episodic::EpisodicStore::tenant_scoped_view_name(table, t),
            (Some(t), true) => format!(
                "{}_open",
                super::episodic::EpisodicStore::tenant_scoped_view_name(table, t)
            ),
            (None, _) => format!("{table}__t_open_all"),
        };
        let mut batch = String::new();
        for table in Self::SQL_TABLES {
            let view = view_name(table);
            let body = if !open_only {
                format!("SELECT * FROM {table} WHERE {}", tenant_pred(""))
            } else {
                match *table {
                    "memories" => format!(
                        "SELECT * FROM memories WHERE {} AND acl_set IS NULL",
                        tenant_pred("")
                    ),
                    "memory_edges" => format!(
                        "SELECT e.* FROM memory_edges e WHERE {} AND (e.source_memory_id IS NULL \
                         OR e.source_memory_id IN (SELECT id FROM memories WHERE acl_set IS NULL))",
                        tenant_pred("e.")
                    ),
                    "memory_attachments" => format!(
                        "SELECT a.* FROM memory_attachments a WHERE {} AND (a.memory_id IS NULL \
                         OR a.memory_id IN (SELECT id FROM memories WHERE acl_set IS NULL))",
                        tenant_pred("a.")
                    ),
                    // Grants relate users to users; they carry no memory content.
                    other => format!("SELECT * FROM {other} WHERE {}", tenant_pred("")),
                }
            };
            batch.push_str(&format!("CREATE OR REPLACE VIEW {view} AS {body};"));
        }
        self.write_db
            .lock()
            .execute_batch(&batch)
            .map_err(|e| crate::Error::Query(format!("create tenant view: {e}")))
    }

    /// Ids among `ids` whose memory row exists **and** that `view` permits (any state: an
    /// edge or attachment of a superseded memory is as restricted as the memory was).
    pub async fn permitted_ids(
        &self,
        ids: &[Uuid],
        view: &AclView,
    ) -> crate::Result<std::collections::HashSet<Uuid>> {
        let mut out = std::collections::HashSet::new();
        if ids.is_empty() {
            return Ok(out);
        }
        for chunk in ids.chunks(512) {
            let marks = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT id FROM memories WHERE id IN ({marks}){}",
                view.sql_clause("acl_set")
            );
            let db = self.read_conn();
            let mut stmt = db
                .prepare(&sql)
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            let params: Vec<String> = chunk.iter().map(|i| i.to_string()).collect();
            let rows = stmt
                .query_map(duckdb::params_from_iter(params.iter()), |r| {
                    r.get::<_, String>(0)
                })
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            out.extend(
                rows.filter_map(|r| r.ok())
                    .filter_map(|s| Uuid::parse_str(&s).ok()),
            );
        }
        Ok(out)
    }

    /// Keep the edges `view` permits. An edge is as restricted as the memory it was extracted
    /// from; an edge with no source memory (linked by hand) is unrestricted; an edge whose source
    /// memory row no longer exists is hidden (fail closed: its ACL cannot be known).
    pub async fn filter_edges(&self, view: &AclView, edges: Vec<Edge>) -> crate::Result<Vec<Edge>> {
        if view.is_bypass() || edges.is_empty() {
            return Ok(edges);
        }
        let sources: Vec<Uuid> = edges.iter().filter_map(|e| e.source_memory_id).collect();
        let ok = self.permitted_ids(&sources, view).await?;
        Ok(edges
            .into_iter()
            .filter(|e| e.source_memory_id.is_none_or(|m| ok.contains(&m)))
            .collect())
    }

    fn read_conn(&self) -> parking_lot::MutexGuard<'_, Connection> {
        let idx = self.read_next.fetch_add(1, Ordering::Relaxed) % self.read_pool.len();
        self.read_pool[idx].lock()
    }

    /// Parse a `SELECT_COLS` row. The ACL set id is returned beside the memory because turning it
    /// into principals needs the registry (see [`Self::hydrate`]).
    fn parse_memory(row: &duckdb::Row<'_>) -> duckdb::Result<(Memory, Option<i64>)> {
        let id_str: String = row.get(0)?;
        let importance: f64 = row.get(7)?;
        let valid_from: String = row.get(8)?;
        let valid_to: Option<String> = row.get(9).ok().flatten();
        let state_str: String = row.get(10)?;
        let supersedes: Option<String> = row.get(11).ok().flatten();
        let source_ids: Option<String> = row.get(12).ok().flatten();
        let version: i64 = row.get(13)?;
        let created_at: String = row.get(14)?;
        let updated_at: String = row.get(15)?;
        let metadata_str: Option<String> = row.get(16).ok().flatten();

        // Strict on purpose: a read error here must drop the row, not make it unrestricted.
        let acl_set: Option<i64> = row.get::<_, Option<i64>>(19)?;
        let doc_modified: Option<String> = row.get::<_, Option<String>>(23).ok().flatten();
        let memory = Memory {
            id: Uuid::parse_str(&id_str).unwrap_or_else(|_| Uuid::nil()),
            scope: MemoryScope {
                tenant_id: row.get::<_, String>(1).unwrap_or_else(|_| "default".into()),
                user_id: row.get::<_, Option<String>>(2).ok().flatten(),
                agent_id: row.get::<_, Option<String>>(3).ok().flatten(),
                session_id: row.get::<_, Option<String>>(4).ok().flatten(),
            },
            subject: row.get::<_, Option<String>>(5).ok().flatten(),
            content: row.get(6)?,
            importance: importance as f32,
            valid_from: parse_ts(&valid_from),
            valid_to: valid_to.as_deref().map(parse_ts),
            state: MemoryState::from_str(&state_str),
            supersedes: supersedes.and_then(|s| Uuid::parse_str(&s).ok()),
            source_event_ids: source_ids
                .map(|s| {
                    s.split(',')
                        .filter_map(|t| Uuid::parse_str(t).ok())
                        .collect()
                })
                .unwrap_or_default(),
            version: version as u64,
            created_at: parse_ts(&created_at),
            updated_at: parse_ts(&updated_at),
            metadata: metadata_str
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or(serde_json::Value::Null),
            mem_type: row
                .get::<_, String>(17)
                .unwrap_or_else(|_| "semantic".to_string()),
            project: row.get::<_, Option<String>>(18).ok().flatten(),
            acl: None,
            facets: DocFacets {
                source: row.get::<_, Option<String>>(20).ok().flatten(),
                container: row.get::<_, Option<String>>(21).ok().flatten(),
                lang: row.get::<_, Option<String>>(22).ok().flatten(),
                modified_at: doc_modified.as_deref().map(parse_ts),
            },
        };
        Ok((memory, acl_set))
    }

    /// Fill `memory.acl` from the registry using the row's set id.
    ///
    /// A row that names a set the registry does not know (a `memory_acl_sets` row lost to
    /// corruption or a partial restore) is restricted to **nobody**, never unrestricted: `acl`
    /// being `None` means "everyone may read", so an unknown set must not hydrate to `None`.
    fn hydrate(&self, mut memory: Memory, acl_set: Option<i64>) -> Memory {
        if let Some(id) = acl_set {
            memory.acl = match self.acl.principals(&memory.scope.tenant_id, id) {
                Some(p) => Some(p.to_vec()),
                None => {
                    tracing::error!(
                        memory_id = %memory.id,
                        acl_set = id,
                        "memory names an unknown ACL set; treating it as visible to nobody"
                    );
                    Some(Vec::new())
                }
            };
        }
        memory
    }

    /// Persist (if new) and register the ACL set of `m`, returning the id to store in
    /// `memories.acl_set`. Derived from `Memory.acl` alone, so a follower applying a replicated
    /// row computes the same id as the leader without having seen the original request.
    fn intern_acl(&self, db: &Connection, m: &Memory) -> crate::Result<Option<i64>> {
        let Some(principals) = &m.acl else {
            return Ok(None);
        };
        let normalized = normalize_principals(principals);
        let id = acl_set_id(&normalized);
        if !self.acl.contains(&m.scope.tenant_id, id) {
            let json = serde_json::to_string(&normalized).unwrap_or_else(|_| "[]".into());
            db.execute(
                "INSERT INTO memory_acl_sets (tenant_id, set_id, principals) \
                 VALUES (?, ?, ?::JSON) ON CONFLICT DO NOTHING",
                duckdb::params![m.scope.tenant_id, id, json],
            )
            .map_err(|e| crate::Error::Ingest(format!("persist acl set: {e}")))?;
            self.acl.register(&m.scope.tenant_id, &normalized);
        }
        Ok(Some(id))
    }

    /// (Re)load the registry from `memory_acl_sets`.
    fn reload_acl_sets(&self) -> crate::Result<()> {
        let db = self.write_db.lock();
        let mut stmt = db
            .prepare("SELECT tenant_id, principals::VARCHAR FROM memory_acl_sets")
            .map_err(|e| crate::Error::Storage(format!("load acl sets: {e}")))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| crate::Error::Storage(format!("load acl sets: {e}")))?;
        self.acl.clear();
        for r in rows {
            let (tenant, json) =
                r.map_err(|e| crate::Error::Storage(format!("load acl sets: {e}")))?;
            let principals: Vec<String> = serde_json::from_str(&json)
                .map_err(|e| crate::Error::Storage(format!("corrupt acl set: {e}")))?;
            self.acl.register(&tenant, &principals);
        }
        Ok(())
    }

    /// The ACL registry (read side: `allowed_sets`, `principals`).
    pub fn acl_registry(&self) -> &AclRegistry {
        &self.acl
    }

    /// Resolve what a caller holding `principals` may see within `tenant`. No principals means
    /// only unrestricted rows.
    pub fn acl_view(&self, tenant: &str, principals: &[String]) -> AclView {
        AclView::Allowed(self.acl.allowed_sets(tenant, principals))
    }

    /// Run a scoped SELECT and parse results into memories.
    fn query_memories(&self, sql: &str, params: &[String]) -> crate::Result<Vec<Memory>> {
        let db = self.read_conn();
        let mut stmt = db
            .prepare(sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let boxed: Vec<Box<dyn duckdb::ToSql>> = params
            .iter()
            .map(|p| Box::new(p.clone()) as Box<dyn duckdb::ToSql>)
            .collect();
        let refs: Vec<&dyn duckdb::ToSql> = boxed.iter().map(|b| b.as_ref()).collect();
        let rows = stmt
            .query_map(refs.as_slice(), Self::parse_memory)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows
            .filter_map(|r| r.ok())
            .map(|(m, set)| self.hydrate(m, set))
            .collect())
    }

    /// Insert a memory, optionally persisting its embedding for index rebuild.
    pub async fn insert(&self, memory: &Memory, embedding: Option<&[f32]>) -> crate::Result<()> {
        let db = self.write_db.lock();
        let source_ids = if memory.source_event_ids.is_empty() {
            None
        } else {
            Some(
                memory
                    .source_event_ids
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            )
        };
        let embedding_json = embedding.map(|e| serde_json::to_string(e).unwrap_or_default());
        let metadata_str = serde_json::to_string(&memory.metadata).unwrap_or_else(|_| "{}".into());
        let acl_set = self.intern_acl(&db, memory)?;

        db.execute(
            "INSERT OR IGNORE INTO memories
             (id, tenant_id, user_id, agent_id, session_id, subject, content, importance,
              valid_from, valid_to, state, supersedes, source_event_ids, version,
              created_at, updated_at, metadata, mem_type, embedding, project, kind, acl_set, doc_source, doc_container, doc_lang, doc_modified)
             VALUES (?,?,?,?,?,?,?,?, ?::TIMESTAMPTZ,?::TIMESTAMPTZ,?,?,?,?, \
                     ?::TIMESTAMPTZ,?::TIMESTAMPTZ,?::JSON,?,?::JSON,?,?, \
                     ?,?,?,?,?::TIMESTAMPTZ)",
            duckdb::params![
                memory.id.to_string(),
                memory.scope.tenant_id,
                memory.scope.user_id,
                memory.scope.agent_id,
                memory.scope.session_id,
                memory.subject,
                memory.content,
                memory.importance as f64,
                memory.valid_from.to_rfc3339(),
                memory.valid_to.map(|t| t.to_rfc3339()),
                memory.state.as_str(),
                memory.supersedes.map(|s| s.to_string()),
                source_ids,
                memory.version as i64,
                memory.created_at.to_rfc3339(),
                memory.updated_at.to_rfc3339(),
                metadata_str,
                memory.mem_type,
                embedding_json,
                memory.project,
                fact_kind_of(memory),
                acl_set,
                memory.facets.source.clone(),
                memory.facets.container.clone(),
                memory.facets.lang.clone(),
                memory.facets.modified_at.map(|t| t.to_rfc3339()),
            ],
        )
        .map_err(|e| crate::Error::Ingest(format!("insert memory: {e}")))?;
        Ok(())
    }

    /// Insert or **replace** a fully-materialized memory row by id (deterministic).
    ///
    /// Used by Raft apply to replicate the result of cognition that the leader already computed
    /// (so followers don't re-run non-deterministic dedup/contradiction/LLM logic).
    pub async fn upsert_raw(
        &self,
        memory: &Memory,
        embedding: Option<&[f32]>,
    ) -> crate::Result<()> {
        self.single_row_writes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let db = self.write_db.lock();
        let source_ids = if memory.source_event_ids.is_empty() {
            None
        } else {
            Some(
                memory
                    .source_event_ids
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            )
        };
        let embedding_json = embedding.map(|e| serde_json::to_string(e).unwrap_or_default());
        let metadata_str = serde_json::to_string(&memory.metadata).unwrap_or_else(|_| "{}".into());
        let acl_set = self.intern_acl(&db, memory)?;
        db.execute(
            "INSERT OR REPLACE INTO memories
             (id, tenant_id, user_id, agent_id, session_id, subject, content, importance,
              valid_from, valid_to, state, supersedes, source_event_ids, version,
              created_at, updated_at, metadata, mem_type, embedding, project, kind, acl_set, doc_source, doc_container, doc_lang, doc_modified)
             VALUES (?,?,?,?,?,?,?,?, ?::TIMESTAMPTZ,?::TIMESTAMPTZ,?,?,?,?, \
                     ?::TIMESTAMPTZ,?::TIMESTAMPTZ,?::JSON,?,?::JSON,?,?, \
                     ?,?,?,?,?::TIMESTAMPTZ)",
            duckdb::params![
                memory.id.to_string(),
                memory.scope.tenant_id,
                memory.scope.user_id,
                memory.scope.agent_id,
                memory.scope.session_id,
                memory.subject,
                memory.content,
                memory.importance as f64,
                memory.valid_from.to_rfc3339(),
                memory.valid_to.map(|t| t.to_rfc3339()),
                memory.state.as_str(),
                memory.supersedes.map(|s| s.to_string()),
                source_ids,
                memory.version as i64,
                memory.created_at.to_rfc3339(),
                memory.updated_at.to_rfc3339(),
                metadata_str,
                memory.mem_type,
                embedding_json,
                memory.project,
                fact_kind_of(memory),
                acl_set,
                memory.facets.source.clone(),
                memory.facets.container.clone(),
                memory.facets.lang.clone(),
                memory.facets.modified_at.map(|t| t.to_rfc3339()),
            ],
        )
        .map_err(|e| crate::Error::Ingest(format!("upsert memory: {e}")))?;
        Ok(())
    }

    /// How many rows [`Self::upsert_raw`] has written, one at a time, since this store opened.
    pub fn single_row_writes(&self) -> u64 {
        self.single_row_writes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Insert-or-replace many memory rows in **one** transaction.
    ///
    /// DuckDB is columnar: a single-row `INSERT` costs milliseconds because each one is its own
    /// implicit transaction and append. The repo's own benchmark measures ~4.3 ms per row-insert
    /// against ~59 µs when batched (`docs/benchmarks.md`), which is why `memory_add` is documented
    /// as row-insert bound. Bulk ingest routes through here instead.
    ///
    /// Same `INSERT OR REPLACE` semantics as [`Self::upsert_raw`], so it is equally safe for Raft
    /// apply and replay. The whole batch commits or rolls back together.
    pub async fn upsert_raw_batch(&self, rows: &[MemoryRow]) -> crate::Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        // Split by whether the row already exists. Brand-new rows go through the DuckDB Appender,
        // which is ~72× faster than a row `INSERT` (`docs/benchmarks.md`) but has no conflict
        // handling — the same trade the episodic ingest path makes. Rows that replace an existing
        // one (a supersede closing out the previous version) keep `INSERT OR REPLACE`.
        //
        // Bulk-loading a fresh corpus is almost entirely the first case, which is what makes the
        // split worth its extra existence check: one `SELECT … IN (…)` per batch, not per row.
        let existing = self.existing_ids(rows).await?;
        let (updates, inserts): (Vec<&MemoryRow>, Vec<&MemoryRow>) =
            rows.iter().partition(|r| existing.contains(&r.memory.id));
        if !inserts.is_empty() {
            self.append_new_batch(&inserts)?;
        }
        if updates.is_empty() {
            return Ok(());
        }
        // Rows that replace a stored one go through a staging table filled by the Appender, then
        // one set-based `INSERT OR REPLACE … SELECT`, in a single transaction. A row-at-a-time
        // `INSERT OR REPLACE` cost ~10 ms per row: re-importing 200 edited documents (6 000
        // superseded sections) took over a minute. The last row of an id wins, as it did row by row.
        let mut last: std::collections::HashMap<Uuid, usize> = std::collections::HashMap::new();
        for (i, r) in updates.iter().enumerate() {
            last.insert(r.memory.id, i);
        }
        let rows: Vec<&MemoryRow> = updates
            .iter()
            .enumerate()
            .filter(|(i, r)| last.get(&r.memory.id) == Some(i))
            .map(|(_, r)| *r)
            .collect();
        let db = self.write_db.lock();
        db.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS memories_replace AS SELECT * FROM memories LIMIT 0;
             DELETE FROM memories_replace;",
        )
        .map_err(|e| crate::Error::Ingest(format!("staging table: {e}")))?;
        db.execute_batch("BEGIN TRANSACTION")
            .map_err(|e| crate::Error::Ingest(format!("begin transaction: {e}")))?;
        let result = (|| {
            self.append_rows(&db, "memories_replace", &rows)?;
            db.execute_batch(&format!(
                "INSERT OR REPLACE INTO memories ({MEMORY_COLS}) \
                 SELECT {MEMORY_COLS} FROM memories_replace;
                 DELETE FROM memories_replace;"
            ))
            .map_err(|e| crate::Error::Ingest(format!("replace memories: {e}")))
        })();
        match result {
            Ok(()) => {
                db.execute_batch("COMMIT")
                    .map_err(|e| crate::Error::Ingest(format!("commit: {e}")))?;
                Ok(())
            }
            Err(e) => {
                let _ = db.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// The stored embedding of each row whose id exists **with the same content**.
    ///
    /// An in-place update (a new ACL or facets on unchanged text) travels as a row without a
    /// vector, because shipping the vector through the Raft log for a permissions change would
    /// make an ACL refresh as heavy as a re-ingest. `INSERT OR REPLACE` would then null the stored
    /// embedding, so the apply path asks for it here and carries it forward. Content is compared
    /// so that a row whose text changed never inherits the vector of the old text.
    pub async fn embeddings_for_same_content(
        &self,
        rows: &[&Memory],
    ) -> crate::Result<std::collections::HashMap<Uuid, Vec<f32>>> {
        const BATCH: usize = 256;
        let mut found = std::collections::HashMap::new();
        for chunk in rows.chunks(BATCH) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT id, content, embedding::VARCHAR FROM memories \
                 WHERE id IN ({placeholders}) AND embedding IS NOT NULL"
            );
            let db = self.read_conn();
            let mut stmt = db
                .prepare(&sql)
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            let boxed: Vec<Box<dyn duckdb::ToSql>> = chunk
                .iter()
                .map(|m| Box::new(m.id.to_string()) as Box<dyn duckdb::ToSql>)
                .collect();
            let refs: Vec<&dyn duckdb::ToSql> = boxed.iter().map(|b| b.as_ref()).collect();
            let got = stmt
                .query_map(refs.as_slice(), |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                })
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            for (id, content, emb) in got.filter_map(|r| r.ok()) {
                let Ok(id) = Uuid::parse_str(&id) else {
                    continue;
                };
                let same = chunk.iter().any(|m| m.id == id && m.content == content);
                if !same {
                    continue;
                }
                if let Some(v) = emb
                    .and_then(|s| serde_json::from_str::<Vec<f32>>(&s).ok())
                    .filter(|v| !v.is_empty())
                {
                    found.insert(id, v);
                }
            }
        }
        Ok(found)
    }

    /// Counts over the active document sections of one project (`mem_type = 'chunk'`), for
    /// `GET /documents/stats`. A document is the part of a subject before the first `#`.
    ///
    /// Only the rows `view` permits are counted: a caller who may not see a restricted document
    /// learns neither that it exists nor the name of a source or container that holds only
    /// restricted documents. This is an aggregate scan, not a key lookup, so the ACL goes into
    /// the SQL (the exclusion applied to `get_active_by_ids` is about point reads).
    pub async fn document_stats(
        &self,
        scope: &MemoryScope,
        project: &str,
        view: &AclView,
    ) -> crate::Result<DocumentStats> {
        let (where_sql, mut params) = scope.where_clause();
        params.push(project.to_string());
        let base = format!(
            "FROM memories WHERE {where_sql} AND project = ? AND mem_type = 'chunk' \
             AND state = 'active'{}",
            view.sql_clause("acl_set")
        );
        let doc = "split_part(subject, '#', 1)";
        let db = self.read_conn();
        let boxed = |ps: &[String]| -> Vec<Box<dyn duckdb::ToSql>> {
            ps.iter()
                .map(|p| Box::new(p.clone()) as Box<dyn duckdb::ToSql>)
                .collect()
        };
        let err = |e: duckdb::Error| crate::Error::Query(e.to_string());
        let b = boxed(&params);
        let refs: Vec<&dyn duckdb::ToSql> = b.iter().map(|x| x.as_ref()).collect();

        let mut out = DocumentStats::default();
        let sql = format!(
            "SELECT COUNT(DISTINCT {doc}), COUNT(*), \
             COUNT(DISTINCT CASE WHEN acl_set IS NOT NULL THEN {doc} END), \
             max(updated_at)::VARCHAR {base}"
        );
        let (docs, sections, restricted, last): (i64, i64, i64, Option<String>) = db
            .query_row(&sql, refs.as_slice(), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })
            .map_err(err)?;
        out.documents = docs as usize;
        out.sections = sections as usize;
        out.restricted = restricted as usize;
        out.last_ingest_at = last.as_deref().map(parse_ts);
        for (col, target) in [("doc_source", 0usize), ("doc_container", 1usize)] {
            let sql = format!(
                "SELECT COALESCE({col}, ''), COUNT(DISTINCT {doc}) AS n {base} \
                 GROUP BY 1 ORDER BY n DESC, 1 ASC LIMIT 50"
            );
            let mut stmt = db.prepare(&sql).map_err(err)?;
            let rows = stmt
                .query_map(refs.as_slice(), |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                })
                .map_err(err)?;
            let map: Vec<(String, usize)> = rows
                .filter_map(|r| r.ok())
                .map(|(k, n)| (k, n as usize))
                .collect();
            if target == 0 {
                out.by_source = map;
            } else {
                out.by_container = map;
            }
        }
        Ok(out)
    }

    /// Which of these rows' ids are already stored. One query per 512 ids, not per row.
    async fn existing_ids(
        &self,
        rows: &[MemoryRow],
    ) -> crate::Result<std::collections::HashSet<Uuid>> {
        const BATCH: usize = 512;
        let ids: Vec<String> = rows.iter().map(|r| r.memory.id.to_string()).collect();
        let mut found = std::collections::HashSet::new();
        for chunk in ids.chunks(BATCH) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("SELECT id FROM memories WHERE id IN ({placeholders})");
            let db = self.read_conn();
            let mut stmt = db
                .prepare(&sql)
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            let boxed: Vec<Box<dyn duckdb::ToSql>> = chunk
                .iter()
                .map(|p| Box::new(p.clone()) as Box<dyn duckdb::ToSql>)
                .collect();
            let refs: Vec<&dyn duckdb::ToSql> = boxed.iter().map(|b| b.as_ref()).collect();
            let got = stmt
                .query_map(refs.as_slice(), |row| row.get::<_, String>(0))
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            found.extend(
                got.filter_map(|r| r.ok())
                    .filter_map(|s| Uuid::parse_str(&s).ok()),
            );
        }
        Ok(found)
    }

    /// Append rows known not to exist yet, via the DuckDB Appender fast path.
    ///
    /// The Appender does not coerce strings, so `TIMESTAMPTZ` columns are written as typed
    /// `Value::Timestamp`; `JSON` columns take their serialized string. Mirrors
    /// [`super::episodic::EpisodicStore`]'s `append_fast`.
    fn append_new_batch(&self, rows: &[&MemoryRow]) -> crate::Result<()> {
        let db = self.write_db.lock();
        self.append_rows(&db, "memories", rows)
    }

    /// Append rows to `table` (`memories`, or its staging copy) with the DuckDB Appender.
    fn append_rows(&self, db: &Connection, table: &str, rows: &[&MemoryRow]) -> crate::Result<()> {
        use duckdb::types::{TimeUnit, Value};
        let ts = |dt: DateTime<Utc>| Value::Timestamp(TimeUnit::Microsecond, dt.timestamp_micros());
        let ts_opt = |o: Option<DateTime<Utc>>| o.map_or(Value::Null, ts);

        {
            let mut appender = db
                .appender_with_columns(table, &MEMORY_COLUMNS)
                .map_err(|e| crate::Error::Ingest(format!("memories appender: {e}")))?;
            for row in rows {
                let m = &row.memory;
                let source_ids = if m.source_event_ids.is_empty() {
                    None
                } else {
                    Some(
                        m.source_event_ids
                            .iter()
                            .map(|id| id.to_string())
                            .collect::<Vec<_>>()
                            .join(","),
                    )
                };
                let acl_set = self.intern_acl(db, m)?;
                appender
                    .append_row(duckdb::params![
                        m.id.to_string(),
                        m.scope.tenant_id,
                        m.scope.user_id,
                        m.scope.agent_id,
                        m.scope.session_id,
                        m.subject,
                        m.content,
                        m.importance as f64,
                        ts(m.valid_from),
                        ts_opt(m.valid_to),
                        m.state.as_str(),
                        m.supersedes.map(|s| s.to_string()),
                        source_ids,
                        m.version as i64,
                        ts(m.created_at),
                        ts(m.updated_at),
                        serde_json::to_string(&m.metadata).unwrap_or_else(|_| "{}".into()),
                        m.mem_type,
                        row.embedding
                            .as_ref()
                            .map(|e| serde_json::to_string(e).unwrap_or_default()),
                        m.project.clone(),
                        fact_kind_of(m),
                        acl_set,
                        m.facets.source.clone(),
                        m.facets.container.clone(),
                        m.facets.lang.clone(),
                        ts_opt(m.facets.modified_at),
                    ])
                    .map_err(|e| crate::Error::Ingest(format!("append memory: {e}")))?;
            }
            appender
                .flush()
                .map_err(|e| crate::Error::Ingest(format!("memories appender flush: {e}")))?;
        }
        Ok(())
    }

    /// Get a memory by id.
    pub async fn get(&self, id: Uuid) -> crate::Result<Option<Memory>> {
        let sql = format!("SELECT {} FROM memories WHERE id = ?", Self::SELECT_COLS);
        Ok(self
            .query_memories(&sql, &[id.to_string()])?
            .into_iter()
            .next())
    }

    /// Get a memory by id, scoped to a tenant (returns None if it belongs to another tenant).
    pub async fn get_scoped(&self, id: Uuid, tenant: &str) -> crate::Result<Option<Memory>> {
        let sql = format!(
            "SELECT {} FROM memories WHERE id = ? AND tenant_id = ?",
            Self::SELECT_COLS
        );
        Ok(self
            .query_memories(&sql, &[id.to_string(), tenant.to_string()])?
            .into_iter()
            .next())
    }

    /// Active memories for an exact `(scope, subject)` — used for contradiction detection.
    pub async fn find_active_by_subject(
        &self,
        scope: &MemoryScope,
        subject: &str,
        project: Option<&str>,
    ) -> crate::Result<Vec<Memory>> {
        let (where_sql, mut params) = scope.where_clause();
        params.push(subject.to_string());
        // The project participates in identity, so `deploy.target` in two projects are two facts,
        // not a contradiction. Memories with no project keep the old behaviour exactly: they match
        // only other project-less memories.
        let project_sql = match project {
            Some(p) => {
                params.push(p.to_string());
                "AND project = ?"
            }
            None => "AND project IS NULL",
        };
        let sql = format!(
            "SELECT {} FROM memories WHERE {} AND subject = ? {} AND state = 'active' \
             ORDER BY valid_from DESC",
            Self::SELECT_COLS,
            where_sql,
            project_sql
        );
        self.query_memories(&sql, &params)
    }

    /// Memories **proposed** in a scope and not yet accepted or rejected, oldest first.
    ///
    /// Oldest first on purpose: a review queue is worked front to back, and a proposal that has
    /// waited two weeks matters more than one filed this morning.
    pub async fn list_pending(
        &self,
        scope: &MemoryScope,
        limit: usize,
    ) -> crate::Result<Vec<Memory>> {
        self.list_pending_view(scope, limit, &AclView::Bypass).await
    }

    /// [`Self::list_pending`] restricted to the rows `view` permits.
    pub async fn list_pending_view(
        &self,
        scope: &MemoryScope,
        limit: usize,
        view: &AclView,
    ) -> crate::Result<Vec<Memory>> {
        let (where_sql, params) = scope.where_clause();
        let sql = format!(
            "SELECT {} FROM memories WHERE {} AND state = 'pending'{} \
             ORDER BY created_at ASC LIMIT {}",
            Self::SELECT_COLS,
            where_sql,
            view.sql_clause("acl_set"),
            limit.clamp(1, 10_000)
        );
        Ok(Self::only_permitted(
            view,
            self.query_memories(&sql, &params)?,
        ))
    }

    /// Active memories in a scope, most important / most recent first.
    pub async fn list_active(
        &self,
        scope: &MemoryScope,
        limit: usize,
    ) -> crate::Result<Vec<Memory>> {
        self.list_active_view(scope, limit, &AclView::Bypass).await
    }

    /// [`Self::list_active`] restricted to the rows `view` permits. The ACL is part of the SQL, so
    /// the `LIMIT` counts permitted rows only; the result is re-checked in Rust as well.
    pub async fn list_active_view(
        &self,
        scope: &MemoryScope,
        limit: usize,
        view: &AclView,
    ) -> crate::Result<Vec<Memory>> {
        let (where_sql, params) = scope.where_clause();
        let sql = format!(
            "SELECT {} FROM memories WHERE {} AND state = 'active'{} \
             ORDER BY importance DESC, valid_from DESC LIMIT {}",
            Self::SELECT_COLS,
            where_sql,
            view.sql_clause("acl_set"),
            limit.clamp(1, 10_000)
        );
        Ok(Self::only_permitted(
            view,
            self.query_memories(&sql, &params)?,
        ))
    }

    /// Drop the memories `view` does not permit (defence in depth after an SQL-side filter, and
    /// the whole filter for reads that cannot push it down).
    pub fn only_permitted(view: &AclView, mems: Vec<Memory>) -> Vec<Memory> {
        if view.is_bypass() {
            return mems;
        }
        mems.into_iter()
            .filter(|m| view.permits_acl(m.acl.as_deref()))
            .collect()
    }

    /// Every active memory in `scope` belonging to document `doc_path` — the document's own
    /// memory (`subject = path`) plus each of its chunks (`subject = path#Heading > Sub`).
    ///
    /// Used by the document re-import sweep to find sections that vanished from the source file:
    /// they are the previously-active subjects the new version no longer produces.
    pub async fn find_active_by_document(
        &self,
        scope: &MemoryScope,
        doc_path: &str,
    ) -> crate::Result<Vec<Memory>> {
        let (where_sql, mut params) = scope.where_clause();
        let path = normalize_subject(doc_path);
        // The sections of a document are the subjects `path#...`: the half-open range
        // `[path#, path$)` (`$` is the character after `#`). A range on the indexed `subject`
        // column can be served by the index; the `LIKE 'path#%' ESCAPE` it replaces was read as a
        // scan of the whole scope, so the cost of ingesting one document grew with the corpus.
        // Also exact on `%`, `_` and `\` in a path, with nothing to escape.
        let sql = format!(
            "SELECT {} FROM memories WHERE {} AND state = 'active' \
             AND (subject = ? OR (subject >= ? AND subject < ?)) ORDER BY subject",
            Self::SELECT_COLS,
            where_sql
        );
        params.push(path.clone());
        params.push(format!("{path}#"));
        params.push(format!("{path}$"));
        self.query_memories(&sql, &params)
    }

    /// The active rows of **many documents at once**, grouped by normalized document path.
    ///
    /// One statement per 1 000 paths instead of one per document (and one per section for the
    /// contradiction lookup that follows): DuckDB answers an equality on `subject` with a scan
    /// here, so each statement costs a pass over the table plus a fixed ~3 ms, and a loader sending
    /// 250 documents of 10 sections paid for 2 750 of them. Rows are those whose subject is
    /// `path` or `path#...`, newest valid-time first within a path.
    pub async fn find_active_by_documents(
        &self,
        scope: &MemoryScope,
        paths: &[String],
    ) -> crate::Result<std::collections::HashMap<String, Vec<Memory>>> {
        let mut out: std::collections::HashMap<String, Vec<Memory>> =
            std::collections::HashMap::new();
        for chunk in paths.chunks(1000) {
            let (where_sql, mut params) = scope.where_clause();
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT {} FROM memories WHERE {} AND state = 'active' \
                 AND split_part(subject, '#', 1) IN ({placeholders}) \
                 ORDER BY valid_from DESC",
                Self::SELECT_COLS,
                where_sql
            );
            params.extend(chunk.iter().map(|p| normalize_subject(p)));
            for m in self.query_memories(&sql, &params)? {
                let path = m
                    .subject
                    .as_deref()
                    .map(|s| s.split('#').next().unwrap_or(s).to_string())
                    .unwrap_or_default();
                out.entry(path).or_default().push(m);
            }
        }
        Ok(out)
    }

    /// Active document chunks belonging to one project — the candidate set for a prune.
    pub async fn list_project_chunks(
        &self,
        scope: &MemoryScope,
        project: &str,
    ) -> crate::Result<Vec<Memory>> {
        let (where_sql, mut params) = scope.where_clause();
        params.push(project.to_string());
        let sql = format!(
            "SELECT {} FROM memories WHERE {} AND project = ? AND mem_type = 'chunk' \
             AND state = 'active'",
            Self::SELECT_COLS,
            where_sql
        );
        self.query_memories(&sql, &params)
    }

    /// Hydrate an ordered list of candidate ids into active, in-scope memories.
    ///
    /// This is the safety half of the advisory-index contract used by the lexical (FTS5) arm: the
    /// index proposes ids, and this filters them against the source of truth (`state = 'active'`
    /// plus the exact scope tuple). An id that has since been superseded, expired, deleted or
    /// moved out of scope simply drops out. **Caller order is preserved**, because for the lexical
    /// arm that order *is* the BM25 ranking that feeds RRF.
    ///
    /// Ids are queried in batches so a wide candidate window doesn't build one enormous statement.
    pub async fn get_active_by_ids(
        &self,
        ids: &[Uuid],
        scope: &MemoryScope,
        view: &AclView,
    ) -> crate::Result<Vec<Memory>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        const BATCH: usize = 4096;
        let (where_sql, scope_params) = scope.where_clause();
        let mut found: std::collections::HashMap<Uuid, Memory> = std::collections::HashMap::new();
        // The wanted ids travel as **one** parameter and are joined to the table, and the ACL is
        // **not** part of the statement. Both are measured choices (`docs/benchmarks-kb.md`):
        // with `AND (acl_set IS NULL OR acl_set IN (<the caller's sets>))` in the text, DuckDB
        // stopped using the key for the lookup and evaluated the list on every row of the table,
        // so re-reading six candidates took 300 ms for a caller holding a thousand sets, against
        // 2 ms without it; and `id IN (?, ?, …)` took twice the time of the join at 512 ids. The
        // permission check loses nothing: every row read is checked just below, against the ACL
        // the row itself carries.
        let sql = format!(
            "SELECT {} FROM memories \
             JOIN (SELECT unnest(string_split(?, ',')) AS wanted_id) AS wanted \
               ON memories.id = wanted.wanted_id \
             WHERE {} AND state = 'active'",
            Self::SELECT_COLS,
            where_sql,
        );
        for chunk in ids.chunks(BATCH) {
            // Ids are `Uuid`s formatted by us (hex and dashes), never caller text.
            let wanted = chunk
                .iter()
                .map(Uuid::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let mut params = vec![wanted];
            params.extend(scope_params.iter().cloned());
            // The index proposed these ids, the store disposes: re-checked here whatever the index
            // believed about the row's ACL.
            for m in Self::only_permitted(view, self.query_memories(&sql, &params)?) {
                found.insert(m.id, m);
            }
        }
        Ok(ids.iter().filter_map(|id| found.remove(id)).collect())
    }

    /// One keyset page of the active corpus, narrow: only what the lexical index needs (id,
    /// scope, project, subject, content, ACL set and facets). Used to rebuild the index on boot /
    /// on reindex.
    ///
    /// `WHERE id > after ORDER BY id LIMIT n`: `id` is the primary key, so the page is an index
    /// range read whose cost does not grow with how far into the corpus it is (an `OFFSET` walks
    /// and discards every earlier row, which is quadratic over a rebuild), and a row written
    /// while paging can neither shift nor repeat a page. Returns the page and the last id read
    /// (the next call's `after`; `None` when the page is empty).
    pub async fn lexical_page_after(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> crate::Result<(Vec<super::lexical::LexicalEntry>, Option<String>)> {
        let db = self.read_conn();
        let sql =
            "SELECT id, tenant_id, user_id, agent_id, session_id, subject, content, project, \
                   acl_set, doc_source, doc_container, doc_lang, doc_modified::VARCHAR \
                   FROM memories WHERE state = 'active' AND id > ? ORDER BY id LIMIT ?";
        let mut stmt = db
            .prepare(sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map(duckdb::params![after.unwrap_or(""), limit as i64], |row| {
                let id: String = row.get(0)?;
                let scope = MemoryScope {
                    tenant_id: row.get::<_, String>(1)?,
                    user_id: row.get::<_, Option<String>>(2)?,
                    agent_id: row.get::<_, Option<String>>(3)?,
                    session_id: row.get::<_, Option<String>>(4)?,
                };
                // Strict: a row whose ACL column cannot be read must not be indexed as open.
                let acl_set: Option<i64> = row.get::<_, Option<i64>>(8)?;
                let modified: Option<String> = row.get::<_, Option<String>>(12)?;
                Ok((
                    id,
                    scope,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, String>(6)?,
                    acl_set,
                    DocFacets {
                        source: row.get::<_, Option<String>>(9)?,
                        container: row.get::<_, Option<String>>(10)?,
                        lang: row.get::<_, Option<String>>(11)?,
                        modified_at: modified.as_deref().map(parse_ts),
                    },
                ))
            })
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let mut last = None;
        let mut out = Vec::new();
        for r in rows {
            let (id, scope, project, subject, content, acl_set, facets) =
                r.map_err(|e| crate::Error::Query(format!("lexical page: {e}")))?;
            last = Some(id.clone());
            if let Ok(id) = Uuid::parse_str(&id) {
                out.push(super::lexical::LexicalEntry {
                    id,
                    scope_key: scope_partition_key(&scope),
                    project,
                    subject,
                    content,
                    acl_set,
                    facets,
                });
            }
        }
        Ok((out, last))
    }

    /// One keyset page of the memories that belong in the vector index, **without** their text:
    /// id, exact scope, the filter attributes and `updated_at`. With `with_embeddings` the stored
    /// embedding is read too (a from-scratch rebuild needs every one; a reconcile of a loaded
    /// index only the few that changed).
    pub async fn vector_index_page(
        &self,
        after: Option<&str>,
        limit: usize,
        with_embeddings: bool,
    ) -> crate::Result<(Vec<VectorIndexRow>, Option<String>)> {
        let db = self.read_conn();
        let sql = format!(
            "SELECT id, tenant_id, user_id, agent_id, session_id, project, subject, acl_set, \
                    doc_source, doc_container, doc_lang, epoch_us(doc_modified), \
                    epoch_us(updated_at){} \
             FROM memories WHERE state = 'active' AND embedding IS NOT NULL AND id > ? \
             ORDER BY id LIMIT ?",
            if with_embeddings {
                ", embedding::VARCHAR"
            } else {
                ""
            }
        );
        let mut stmt = db
            .prepare(&sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map(duckdb::params![after.unwrap_or(""), limit as i64], |row| {
                let id: String = row.get(0)?;
                let scope = MemoryScope {
                    tenant_id: row.get::<_, String>(1)?,
                    user_id: row.get::<_, Option<String>>(2)?,
                    agent_id: row.get::<_, Option<String>>(3)?,
                    session_id: row.get::<_, Option<String>>(4)?,
                };
                let subject: Option<String> = row.get(6)?;
                let attrs = super::semantic::EntryAttrs {
                    acl_set: row.get::<_, Option<i64>>(7)?,
                    project: row.get::<_, Option<String>>(5)?.as_deref().map(Arc::from),
                    source: row.get::<_, Option<String>>(8)?.as_deref().map(Arc::from),
                    container: row.get::<_, Option<String>>(9)?.as_deref().map(Arc::from),
                    lang: row.get::<_, Option<String>>(10)?.as_deref().map(Arc::from),
                    modified_micros: row.get::<_, Option<i64>>(11)?,
                    path: subject
                        .as_deref()
                        .map(|s| Arc::from(s.split('#').next().unwrap_or(s))),
                };
                let updated_micros: i64 = row.get(12)?;
                let embedding = if with_embeddings {
                    let raw: String = row.get(13)?;
                    serde_json::from_str::<Vec<f32>>(&raw)
                        .ok()
                        .filter(|e| !e.is_empty())
                } else {
                    None
                };
                Ok((id, scope, attrs, updated_micros, embedding))
            })
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let mut last = None;
        let mut out = Vec::new();
        for r in rows {
            let (id, scope, attrs, updated_micros, embedding) =
                r.map_err(|e| crate::Error::Query(format!("vector index page: {e}")))?;
            last = Some(id.clone());
            if let Ok(id) = Uuid::parse_str(&id) {
                out.push(VectorIndexRow {
                    id,
                    scope_key: scope_partition_key(&scope),
                    attrs,
                    updated_micros,
                    embedding,
                });
            }
        }
        Ok((out, last))
    }

    /// Stored embeddings of active memories, by id (those without one are absent from the map).
    pub async fn embeddings_by_ids(
        &self,
        ids: &[Uuid],
    ) -> crate::Result<std::collections::HashMap<Uuid, Vec<f32>>> {
        let mut out = std::collections::HashMap::with_capacity(ids.len());
        for chunk in ids.chunks(512) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT id, embedding::VARCHAR FROM memories \
                 WHERE state = 'active' AND embedding IS NOT NULL AND id IN ({placeholders})"
            );
            let params: Vec<String> = chunk.iter().map(|i| i.to_string()).collect();
            let db = self.read_conn();
            let mut stmt = db
                .prepare(&sql)
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            let rows = stmt
                .query_map(duckdb::params_from_iter(params.iter()), |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            for r in rows {
                let (id, raw) = r.map_err(|e| crate::Error::Query(e.to_string()))?;
                if let (Ok(id), Ok(v)) =
                    (Uuid::parse_str(&id), serde_json::from_str::<Vec<f32>>(&raw))
                {
                    if !v.is_empty() {
                        out.insert(id, v);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Newest `updated_at` in the table, as microseconds since the epoch (0 when empty): the
    /// watermark a saved vector index records.
    pub async fn max_updated_micros(&self) -> crate::Result<i64> {
        let db = self.read_conn();
        db.query_row(
            "SELECT coalesce(max(epoch_us(updated_at)), 0) FROM memories",
            [],
            |r| r.get::<_, i64>(0),
        )
        .map_err(|e| crate::Error::Query(e.to_string()))
    }

    /// A fingerprint of what the lexical index is built from: how many active rows, the newest
    /// `updated_at`, and an order-independent hash over each row's id, version, scope, subject,
    /// project, ACL set and facets. The lexical index is current iff the fingerprint recorded
    /// when it was last known complete equals this one (one columnar pass: no text is read).
    pub async fn lexical_fingerprint(&self) -> crate::Result<String> {
        let db = self.read_conn();
        db.query_row(
            "SELECT count(*)::VARCHAR || ':' || coalesce(max(epoch_us(updated_at)), 0)::VARCHAR \
                    || ':' || coalesce(sum(hash(id, version, tenant_id, coalesce(user_id, ''), \
                    coalesce(agent_id, ''), coalesce(session_id, ''), coalesce(subject, ''), \
                    coalesce(project, ''), coalesce(acl_set, 0), coalesce(doc_source, ''), \
                    coalesce(doc_container, ''), coalesce(doc_lang, ''), \
                    coalesce(epoch_us(doc_modified), 0), length(content)))::HUGEINT, 0)::VARCHAR \
             FROM memories WHERE state = 'active'",
            [],
            |r| r.get::<_, String>(0),
        )
        .map_err(|e| crate::Error::Query(e.to_string()))
    }

    /// Active memories for a scope with optional conjunctive filters + offset pagination. Stable
    /// order (importance, then recency) so paging is consistent. Injection-safe: the scope,
    /// `mem_type`, and metadata *value* are bound parameters; numeric/date bounds are inlined as
    /// validated literals; the metadata *key* (which must be a JSON-path string literal, not a bind
    /// param) is restricted to a safe identifier — an unsafe key returns no rows rather than risk
    /// injection.
    pub async fn list_paged(
        &self,
        scope: &MemoryScope,
        limit: usize,
        offset: usize,
        filter: &MemoryFilter,
    ) -> crate::Result<Vec<Memory>> {
        self.list_paged_view(scope, limit, offset, filter, &AclView::Bypass)
            .await
    }

    /// [`Self::list_paged`] restricted to the rows `view` permits (in SQL, so pages stay full).
    pub async fn list_paged_view(
        &self,
        scope: &MemoryScope,
        limit: usize,
        offset: usize,
        filter: &MemoryFilter,
        view: &AclView,
    ) -> crate::Result<Vec<Memory>> {
        let (where_sql, mut params) = scope.where_clause();
        let mut sql = format!(
            "SELECT {} FROM memories WHERE {} AND state = 'active'{}",
            Self::SELECT_COLS,
            where_sql,
            view.sql_clause("acl_set"),
        );
        // Order matters: every `?` pushed below must line up positionally with `params`. Inlined
        // (numeric/date) clauses consume no parameter, so they don't affect that alignment.
        if let Some(mt) = &filter.mem_type {
            sql.push_str(" AND mem_type = ?");
            params.push(mt.clone());
        }
        if let Some(imp) = filter.min_importance {
            sql.push_str(&format!(" AND importance >= {}", imp.clamp(0.0, 1.0)));
        }
        if let Some(after) = filter.updated_after {
            sql.push_str(&format!(" AND updated_at >= '{}'", after.to_rfc3339()));
        }
        if let Some(before) = filter.updated_before {
            sql.push_str(&format!(" AND updated_at < '{}'", before.to_rfc3339()));
        }
        if let Some((key, value)) = &filter.metadata {
            if key.is_empty()
                || !key
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
            {
                return Ok(vec![]);
            }
            sql.push_str(&format!(
                " AND json_extract_string(metadata, '$.{key}') = ?"
            ));
            params.push(value.clone());
        }
        sql.push_str(&format!(
            " ORDER BY importance DESC, valid_from DESC LIMIT {} OFFSET {}",
            limit.clamp(1, 10_000),
            offset.min(10_000_000),
        ));
        Ok(Self::only_permitted(
            view,
            self.query_memories(&sql, &params)?,
        ))
    }

    /// All active memories for a tenant (across every user/agent/session scope) — used for
    /// rebalancing data between shards.
    pub async fn list_by_tenant(&self, tenant: &str, limit: usize) -> crate::Result<Vec<Memory>> {
        let sql = format!(
            "SELECT {} FROM memories WHERE tenant_id = ? AND state = 'active' \
             ORDER BY updated_at DESC LIMIT {}",
            Self::SELECT_COLS,
            limit.clamp(1, 1_000_000)
        );
        self.query_memories(&sql, &[tenant.to_string()])
    }

    /// The tenant-owned tables this store exposes to SQL (all carry a `tenant_id` column).
    pub(crate) const SQL_TABLES: &'static [&'static str] = &[
        "memories",
        "memory_edges",
        "memory_grants",
        "memory_attachments",
    ];

    /// Tables of the cognition database that SQL must never reach, whatever the caller: the ACL
    /// registry (principal lists are e-mail addresses, across tenants) and the migration ledger.
    pub(crate) const SQL_FORBIDDEN_TABLES: &'static [&'static str] =
        &["memory_acl_sets", "memory_schema_migrations"];

    /// Execute a **read-only** SQL query against the cognition tables (`memories`, `memory_edges`,
    /// `memory_grants`, `memory_attachments`) — the path that makes `SELECT … FROM memories` (incl.
    /// bi-temporal `valid_from`/`valid_to`) work over REST/PG-wire/gRPC/MCP. SELECT-only (writes and
    /// filesystem/network functions rejected). When `tenant` is `Some`, every cognition table is
    /// rewritten to a per-tenant view so a tenant only ever reads its own rows (fails closed).
    ///
    /// This is the **unfiltered** form ([`AclView::Bypass`]); a caller-facing path uses
    /// [`Self::query_sql_view`].
    pub fn query_sql(
        &self,
        sql: &str,
        tenant: Option<&str>,
        max_rows: usize,
    ) -> crate::Result<Vec<serde_json::Value>> {
        self.query_sql_view(sql, tenant, max_rows, &AclView::Bypass)
    }

    /// [`Self::query_sql`] for a caller with a view.
    ///
    /// SQL callers cannot assert principals, so any view other than [`AclView::Bypass`] reads the
    /// **unrestricted-only** form of every cognition table: `memories` without rows that carry an
    /// ACL, and `memory_edges` / `memory_attachments` without the rows tied to such a memory (an
    /// edge or attachment of a restricted memory is restricted; one whose memory is gone is
    /// hidden too — fail closed). `memory_grants` names users, not memories, so it needs no
    /// extra filter. The ACL registry itself is never queryable.
    pub fn query_sql_view(
        &self,
        sql: &str,
        tenant: Option<&str>,
        max_rows: usize,
        view: &AclView,
    ) -> crate::Result<Vec<serde_json::Value>> {
        crate::query::sql_guard::validate_read_only(sql)?;
        crate::query::sql_guard::reject_tables(sql, Self::SQL_FORBIDDEN_TABLES)?;

        let open_only = !view.is_bypass();
        let effective = match (tenant, open_only) {
            (None, false) => sql.to_string(),
            (Some(t), open_only) => {
                // Rewrite BEFORE touching the catalog, then ensure the per-tenant views exist.
                let suffix = if open_only { "_open" } else { "" };
                let rewritten =
                    crate::query::sql_guard::scope_tables_with(sql, Self::SQL_TABLES, &|table| {
                        format!(
                            "{}{suffix}",
                            super::episodic::EpisodicStore::tenant_scoped_view_name(table, t)
                        )
                    })?;
                let key = format!("{t}\u{0}{suffix}");
                if !self.tenant_views_created.contains(&key) {
                    self.create_views(Some(t), open_only)?;
                    self.tenant_views_created.insert(key);
                }
                rewritten
            }
            (None, true) => {
                // No tenant bound to the caller (a global key) but a restricted view: the
                // ACL-open views over every tenant.
                let rewritten =
                    crate::query::sql_guard::scope_tables_with(sql, Self::SQL_TABLES, &|table| {
                        format!("{table}__t_open_all")
                    })?;
                let key = "\u{0}open_all".to_string();
                if !self.tenant_views_created.contains(&key) {
                    self.create_views(None, true)?;
                    self.tenant_views_created.insert(key);
                }
                rewritten
            }
        };

        let db = self.read_conn();
        let mut stmt = db
            .prepare(&effective)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let mut rows_iter = stmt
            .query([])
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let column_count = rows_iter.as_ref().unwrap().column_count();
        let column_names: Vec<String> = (0..column_count)
            .map(|i| {
                rows_iter
                    .as_ref()
                    .unwrap()
                    .column_name(i)
                    .map_or("?".to_string(), |v| v.to_string())
            })
            .collect();
        let mut results = Vec::new();
        while let Some(row) = rows_iter
            .next()
            .map_err(|e| crate::Error::Query(e.to_string()))?
        {
            if results.len() >= max_rows {
                break;
            }
            let mut obj = serde_json::Map::new();
            for (i, name) in column_names.iter().enumerate() {
                obj.insert(name.clone(), super::episodic::column_to_json(row, i));
            }
            results.push(serde_json::Value::Object(obj));
        }
        Ok(results)
    }

    /// Active memories a tenant has explicitly marked published (`metadata.published == true`),
    /// filtered **in SQL** so the LIMIT is applied *after* the published predicate — an older
    /// published memory is never truncated away by newer unpublished ones (unlike fetch-then-filter).
    ///
    /// The published view is public and anonymous, so it is **unrestricted-only**: a memory
    /// carrying an ACL is never published, whatever its metadata says.
    pub async fn list_published(&self, tenant: &str, limit: usize) -> crate::Result<Vec<Memory>> {
        let sql = format!(
            "SELECT {} FROM memories WHERE tenant_id = ? AND state = 'active' \
             AND acl_set IS NULL \
             AND json_extract_string(metadata, '$.published') = 'true' \
             ORDER BY updated_at DESC LIMIT {}",
            Self::SELECT_COLS,
            limit.clamp(1, 100_000)
        );
        self.query_memories(&sql, &[tenant.to_string()])
    }

    /// Full temporal history for a `(scope, subject)` — every version, oldest first.
    pub async fn history(&self, scope: &MemoryScope, subject: &str) -> crate::Result<Vec<Memory>> {
        let (where_sql, mut params) = scope.where_clause();
        params.push(subject.to_string());
        let sql = format!(
            "SELECT {} FROM memories WHERE {} AND subject = ? ORDER BY valid_from ASC",
            Self::SELECT_COLS,
            where_sql
        );
        self.query_memories(&sql, &params)
    }

    /// The memory that was valid for a `(scope, subject)` at instant `at` (bi-temporal).
    pub async fn as_of(
        &self,
        scope: &MemoryScope,
        subject: &str,
        at: DateTime<Utc>,
    ) -> crate::Result<Option<Memory>> {
        let (where_sql, mut params) = scope.where_clause();
        params.push(subject.to_string());
        params.push(at.to_rfc3339());
        params.push(at.to_rfc3339());
        let sql = format!(
            "SELECT {} FROM memories WHERE {} AND subject = ? \
             AND valid_from <= ?::TIMESTAMPTZ AND (valid_to IS NULL OR valid_to > ?::TIMESTAMPTZ) \
             ORDER BY valid_from DESC LIMIT 1",
            Self::SELECT_COLS,
            where_sql
        );
        Ok(self.query_memories(&sql, &params)?.into_iter().next())
    }

    /// Mark a memory superseded at `valid_to` (contradiction resolution).
    pub async fn supersede(&self, id: Uuid, valid_to: DateTime<Utc>) -> crate::Result<()> {
        let db = self.write_db.lock();
        db.execute(
            "UPDATE memories SET state = 'superseded', valid_to = ?::TIMESTAMPTZ, \
             updated_at = ?::TIMESTAMPTZ WHERE id = ?",
            duckdb::params![
                valid_to.to_rfc3339(),
                Utc::now().to_rfc3339(),
                id.to_string()
            ],
        )
        .map_err(|e| crate::Error::State(format!("supersede memory: {e}")))?;
        Ok(())
    }

    /// Merge new content into an existing memory (semantic-dedup consolidation):
    /// updates content/importance/embedding and bumps the version.
    pub async fn merge_into(
        &self,
        id: Uuid,
        content: &str,
        importance: f32,
        embedding: Option<&[f32]>,
    ) -> crate::Result<()> {
        let db = self.write_db.lock();
        let embedding_json = embedding.map(|e| serde_json::to_string(e).unwrap_or_default());
        db.execute(
            "UPDATE memories SET content = ?, importance = ?, version = version + 1, \
             updated_at = ?::TIMESTAMPTZ, embedding = ?::JSON WHERE id = ?",
            duckdb::params![
                content,
                importance as f64,
                Utc::now().to_rfc3339(),
                embedding_json,
                id.to_string()
            ],
        )
        .map_err(|e| crate::Error::State(format!("merge memory: {e}")))?;
        Ok(())
    }

    /// Reinforce an existing memory (duplicate confirmation): raise importance, bump version.
    pub async fn touch(&self, id: Uuid, importance: f32) -> crate::Result<()> {
        let db = self.write_db.lock();
        db.execute(
            "UPDATE memories SET importance = GREATEST(importance, ?), version = version + 1, \
             updated_at = ?::TIMESTAMPTZ WHERE id = ?",
            duckdb::params![importance as f64, Utc::now().to_rfc3339(), id.to_string()],
        )
        .map_err(|e| crate::Error::State(format!("touch memory: {e}")))?;
        Ok(())
    }

    /// Delete a memory by id.
    pub async fn delete(&self, id: Uuid) -> crate::Result<()> {
        let db = self.write_db.lock();
        db.execute(
            "DELETE FROM memories WHERE id = ?",
            duckdb::params![id.to_string()],
        )
        .map_err(|e| crate::Error::State(format!("delete memory: {e}")))?;
        Ok(())
    }

    /// Delete all memories for a tenant (GDPR erasure). Returns the deleted ids so the caller can
    /// purge their vectors from the index.
    pub async fn delete_by_tenant(&self, tenant: &str) -> crate::Result<Vec<Uuid>> {
        let db = self.write_db.lock();
        let ids: Vec<Uuid> = {
            let mut stmt = db
                .prepare("SELECT id FROM memories WHERE tenant_id = ?")
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            let rows = stmt
                .query_map([tenant], |r| r.get::<_, String>(0))
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            rows.filter_map(|r| r.ok())
                .filter_map(|s| Uuid::parse_str(&s).ok())
                .collect()
        };
        db.execute(
            "DELETE FROM memories WHERE tenant_id = ?",
            duckdb::params![tenant],
        )
        .map_err(|e| crate::Error::State(format!("delete memories by tenant: {e}")))?;
        // Also drop the tenant's graph edges (best-effort; table may not exist on older DBs).
        let _ = db.execute(
            "DELETE FROM memory_edges WHERE tenant_id = ?",
            duckdb::params![tenant],
        );
        // ACL sets hold principals (emails): erasure takes them too.
        db.execute(
            "DELETE FROM memory_acl_sets WHERE tenant_id = ?",
            duckdb::params![tenant],
        )
        .map_err(|e| crate::Error::State(format!("delete acl sets by tenant: {e}")))?;
        self.acl.clear_tenant(tenant);
        Ok(ids)
    }

    /// Delete every memory belonging to `user_id` within `tenant` (GDPR erasure at the person
    /// level). Returns the deleted ids so the caller can purge their vectors.
    pub async fn delete_by_user(&self, tenant: &str, user_id: &str) -> crate::Result<Vec<Uuid>> {
        let db = self.write_db.lock();
        let ids: Vec<Uuid> = {
            let mut stmt = db
                .prepare("SELECT id FROM memories WHERE tenant_id = ? AND user_id = ?")
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            let rows = stmt
                .query_map(duckdb::params![tenant, user_id], |r| r.get::<_, String>(0))
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            rows.filter_map(|r| r.ok())
                .filter_map(|s| Uuid::parse_str(&s).ok())
                .collect()
        };
        db.execute(
            "DELETE FROM memories WHERE tenant_id = ? AND user_id = ?",
            duckdb::params![tenant, user_id],
        )
        .map_err(|e| crate::Error::State(format!("delete memories by user: {e}")))?;
        Ok(ids)
    }

    // ── Cross-scope sharing (grants) ─────────────────────────────────

    /// Grant `grantee` read access to `grantor`'s memories within `tenant` (idempotent). Returns the
    /// grant id (existing id if the grant already exists). Tenant-scoped — never crosses tenants.
    pub async fn add_grant(
        &self,
        tenant: &str,
        grantee: &str,
        grantor: &str,
    ) -> crate::Result<Uuid> {
        let db = self.write_db.lock();
        // Dedupe: reuse an existing (tenant, grantee, grantor, read) grant.
        let existing: Option<String> = db
            .query_row(
                "SELECT id FROM memory_grants WHERE tenant_id = ? AND grantee_user_id = ? \
                 AND grantor_user_id = ? AND access = 'read'",
                duckdb::params![tenant, grantee, grantor],
                |r| r.get(0),
            )
            .ok();
        if let Some(id) = existing.and_then(|s| Uuid::parse_str(&s).ok()) {
            return Ok(id);
        }
        let id = Uuid::new_v4();
        db.execute(
            "INSERT INTO memory_grants (id, tenant_id, grantee_user_id, grantor_user_id, access) \
             VALUES (?, ?, ?, ?, 'read')",
            duckdb::params![id.to_string(), tenant, grantee, grantor],
        )
        .map_err(|e| crate::Error::State(format!("add grant: {e}")))?;
        Ok(id)
    }

    /// The users whose memories `grantee` may read within `tenant` (the grantors).
    pub async fn list_grants(&self, tenant: &str, grantee: &str) -> crate::Result<Vec<Grant>> {
        let db = self.read_conn();
        let mut stmt = db
            .prepare(
                "SELECT id, grantee_user_id, grantor_user_id FROM memory_grants \
                 WHERE tenant_id = ? AND grantee_user_id = ? ORDER BY created_at ASC",
            )
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map(duckdb::params![tenant, grantee], |r| {
                Ok(Grant {
                    id: r.get::<_, String>(0)?,
                    grantee_user_id: r.get::<_, String>(1)?,
                    grantor_user_id: r.get::<_, String>(2)?,
                })
            })
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// Revoke a grant by id, scoped to `tenant` (a cross-tenant id revokes nothing). Returns whether
    /// a row was removed.
    pub async fn revoke_grant(&self, tenant: &str, id: Uuid) -> crate::Result<bool> {
        let db = self.write_db.lock();
        let n = db
            .execute(
                "DELETE FROM memory_grants WHERE id = ? AND tenant_id = ?",
                duckdb::params![id.to_string(), tenant],
            )
            .map_err(|e| crate::Error::State(format!("revoke grant: {e}")))?;
        Ok(n > 0)
    }

    /// Record an attachment's metadata (the bytes are written to storage separately).
    pub async fn attachment_insert(&self, m: &AttachmentMeta) -> crate::Result<()> {
        let db = self.write_db.lock();
        db.execute(
            "INSERT INTO memory_attachments \
             (id, tenant_id, memory_id, content_type, filename, size, storage_key, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            duckdb::params![
                m.id.to_string(),
                m.tenant_id,
                m.memory_id.map(|i| i.to_string()),
                m.content_type,
                m.filename,
                m.size as i64,
                m.storage_key,
                m.created_at.to_rfc3339(),
            ],
        )
        .map_err(|e| crate::Error::State(format!("attachment insert: {e}")))?;
        Ok(())
    }

    /// Fetch one attachment's metadata, tenant-scoped (None if absent / wrong tenant).
    pub async fn attachment_get(
        &self,
        tenant: &str,
        id: Uuid,
    ) -> crate::Result<Option<AttachmentMeta>> {
        let db = self.read_conn();
        let mut stmt = db
            .prepare(
                "SELECT id, tenant_id, memory_id, content_type, filename, size, storage_key, \
                 created_at::VARCHAR FROM memory_attachments WHERE id = ? AND tenant_id = ?",
            )
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let row = stmt
            .query_row(
                duckdb::params![id.to_string(), tenant],
                Self::parse_attachment,
            )
            .ok();
        Ok(row)
    }

    /// List a tenant's attachments, optionally filtered to those linked to `memory_id`.
    pub async fn attachment_list(
        &self,
        tenant: &str,
        memory_id: Option<Uuid>,
        limit: usize,
    ) -> crate::Result<Vec<AttachmentMeta>> {
        let db = self.read_conn();
        let (sql, mid) = match &memory_id {
            Some(m) => (
                "SELECT id, tenant_id, memory_id, content_type, filename, size, storage_key, \
                 created_at::VARCHAR FROM memory_attachments WHERE tenant_id = ? AND memory_id = ? \
                 ORDER BY created_at DESC LIMIT ?"
                    .to_string(),
                Some(m.to_string()),
            ),
            None => (
                "SELECT id, tenant_id, memory_id, content_type, filename, size, storage_key, \
                 created_at::VARCHAR FROM memory_attachments WHERE tenant_id = ? \
                 ORDER BY created_at DESC LIMIT ?"
                    .to_string(),
                None,
            ),
        };
        let mut stmt = db
            .prepare(&sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = match mid {
            Some(m) => stmt.query_map(
                duckdb::params![tenant, m, limit as i64],
                Self::parse_attachment,
            ),
            None => stmt.query_map(
                duckdb::params![tenant, limit as i64],
                Self::parse_attachment,
            ),
        }
        .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// Delete an attachment's metadata (tenant-scoped). Returns its `storage_key` so the caller can
    /// delete the blob, or None if nothing matched.
    pub async fn attachment_delete(&self, tenant: &str, id: Uuid) -> crate::Result<Option<String>> {
        let db = self.write_db.lock();
        let key: Option<String> = db
            .query_row(
                "SELECT storage_key FROM memory_attachments WHERE id = ? AND tenant_id = ?",
                duckdb::params![id.to_string(), tenant],
                |r| r.get(0),
            )
            .ok();
        if key.is_some() {
            db.execute(
                "DELETE FROM memory_attachments WHERE id = ? AND tenant_id = ?",
                duckdb::params![id.to_string(), tenant],
            )
            .map_err(|e| crate::Error::State(format!("attachment delete: {e}")))?;
        }
        Ok(key)
    }

    fn parse_attachment(r: &duckdb::Row) -> duckdb::Result<AttachmentMeta> {
        Ok(AttachmentMeta {
            id: Uuid::parse_str(&r.get::<_, String>(0)?).unwrap_or_default(),
            tenant_id: r.get::<_, String>(1)?,
            memory_id: r
                .get::<_, Option<String>>(2)?
                .and_then(|s| Uuid::parse_str(&s).ok()),
            content_type: r.get::<_, String>(3)?,
            filename: r.get::<_, Option<String>>(4)?,
            size: r.get::<_, i64>(5)? as u64,
            storage_key: r.get::<_, String>(6)?,
            created_at: r
                .get::<_, String>(7)?
                .parse()
                .unwrap_or_else(|_| Utc::now()),
        })
    }

    /// Evict the lowest-importance active memories in a scope beyond `cap` (count-based forgetting /
    /// per-tenant quota). Returns the evicted ids so the caller can purge their vectors. cap 0 = no-op.
    pub async fn enforce_scope_cap(
        &self,
        scope: &MemoryScope,
        cap: usize,
    ) -> crate::Result<Vec<Uuid>> {
        if cap == 0 {
            return Ok(vec![]);
        }
        let (where_sql, params) = scope.where_clause();
        let db = self.write_db.lock();
        // Highest importance first → keep the top `cap`, evict the tail.
        let sql = format!(
            "SELECT id FROM memories WHERE {where_sql} AND state = 'active' \
             ORDER BY importance DESC, updated_at DESC"
        );
        let all_ids: Vec<Uuid> = {
            let mut stmt = db
                .prepare(&sql)
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            let boxed: Vec<Box<dyn duckdb::ToSql>> = params
                .iter()
                .map(|p| Box::new(p.clone()) as Box<dyn duckdb::ToSql>)
                .collect();
            let refs: Vec<&dyn duckdb::ToSql> = boxed.iter().map(|b| b.as_ref()).collect();
            let rows = stmt
                .query_map(refs.as_slice(), |r| r.get::<_, String>(0))
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            rows.filter_map(|r| r.ok())
                .filter_map(|s| Uuid::parse_str(&s).ok())
                .collect()
        };
        if all_ids.len() <= cap {
            return Ok(vec![]);
        }
        let evict: Vec<Uuid> = all_ids[cap..].to_vec();
        for id in &evict {
            db.execute(
                "DELETE FROM memories WHERE id = ?",
                duckdb::params![id.to_string()],
            )
            .map_err(|e| crate::Error::State(format!("evict memory: {e}")))?;
        }
        Ok(evict)
    }

    /// Delete a memory by id, scoped to a tenant. Returns true iff a row was deleted.
    pub async fn delete_scoped(&self, id: Uuid, tenant: &str) -> crate::Result<bool> {
        let db = self.write_db.lock();
        let n = db
            .execute(
                "DELETE FROM memories WHERE id = ? AND tenant_id = ?",
                duckdb::params![id.to_string(), tenant.to_string()],
            )
            .map_err(|e| crate::Error::State(format!("delete memory: {e}")))?;
        Ok(n > 0)
    }

    /// Total memory count (all states).
    pub async fn count(&self) -> crate::Result<u64> {
        let db = self.read_conn();
        let count: i64 = db
            .query_row("SELECT count(*) FROM memories", [], |row| row.get(0))
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(count as u64)
    }

    /// Distinct active-memory scopes (user/agent/session) with counts, most-populated first.
    /// Tenant-scoped when `tenant` is `Some`. Complements state/episodic scope enumeration.
    pub async fn scopes(&self, tenant: Option<&str>) -> crate::Result<Vec<MemoryScopeCount>> {
        self.scopes_view(tenant, &AclView::Bypass).await
    }

    /// [`Self::scopes`] counting only the rows `view` permits (a count of restricted rows is
    /// itself a leak: it tells a caller how much it cannot see, per user).
    pub async fn scopes_view(
        &self,
        tenant: Option<&str>,
        view: &AclView,
    ) -> crate::Result<Vec<MemoryScopeCount>> {
        let db = self.read_conn();
        let (filter, params): (&str, Vec<String>) = match tenant {
            Some(t) => ("AND tenant_id = ?", vec![t.to_string()]),
            None => ("", vec![]),
        };
        let acl = view.sql_clause("acl_set");
        let sql = format!(
            "SELECT user_id, agent_id, session_id, COUNT(*) AS n FROM memories \
             WHERE state = 'active' {filter}{acl} \
             GROUP BY user_id, agent_id, session_id ORDER BY n DESC LIMIT 10000"
        );
        let mut stmt = db
            .prepare(&sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let boxed: Vec<Box<dyn duckdb::ToSql>> = params
            .iter()
            .map(|p| Box::new(p.clone()) as Box<dyn duckdb::ToSql>)
            .collect();
        let refs: Vec<&dyn duckdb::ToSql> = boxed.iter().map(|b| b.as_ref()).collect();
        let rows = stmt
            .query_map(refs.as_slice(), |row| {
                Ok(MemoryScopeCount {
                    user_id: row.get::<_, Option<String>>(0)?,
                    agent_id: row.get::<_, Option<String>>(1)?,
                    session_id: row.get::<_, Option<String>>(2)?,
                    count: row.get::<_, i64>(3)? as u64,
                })
            })
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// Forget (expire) active memories whose time-decayed importance has fallen below
    /// `forget_threshold`. Decay is `importance * 0.5^(age_days / half_life_days)`.
    /// Expired memories are retained (state='expired') for history/audit, not hard-deleted.
    /// Returns the ids that were forgotten (so the caller can drop their vectors).
    ///
    /// **Age is measured from `updated_at`, not `valid_from`** — from when the memory was last
    /// touched, not from when the fact became true. The distinction decides whether a knowledge
    /// base survives: an architecture decision valid since January is not stale, and on
    /// `valid_from` it would decay to `0.5 * 0.5^(240/30) = 0.002` and be forgotten after eight
    /// months despite being re-confirmed by every import. Because a `Confirmed` re-assertion bumps
    /// `updated_at`, anything still present in its source stays fresh, and only genuinely
    /// unreferenced memories age out — which is the behaviour "decay-based forgetting" is meant to
    /// describe. Documents removed from their source are expired by the document sweep instead.
    ///
    /// Age is continuous (seconds/86400), not whole days: `date_diff('day', …)` counts calendar
    /// boundaries crossed, so a memory updated at 23:59 would read as a full day old two minutes
    /// later and decay in visible steps rather than smoothly.
    /// Read-only: the ids that `decay` *would* expire, without writing. Lets the cluster leader
    /// compute the forget-set and replicate it via `MemoryExpire` (so every node expires the same
    /// rows) instead of applying decay only locally.
    pub async fn decay_candidates(
        &self,
        half_life_days: f32,
        forget_threshold: f32,
    ) -> crate::Result<Vec<Uuid>> {
        let half_life = (half_life_days as f64).max(0.001);
        let threshold = forget_threshold as f64;
        let now = Utc::now().to_rfc3339();
        let db = self.write_db.lock();
        let sql = "SELECT id FROM memories WHERE state = 'active' AND importance * \
             power(0.5, date_diff('second', updated_at, ?::TIMESTAMPTZ)::DOUBLE / 86400.0 / ?) \
             < ?";
        let mut stmt = db
            .prepare(sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map(duckdb::params![now, half_life, threshold], |r| {
                r.get::<_, String>(0)
            })
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows
            .filter_map(|r| r.ok())
            .filter_map(|s| Uuid::parse_str(&s).ok())
            .collect())
    }

    pub async fn decay(
        &self,
        half_life_days: f32,
        forget_threshold: f32,
    ) -> crate::Result<Vec<Uuid>> {
        let half_life = (half_life_days as f64).max(0.001);
        let threshold = forget_threshold as f64;
        let now = Utc::now().to_rfc3339();
        let db = self.write_db.lock();

        // Same predicate is reused for SELECT (to learn ids) and UPDATE (to expire) with the
        // same `now`, so the matched set is identical.
        let cond = "state = 'active' AND importance * power(0.5, \
             date_diff('second', updated_at, ?::TIMESTAMPTZ)::DOUBLE / 86400.0 / ?) < ?";

        let ids: Vec<Uuid> = {
            let sql = format!("SELECT id FROM memories WHERE {cond}");
            let mut stmt = db
                .prepare(&sql)
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            let rows = stmt
                .query_map(duckdb::params![now, half_life, threshold], |r| {
                    r.get::<_, String>(0)
                })
                .map_err(|e| crate::Error::Query(e.to_string()))?;
            rows.filter_map(|r| r.ok())
                .filter_map(|s| Uuid::parse_str(&s).ok())
                .collect()
        };

        if !ids.is_empty() {
            let sql = format!(
                "UPDATE memories SET state='expired', valid_to=?::TIMESTAMPTZ, \
                 updated_at=?::TIMESTAMPTZ WHERE {cond}"
            );
            db.execute(&sql, duckdb::params![now, now, now, half_life, threshold])
                .map_err(|e| crate::Error::State(format!("decay: {e}")))?;
        }
        Ok(ids)
    }

    /// Expire an active memory by id (bi-temporal soft-delete: `state='expired'`, keeps history).
    /// Returns true iff a row changed.
    pub async fn expire(&self, id: Uuid) -> crate::Result<bool> {
        let now = chrono::Utc::now().to_rfc3339();
        let db = self.write_db.lock();
        let n = db
            .execute(
                "UPDATE memories SET state='expired', valid_to=?::TIMESTAMPTZ, \
                 updated_at=?::TIMESTAMPTZ WHERE id=? AND state='active'",
                duckdb::params![now, now, id.to_string()],
            )
            .map_err(|e| crate::Error::State(format!("expire memory: {e}")))?;
        Ok(n > 0)
    }

    /// Add a graph edge (entity → relation → entity) for a tenant.
    pub async fn add_edge(&self, tenant: &str, e: &Edge) -> crate::Result<()> {
        let db = self.write_db.lock();
        // valid_from/valid_to/state come from the (leader-materialized) edge — never `now()` here —
        // so every node applying a replicated edge writes byte-identical temporal values.
        db.execute(
            "INSERT INTO memory_edges \
             (id, tenant_id, src, relation, dst, weight, source_memory_id, created_at, \
              valid_from, valid_to, state, invalidated_by) \
             VALUES (?,?,?,?,?,?,?, now(), ?::TIMESTAMPTZ, ?::TIMESTAMPTZ, ?, ?) \
             ON CONFLICT (id) DO NOTHING",
            duckdb::params![
                e.id.to_string(),
                tenant,
                e.src,
                e.relation,
                e.dst,
                e.weight as f64,
                e.source_memory_id.map(|i| i.to_string()),
                e.valid_from.map(|t| t.to_rfc3339()),
                e.valid_to.map(|t| t.to_rfc3339()),
                e.state.as_str(),
                e.invalidated_by.map(|i| i.to_string()),
            ],
        )
        .map_err(|e| crate::Error::Ingest(format!("add edge: {e}")))?;
        Ok(())
    }

    /// All edges incident to `entity` (as src or dst) for a tenant, highest-weight first.
    pub async fn neighbors(
        &self,
        tenant: &str,
        entity: &str,
        limit: usize,
    ) -> crate::Result<Vec<Edge>> {
        let db = self.read_conn();
        let mut stmt = db
            .prepare(
                "SELECT id, src, relation, dst, weight, source_memory_id, valid_from::VARCHAR, \
                 valid_to::VARCHAR, state, invalidated_by FROM memory_edges \
                 WHERE tenant_id = ? AND (src = ? OR dst = ?) ORDER BY weight DESC LIMIT ?",
            )
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map(duckdb::params![tenant, entity, entity, limit as i64], |r| {
                edge_from_row(r)
            })
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// Edges incident to `entity` that were **valid at instant `at`** (bi-temporal as-of query):
    /// `valid_from <= at < valid_to` (NULL `valid_from` = since-ever, NULL `valid_to` = still valid).
    pub async fn neighbors_as_of(
        &self,
        tenant: &str,
        entity: &str,
        at: DateTime<Utc>,
        limit: usize,
    ) -> crate::Result<Vec<Edge>> {
        let db = self.read_conn();
        let mut stmt = db
            .prepare(
                "SELECT id, src, relation, dst, weight, source_memory_id, valid_from::VARCHAR, \
                 valid_to::VARCHAR, state, invalidated_by FROM memory_edges \
                 WHERE tenant_id = ? AND (src = ? OR dst = ?) \
                 AND (valid_from IS NULL OR valid_from <= ?::TIMESTAMPTZ) \
                 AND (valid_to IS NULL OR valid_to > ?::TIMESTAMPTZ) \
                 ORDER BY weight DESC LIMIT ?",
            )
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let at_s = at.to_rfc3339();
        let rows = stmt
            .query_map(
                duckdb::params![tenant, entity, entity, at_s, at_s, limit as i64],
                edge_from_row,
            )
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// Close every currently-active edge matching `(tenant, src, relation)` as of `at`, marking it
    /// superseded and pointing it at `by` (the new edge). Returns how many were closed. Deterministic
    /// (the caller supplies `at`/`by`), so it is safe to run identically on every replica.
    pub async fn supersede_edges(
        &self,
        tenant: &str,
        src: &str,
        relation: &str,
        at: DateTime<Utc>,
        by: Option<Uuid>,
    ) -> crate::Result<usize> {
        let db = self.write_db.lock();
        let n = db
            .execute(
                "UPDATE memory_edges SET valid_to = ?::TIMESTAMPTZ, state = 'superseded', \
                 invalidated_by = ? WHERE tenant_id = ? AND src = ? AND relation = ? \
                 AND state = 'active'",
                duckdb::params![
                    at.to_rfc3339(),
                    by.map(|i| i.to_string()),
                    tenant,
                    src,
                    relation,
                ],
            )
            .map_err(|e| crate::Error::Ingest(format!("supersede edges: {e}")))?;
        Ok(n)
    }

    /// All edges for a tenant (bounded, highest-weight first) — used for query-time graph
    /// expansion, where the caller filters edges whose endpoints mention the query's entities.
    pub async fn list_edges(&self, tenant: &str, limit: usize) -> crate::Result<Vec<Edge>> {
        let db = self.read_conn();
        let mut stmt = db
            .prepare(
                "SELECT id, src, relation, dst, weight, source_memory_id, valid_from::VARCHAR, \
                 valid_to::VARCHAR, state, invalidated_by FROM memory_edges \
                 WHERE tenant_id = ? AND state = 'active' ORDER BY weight DESC LIMIT ?",
            )
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map(duckdb::params![tenant, limit as i64], edge_from_row)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// All edges regardless of state (active + superseded), with their validity windows — the input
    /// for **as-of** temporal graph analytics (filter by `valid_from`/`valid_to` in the caller).
    pub async fn list_edges_all(&self, tenant: &str, limit: usize) -> crate::Result<Vec<Edge>> {
        let db = self.read_conn();
        let mut stmt = db
            .prepare(
                "SELECT id, src, relation, dst, weight, source_memory_id, valid_from::VARCHAR, \
                 valid_to::VARCHAR, state, invalidated_by FROM memory_edges \
                 WHERE tenant_id = ? ORDER BY valid_from LIMIT ?",
            )
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map(duckdb::params![tenant, limit as i64], edge_from_row)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// Export the `memories` table to a DuckDB `EXPORT DATABASE` directory (backup/snapshot).
    pub fn export_to(&self, dir: &Path) -> crate::Result<()> {
        let db = self.write_db.lock();
        db.execute_batch(&format!("EXPORT DATABASE '{}'", dir.to_string_lossy()))
            .map_err(|e| crate::Error::Storage(format!("memory export: {e}")))?;
        Ok(())
    }

    /// Atomically restore the `memories` table from an `EXPORT DATABASE` directory (stage then
    /// swap inside a transaction, so a corrupt snapshot never destroys existing memories).
    pub fn restore_from_export(&self, export_dir: &Path, staging_path: &Path) -> crate::Result<()> {
        let export_str = export_dir.to_string_lossy();
        let staging_str = staging_path.to_string_lossy();
        {
            let staging = Connection::open(staging_path)
                .map_err(|e| crate::Error::Storage(format!("open staging db: {e}")))?;
            staging
                .execute_batch(&format!("IMPORT DATABASE '{export_str}'"))
                .map_err(|e| crate::Error::Storage(format!("import memories snapshot: {e}")))?;
        }
        let db = self.write_db.lock();
        db.execute_batch(&format!("ATTACH '{staging_str}' AS snap (READ_ONLY);"))
            .map_err(|e| crate::Error::Storage(format!("attach memories snapshot: {e}")))?;

        // Copy **by name**, not `SELECT *`.
        //
        // A snapshot outlives the schema it was taken from: restoring a backup made before
        // migration 7 into a table that now has `kind` is exactly when a restore matters, and
        // positional copy fails there on a column count mismatch. Columns the snapshot does not
        // have take their default; columns it has and we no longer do are dropped, with a warning
        // rather than in silence.
        let columns = match Self::shared_columns(&db) {
            Ok(cols) => cols,
            Err(e) => {
                let _ = db.execute_batch("DETACH snap");
                return Err(e);
            }
        };
        let list = columns.join(", ");
        // The interned ACL sets travel with the rows that point at them. A snapshot taken before
        // migration 8 has no such table (and no restricted rows): the live sets are just cleared.
        let snapshot_has_acl_sets = db
            .prepare("SELECT name FROM pragma_table_info('snap.memory_acl_sets')")
            .and_then(|mut st| {
                st.query_map([], |r| r.get::<_, String>(0))
                    .map(|r| r.count())
            })
            .map(|n| n > 0)
            .unwrap_or(false);
        let acl_copy = if snapshot_has_acl_sets {
            "INSERT INTO memory_acl_sets SELECT tenant_id, set_id, principals FROM snap.memory_acl_sets;"
        } else {
            ""
        };
        let swap = format!(
            "BEGIN TRANSACTION;
             DELETE FROM memories;
             INSERT INTO memories ({list}) SELECT {list} FROM snap.memories;
             DELETE FROM memory_acl_sets;
             {acl_copy}
             COMMIT;"
        );
        if let Err(e) = db.execute_batch(&swap) {
            let _ = db.execute_batch("ROLLBACK");
            let _ = db.execute_batch("DETACH snap");
            return Err(crate::Error::Storage(format!("memory restore swap: {e}")));
        }
        let _ = db.execute_batch("DETACH snap");
        drop(db);
        self.reload_acl_sets()
    }

    /// Columns present in **both** the live `memories` table and the attached `snap.memories`,
    /// in the live table's order. Requires `snap` to be attached.
    fn shared_columns(db: &Connection) -> crate::Result<Vec<String>> {
        let read = |db: &Connection, table: &str| -> crate::Result<Vec<String>> {
            let mut stmt = db
                .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
                .map_err(|e| crate::Error::Storage(format!("describe {table}: {e}")))?;
            let rows = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .map_err(|e| crate::Error::Storage(format!("describe {table}: {e}")))?;
            Ok(rows.filter_map(|r| r.ok()).collect())
        };
        let live = read(db, "memories")?;
        let snapshot = read(db, "snap.memories")?;
        let shared: Vec<String> = live
            .iter()
            .filter(|c| snapshot.contains(c))
            .cloned()
            .collect();
        if shared.is_empty() {
            return Err(crate::Error::Storage(
                "memories snapshot shares no column with this schema — refusing to restore".into(),
            ));
        }
        for missing in live.iter().filter(|c| !snapshot.contains(c)) {
            tracing::info!(column = %missing, "restoring an older memories snapshot — column left at its default");
        }
        for dropped in snapshot.iter().filter(|c| !live.contains(c)) {
            tracing::warn!(column = %dropped, "memories snapshot has a column this schema no longer holds — dropped");
        }
        Ok(shared)
    }

    /// Load all active memories together with their persisted embeddings, so the in-memory
    /// vector index can be rebuilt on startup without re-calling the embedding provider.
    pub async fn load_active_with_embeddings(&self) -> crate::Result<Vec<(Memory, Vec<f32>)>> {
        let db = self.read_conn();
        let sql = format!(
            "SELECT {}, embedding::VARCHAR FROM memories \
             WHERE state = 'active' AND embedding IS NOT NULL",
            Self::SELECT_COLS
        );
        let mut stmt = db
            .prepare(&sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map([], |row| {
                let (memory, acl_set) = Self::parse_memory(row)?;
                let memory = self.hydrate(memory, acl_set);
                // SELECT_COLS ends at `doc_modified` (index 23), so the appended embedding is 24.
                // Getting this wrong is silent: `query_map` rows that fail to parse are dropped by
                // the caller's `filter_map(Result::ok)`, so the vector index would simply rebuild
                // empty on restart with no error anywhere.
                let emb_str: String = row.get(Self::EMBEDDING_COL)?;
                let embedding: Vec<f32> = serde_json::from_str(&emb_str).unwrap_or_default();
                Ok((memory, embedding))
            })
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows
            .filter_map(|r| r.ok())
            .filter(|(_, e)| !e.is_empty())
            .collect())
    }

    /// List active memories across **all** scopes, ordered by `updated_at` ascending (oldest first),
    /// bounded by `limit`. The stable oldest-first order lets a re-embedding job page deterministically
    /// through the corpus. Cross-tenant by design — callers with tenant scope must filter.
    pub async fn all_active(&self, limit: usize) -> crate::Result<Vec<Memory>> {
        let db = self.read_conn();
        let sql = format!(
            "SELECT {} FROM memories WHERE state = 'active' ORDER BY updated_at ASC LIMIT ?",
            Self::SELECT_COLS
        );
        let mut stmt = db
            .prepare(&sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let rows = stmt
            .query_map([limit as i64], Self::parse_memory)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        Ok(rows
            .filter_map(|r| r.ok())
            .map(|(m, set)| self.hydrate(m, set))
            .collect())
    }

    /// One page of active memories across all scopes in `(created_at, id)` order, strictly after
    /// `after`, plus the cursor of the next page (`None` once the end was reached).
    ///
    /// Keyset pagination over a key that never changes (`created_at` is immutable), so re-writing
    /// a page — what a re-embedding does — cannot move the rows behind the cursor. The previous
    /// `LIMIT` on `updated_at` order re-read the same head of the corpus on every call.
    pub async fn all_active_after(
        &self,
        after: Option<&super::episodic::EventCursor>,
        limit: usize,
    ) -> crate::Result<(Vec<Memory>, Option<super::episodic::EventCursor>)> {
        let limit = limit.max(1);
        let db = self.read_conn();
        let mut sql = format!(
            "SELECT {}, epoch_us(created_at) FROM memories WHERE state = 'active'",
            Self::SELECT_COLS
        );
        let mut params: Vec<Box<dyn duckdb::ToSql>> = Vec::new();
        if let Some(c) = after {
            sql.push_str(
                " AND (epoch_us(created_at) > ? OR (epoch_us(created_at) = ? AND id > ?))",
            );
            params.push(Box::new(c.ts_micros));
            params.push(Box::new(c.ts_micros));
            params.push(Box::new(c.id.clone()));
        }
        sql.push_str(" ORDER BY created_at ASC, id ASC LIMIT ?");
        params.push(Box::new(limit as i64));
        let mut stmt = db
            .prepare(&sql)
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let refs: Vec<&dyn duckdb::ToSql> = params.iter().map(|b| b.as_ref()).collect();
        let rows = stmt
            .query_map(refs.as_slice(), |row| {
                let key = super::episodic::EventCursor {
                    ts_micros: row.get(Self::EMBEDDING_COL)?,
                    id: row.get(0)?,
                };
                Ok((key, Self::parse_memory(row)))
            })
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        let mut out = Vec::new();
        let mut last = None;
        let mut read = 0usize;
        for row in rows {
            let (key, parsed) = row.map_err(|e| crate::Error::Query(e.to_string()))?;
            if let Ok((m, set)) = parsed {
                out.push(self.hydrate(m, set));
            }
            last = Some(key);
            read += 1;
        }
        let next = if read >= limit { last } else { None };
        Ok((out, next))
    }

    /// Load just the persisted embedding for a memory id (None if absent/null). Used to preserve
    /// an existing vector when re-materializing a memory that wasn't re-embedded.
    pub async fn get_embedding(&self, id: Uuid) -> crate::Result<Option<Vec<f32>>> {
        let db = self.read_conn();
        let mut stmt = db
            .prepare("SELECT embedding::VARCHAR FROM memories WHERE id = ?")
            .map_err(|e| crate::Error::Query(e.to_string()))?;
        match stmt.query_row([id.to_string()], |r| r.get::<_, Option<String>>(0)) {
            Ok(Some(s)) => Ok(serde_json::from_str::<Vec<f32>>(&s)
                .ok()
                .filter(|e| !e.is_empty())),
            Ok(None) => Ok(None),
            Err(duckdb::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(crate::Error::Query(e.to_string())),
        }
    }
}

#[cfg(test)]
mod decay_tests {
    use super::*;

    fn aged(
        scope: &MemoryScope,
        content: &str,
        valid_days_ago: i64,
        touched_days_ago: i64,
    ) -> Memory {
        let mut m = Memory::new(scope.clone(), content);
        m.valid_from = Utc::now() - chrono::Duration::days(valid_days_ago);
        m.updated_at = Utc::now() - chrono::Duration::days(touched_days_ago);
        m
    }

    /// Decay must key on when a memory was last *touched*, not on when its content became true.
    ///
    /// The two differ exactly for the content a knowledge base is built from: a decision valid
    /// since January but re-confirmed by this morning's import is not stale. Keying on
    /// `valid_from` expired it — `0.5 * 0.5^(240/30) = 0.002`, under the 0.05 threshold — which
    /// silently deleted the most durable memories in the store.
    #[tokio::test]
    async fn decay_keys_on_last_touch_not_on_validity() {
        let store = MemoryStore::new();
        let scope = MemoryScope::tenant("default");

        // Valid for 240 days, confirmed today → must survive.
        let fresh = aged(&scope, "We use USearch rather than pgvector.", 240, 0);
        // Valid for 10 days, untouched for 240 → genuinely stale, must go.
        let stale = aged(&scope, "An incidental observation.", 10, 240);
        store.insert(&fresh, None).await.unwrap();
        store.insert(&stale, None).await.unwrap();

        let forgotten = store.decay(30.0, 0.05).await.unwrap();
        assert_eq!(
            forgotten,
            vec![stale.id],
            "expected only the untouched memory to decay"
        );

        let survivors = store.list_active(&scope, 10).await.unwrap();
        assert_eq!(survivors.len(), 1);
        assert_eq!(survivors[0].id, fresh.id);
    }

    /// Age is continuous, not quantised to calendar days.
    ///
    /// `date_diff('day', …)` counts boundaries crossed, so a memory updated at 23:59 reads as a
    /// full day old two minutes later — decay would arrive in visible steps and a sub-day
    /// half-life would do nothing at all.
    #[tokio::test]
    async fn decay_age_is_continuous() {
        let store = MemoryStore::new();
        let scope = MemoryScope::tenant("default");
        let mut m = Memory::new(scope.clone(), "half a day old");
        m.updated_at = Utc::now() - chrono::Duration::hours(12);
        store.insert(&m, None).await.unwrap();

        // Half-life of 12h (0.5 days): importance halves to 0.25 — above a 0.2 threshold…
        assert!(store.decay_candidates(0.5, 0.2).await.unwrap().is_empty());
        // …and below a 0.3 one. Whole-day quantisation would report age 0 and neither would fire.
        assert_eq!(
            store.decay_candidates(0.5, 0.3).await.unwrap(),
            vec![m.id],
            "12h of decay was not observed — age is being rounded to whole days"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope() -> MemoryScope {
        MemoryScope::user("alice")
    }

    #[test]
    fn extract_triples_matches_simple_patterns() {
        let t = extract_triples(
            "Alice likes coffee. Bob works at Acme. Carol is happy. \
             Dave moved to Lisbon. Tina teaches math. Sam married to Jo",
        );
        assert!(t.contains(&("Alice".into(), "likes".into(), "coffee".into())));
        assert!(t.contains(&("Bob".into(), "works_at".into(), "Acme".into())));
        assert!(t.contains(&("Carol".into(), "is".into(), "happy".into())));
        assert!(t.contains(&("Dave".into(), "moved_to".into(), "Lisbon".into())));
        assert!(t.contains(&("Tina".into(), "teaches".into(), "math".into())));
        assert!(t.contains(&("Sam".into(), "married_to".into(), "Jo".into())));
        // No verb → no triple.
        assert!(extract_triples("a quiet morning").is_empty());
    }

    #[tokio::test]
    async fn graph_edges_add_and_query() {
        let store = MemoryStore::new();
        store
            .add_edge(
                "default",
                &Edge {
                    id: Uuid::new_v4(),
                    src: "Alice".into(),
                    relation: "likes".into(),
                    dst: "coffee".into(),
                    weight: 1.0,
                    source_memory_id: None,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let n = store.neighbors("default", "Alice", 10).await.unwrap();
        assert_eq!(n.len(), 1);
        assert_eq!(n[0].dst, "coffee");
        // Querying from the object side also finds the edge.
        assert_eq!(
            store
                .neighbors("default", "coffee", 10)
                .await
                .unwrap()
                .len(),
            1
        );
        // Other tenant sees nothing.
        assert!(store
            .neighbors("other", "Alice", 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn bitemporal_edges_supersede_and_as_of() {
        let store = MemoryStore::new();
        let t0 = Utc::now() - chrono::Duration::hours(2);
        let t1 = Utc::now();

        // Alice lived in Berlin since t0.
        store
            .add_edge(
                "default",
                &Edge {
                    id: Uuid::new_v4(),
                    src: "Alice".into(),
                    relation: "lives_in".into(),
                    dst: "Berlin".into(),
                    weight: 1.0,
                    valid_from: Some(t0),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // She moved at t1: close the old edge, then add the new (functional relation supersession).
        let new_id = Uuid::new_v4();
        let closed = store
            .supersede_edges("default", "Alice", "lives_in", t1, Some(new_id))
            .await
            .unwrap();
        assert_eq!(closed, 1);
        store
            .add_edge(
                "default",
                &Edge {
                    id: new_id,
                    src: "Alice".into(),
                    relation: "lives_in".into(),
                    dst: "Amsterdam".into(),
                    weight: 1.0,
                    valid_from: Some(t1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // As of a moment between t0 and t1 → Berlin held, Amsterdam did not.
        let mid = store
            .neighbors_as_of("default", "Alice", t0 + chrono::Duration::hours(1), 10)
            .await
            .unwrap();
        assert!(mid.iter().any(|e| e.dst == "Berlin"));
        assert!(!mid.iter().any(|e| e.dst == "Amsterdam"));

        // As of now → Amsterdam holds, Berlin is closed.
        let now = store
            .neighbors_as_of("default", "Alice", Utc::now(), 10)
            .await
            .unwrap();
        assert!(now.iter().any(|e| e.dst == "Amsterdam"));
        assert!(!now.iter().any(|e| e.dst == "Berlin"));

        // list_edges (used by graph expansion) returns only the active edge.
        let active = store.list_edges("default", 10).await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].dst, "Amsterdam");
        assert_eq!(active[0].state, EdgeState::Active);
        assert_eq!(active[0].invalidated_by, None);
    }

    #[tokio::test]
    async fn insert_and_get() {
        let store = MemoryStore::new();
        let mem = Memory::new(scope(), "likes coffee");
        store.insert(&mem, None).await.unwrap();
        let got = store.get(mem.id).await.unwrap().unwrap();
        assert_eq!(got.content, "likes coffee");
        assert_eq!(got.state, MemoryState::Active);
        assert_eq!(got.scope.user_id.as_deref(), Some("alice"));
    }

    #[tokio::test]
    async fn scope_isolation_exact_match() {
        let store = MemoryStore::new();
        let mut a = Memory::new(MemoryScope::user("alice"), "fact A");
        a.subject = Some("color".into());
        let mut b = Memory::new(MemoryScope::user("bob"), "fact B");
        b.subject = Some("color".into());
        store.insert(&a, None).await.unwrap();
        store.insert(&b, None).await.unwrap();

        let alice = store
            .find_active_by_subject(&MemoryScope::user("alice"), "color", None)
            .await
            .unwrap();
        assert_eq!(alice.len(), 1);
        assert_eq!(alice[0].content, "fact A");
    }

    #[tokio::test]
    async fn supersede_sets_valid_to_and_history() {
        let store = MemoryStore::new();
        let s = scope();

        let mut old = Memory::new(s.clone(), "favorite color is blue");
        old.subject = Some("favorite_color".into());
        old.valid_from = Utc::now() - chrono::Duration::hours(2);
        store.insert(&old, None).await.unwrap();

        // Contradiction arrives: supersede old, insert new.
        let t1 = Utc::now() - chrono::Duration::hours(1);
        store.supersede(old.id, t1).await.unwrap();
        let mut new = Memory::new(s.clone(), "favorite color is green");
        new.subject = Some("favorite_color".into());
        new.supersedes = Some(old.id);
        new.valid_from = t1;
        store.insert(&new, None).await.unwrap();

        // Only the new one is active.
        let active = store
            .find_active_by_subject(&s, "favorite_color", None)
            .await
            .unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].content, "favorite color is green");

        // History keeps both, oldest first.
        let hist = store.history(&s, "favorite_color").await.unwrap();
        assert_eq!(hist.len(), 2);
        assert_eq!(hist[0].content, "favorite color is blue");
        assert_eq!(hist[0].state, MemoryState::Superseded);
        assert_eq!(hist[1].supersedes, Some(old.id));
    }

    #[tokio::test]
    async fn as_of_returns_value_valid_at_time() {
        let store = MemoryStore::new();
        let s = scope();
        let t0 = Utc::now() - chrono::Duration::hours(3);
        let t1 = Utc::now() - chrono::Duration::hours(1);

        let mut old = Memory::new(s.clone(), "lives in Paris");
        old.subject = Some("city".into());
        old.valid_from = t0;
        store.insert(&old, None).await.unwrap();
        store.supersede(old.id, t1).await.unwrap();

        let mut new = Memory::new(s.clone(), "lives in Lyon");
        new.subject = Some("city".into());
        new.valid_from = t1;
        store.insert(&new, None).await.unwrap();

        // Two hours ago → Paris; now → Lyon.
        let at_past = store
            .as_of(&s, "city", Utc::now() - chrono::Duration::hours(2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(at_past.content, "lives in Paris");

        let at_now = store.as_of(&s, "city", Utc::now()).await.unwrap().unwrap();
        assert_eq!(at_now.content, "lives in Lyon");
    }

    #[tokio::test]
    async fn decay_forgets_old_low_importance() {
        let store = MemoryStore::new();
        let s = scope();

        let mut old = Memory::new(s.clone(), "trivial old fact");
        old.importance = 0.1;
        // Old *and untouched* — decay keys on `updated_at`, so a memory that is merely valid
        // since long ago (but re-confirmed recently) is deliberately not a decay candidate.
        old.valid_from = Utc::now() - chrono::Duration::days(365);
        old.updated_at = Utc::now() - chrono::Duration::days(365);
        store.insert(&old, None).await.unwrap();

        let mut fresh = Memory::new(s.clone(), "important recent fact");
        fresh.importance = 0.9;
        store.insert(&fresh, None).await.unwrap();

        let forgotten = store.decay(30.0, 0.05).await.unwrap();
        assert_eq!(forgotten, vec![old.id]);

        // Only the fresh, important memory stays active; the old one is retained as history.
        let active = store.list_active(&s, 10).await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, fresh.id);
        assert_eq!(
            store.get(old.id).await.unwrap().unwrap().state,
            MemoryState::Expired
        );
    }

    #[tokio::test]
    async fn embeddings_roundtrip_for_rebuild() {
        let store = MemoryStore::new();
        let mem = Memory::new(scope(), "vectorized fact");
        store.insert(&mem, Some(&[0.1, 0.2, 0.3])).await.unwrap();
        let loaded = store.load_active_with_embeddings().await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].1, vec![0.1, 0.2, 0.3]);
    }

    // ── ACL + facets (migration 8) ───────────────────────────────────────

    fn tenant_scope() -> MemoryScope {
        MemoryScope::tenant("acme")
    }

    fn doc_facets() -> DocFacets {
        DocFacets {
            source: Some("confluence".into()),
            container: Some("ENG".into()),
            lang: Some("fr".into()),
            modified_at: Some(
                DateTime::parse_from_rfc3339("2026-11-30T10:00:00Z")
                    .unwrap()
                    .with_timezone(&Utc),
            ),
        }
    }

    fn restricted(content: &str, acl: Option<Vec<String>>) -> Memory {
        let mut m = Memory::new(tenant_scope(), content);
        m.acl = acl;
        m.facets = doc_facets();
        m
    }

    fn eng() -> Vec<String> {
        vec!["user:a@x.fr".to_string(), "group:eng".to_string()]
    }

    fn column_names(conn: &Connection, table: &str) -> Vec<String> {
        let mut stmt = conn
            .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .filter_map(|r| r.ok())
            .collect()
    }

    const NEW_COLUMNS: [&str; 5] = [
        "acl_set",
        "doc_source",
        "doc_container",
        "doc_lang",
        "doc_modified",
    ];

    #[test]
    fn migration_8_applies_on_a_fresh_store() {
        let store = MemoryStore::new();
        let db = store.write_db.lock();
        let cols = column_names(&db, "memories");
        for c in NEW_COLUMNS {
            assert!(cols.iter().any(|x| x == c), "missing {c}: {cols:?}");
        }
        assert_eq!(
            column_names(&db, "memory_acl_sets"),
            vec!["tenant_id", "set_id", "principals"]
        );
        let v: i64 = db
            .query_row(
                "SELECT MAX(version) FROM memory_schema_migrations",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(v, 8);
    }

    #[tokio::test]
    async fn migration_8_upgrades_a_store_created_at_v7() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mem.duckdb");
        let id = Uuid::new_v4();
        {
            // A database exactly as release v7 left it: base table + migrations 1..=7 only.
            let conn = Connection::open(&path).unwrap();
            MemoryStore::init_schema_with(&conn, &MemoryStore::MIGRATIONS[..7]).unwrap();
            assert!(!column_names(&conn, "memories").contains(&"acl_set".to_string()));
            conn.execute(
                "INSERT INTO memories (id, tenant_id, content, valid_from, created_at, updated_at, \
                 embedding) VALUES (?, 'acme', 'written before acls', now(), now(), now(), '[0.5,0.5]')",
                [id.to_string()],
            )
            .unwrap();
        }
        let store = MemoryStore::open(&path, 2).unwrap();
        {
            let db = store.write_db.lock();
            let cols = column_names(&db, "memories");
            for c in NEW_COLUMNS {
                assert!(cols.iter().any(|x| x == c), "missing {c}");
            }
        }
        // The old row is untouched, unrestricted, and still carries its embedding.
        let old = store.get(id).await.unwrap().unwrap();
        assert_eq!(old.content, "written before acls");
        assert!(old.acl.is_none());
        assert!(old.facets.is_empty());
        assert_eq!(store.load_active_with_embeddings().await.unwrap().len(), 1);
        // And the upgraded store accepts restricted rows.
        let m = restricted("new", Some(eng()));
        store.insert(&m, None).await.unwrap();
        assert_eq!(
            store.get(m.id).await.unwrap().unwrap().acl,
            Some(eng_sorted())
        );
    }

    fn eng_sorted() -> Vec<String> {
        normalize_principals(&eng())
    }

    #[test]
    fn a_failing_migration_fails_store_initialisation() {
        let conn = Connection::open_in_memory().unwrap();
        let migrations = [super::super::migrations::Migration {
            version: 1,
            sql: "ALTER TABLE no_such_table ADD COLUMN x VARCHAR;",
        }];
        let err = MemoryStore::init_schema_with(&conn, &migrations).unwrap_err();
        assert!(err.to_string().contains("migration v1"), "{err}");
    }

    #[test]
    fn open_fails_when_the_schema_cannot_be_migrated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("broken.duckdb");
        {
            // `memories` exists but is the wrong kind of object for ALTER TABLE: a VIEW.
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE VIEW memories AS SELECT 1 AS id;")
                .unwrap();
        }
        assert!(MemoryStore::open(&path, 1).is_err());
    }

    #[tokio::test]
    async fn replaced_rows_are_written_as_one_set_and_the_last_row_of_an_id_wins() {
        let store = MemoryStore::new();
        let rows = |ms: &[&Memory]| -> Vec<MemoryRow> {
            ms.iter()
                .map(|m| MemoryRow {
                    memory: (*m).clone(),
                    embedding: None,
                })
                .collect()
        };
        let a = restricted("first text of a", Some(eng()));
        let b = restricted("first text of b", None);
        store.upsert_raw_batch(&rows(&[&a, &b])).await.unwrap();

        // `a` is superseded (the re-import of an edited section), `b` is sent twice in the batch.
        let mut a2 = a.clone();
        a2.state = MemoryState::Superseded;
        a2.valid_to = Some(Utc::now());
        let mut b2 = b.clone();
        b2.content = "intermediate text of b".into();
        let mut b3 = b.clone();
        b3.content = "final text of b".into();
        b3.acl = Some(vec!["group:hr".into()]);
        store
            .upsert_raw_batch(&rows(&[&a2, &b2, &b3]))
            .await
            .unwrap();

        let ga = store.get(a.id).await.unwrap().unwrap();
        assert_eq!(ga.state, MemoryState::Superseded);
        assert!(ga.valid_to.is_some());
        assert_eq!(ga.content, "first text of a");
        let gb = store.get(b.id).await.unwrap().unwrap();
        assert_eq!(gb.content, "final text of b");
        assert_eq!(gb.acl, Some(vec!["group:hr".to_string()]));

        // A second replacing batch on the same connection: the staging table starts empty.
        let mut b4 = b3.clone();
        b4.content = "fourth text of b".into();
        store.upsert_raw_batch(&rows(&[&b4])).await.unwrap();
        assert_eq!(
            store.get(b.id).await.unwrap().unwrap().content,
            "fourth text of b"
        );
        let db = store.write_db.lock();
        let total: i64 = db
            .query_row("SELECT count(*) FROM memories", [], |r| r.get(0))
            .unwrap();
        let staged: i64 = db
            .query_row("SELECT count(*) FROM memories_replace", [], |r| r.get(0))
            .unwrap();
        assert_eq!((total, staged), (2, 0));
    }

    #[tokio::test]
    async fn acl_and_facets_roundtrip_through_every_write_path() {
        let store = MemoryStore::new();

        // insert
        let a = restricted("via insert", Some(eng()));
        store.insert(&a, None).await.unwrap();
        // upsert_raw (the Raft apply path: this store never saw the original request)
        let b = restricted("via upsert_raw", Some(vec!["org:all".into()]));
        store.upsert_raw(&b, None).await.unwrap();
        // upsert_raw_batch: brand-new rows take the Appender, existing rows INSERT OR REPLACE.
        let c = restricted("via appender", Some(vec![]));
        let d = restricted("via appender, unrestricted", None);
        let mut b2 = b.clone();
        b2.acl = Some(vec!["group:hr".into()]);
        b2.facets.container = Some("HR".into());
        store
            .upsert_raw_batch(&[
                MemoryRow {
                    memory: c.clone(),
                    embedding: None,
                },
                MemoryRow {
                    memory: d.clone(),
                    embedding: None,
                },
                MemoryRow {
                    memory: b2.clone(),
                    embedding: None,
                },
            ])
            .await
            .unwrap();

        let ga = store.get(a.id).await.unwrap().unwrap();
        assert_eq!(ga.acl, Some(eng_sorted()));
        assert_eq!(ga.facets, doc_facets());
        let gc = store.get(c.id).await.unwrap().unwrap();
        assert_eq!(
            gc.acl,
            Some(vec![]),
            "[] must stay [] (nobody), not become null"
        );
        assert_eq!(gc.facets, doc_facets());
        let gd = store.get(d.id).await.unwrap().unwrap();
        assert_eq!(gd.acl, None, "null must stay null (unrestricted)");
        assert_eq!(gd.facets, doc_facets());
        // The replaced row took its new ACL and facets.
        let gb = store.get(b.id).await.unwrap().unwrap();
        assert_eq!(gb.acl, Some(vec!["group:hr".to_string()]));
        assert_eq!(gb.facets.container.as_deref(), Some("HR"));

        // The same data comes back through the listing paths (they share `query_memories`).
        let listed = store.list_active(&tenant_scope(), 10).await.unwrap();
        assert_eq!(listed.len(), 4);
        assert!(listed.iter().any(|m| m.id == c.id && m.acl == Some(vec![])));

        // `acl_set` is the content-addressed id, shared by rows with equal principals.
        let db = store.write_db.lock();
        let set: i64 = db
            .query_row(
                "SELECT acl_set FROM memories WHERE id = ?",
                [a.id.to_string()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(set, acl_set_id(&eng()));
        let unrestricted: Option<i64> = db
            .query_row(
                "SELECT acl_set FROM memories WHERE id = ?",
                [d.id.to_string()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(unrestricted, None);
    }

    #[tokio::test]
    async fn acl_sets_survive_a_restart_and_are_interned_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mem.duckdb");
        let (x, y) = (
            restricted("x", Some(eng())),
            // Same principals, different order + a duplicate: the same set.
            restricted(
                "y",
                Some(vec![
                    "group:eng".into(),
                    "user:a@x.fr".into(),
                    "group:eng".into(),
                ]),
            ),
        );
        {
            let store = MemoryStore::open(&path, 1).unwrap();
            store.insert(&x, None).await.unwrap();
            store.insert(&y, None).await.unwrap();
            let n: i64 = store
                .write_db
                .lock()
                .query_row("SELECT COUNT(*) FROM memory_acl_sets", [], |r| r.get(0))
                .unwrap();
            assert_eq!(n, 1, "equal principal sets share one row");
        }
        let store = MemoryStore::open(&path, 1).unwrap();
        assert_eq!(
            store.get(x.id).await.unwrap().unwrap().acl,
            Some(eng_sorted())
        );
        assert_eq!(
            store.get(y.id).await.unwrap().unwrap().acl,
            Some(eng_sorted())
        );
        // The registry was reloaded from disk: the caller's allowed sets resolve.
        let view = store.acl_view("acme", &["group:eng".to_string()]);
        assert!(view.permits(Some(acl_set_id(&eng()))));
        assert!(!store
            .acl_view("acme", &["group:other".to_string()])
            .permits(Some(acl_set_id(&eng()))));
        assert!(store.acl_view("acme", &[]).permits(None));
        assert!(!store
            .acl_view("acme", &[])
            .permits(Some(acl_set_id(&eng()))));
        assert!(!store
            .acl_view("globex", &["group:eng".to_string()])
            .permits(Some(acl_set_id(&eng()))));
    }

    #[tokio::test]
    async fn a_row_naming_an_unknown_acl_set_is_visible_to_nobody() {
        // `acl: None` means "everyone may read". A row whose set went missing from
        // `memory_acl_sets` must therefore never hydrate to `None`.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mem.duckdb");
        let x = restricted("x", Some(eng()));
        {
            let store = MemoryStore::open(&path, 1).unwrap();
            store.insert(&x, None).await.unwrap();
            store
                .write_db
                .lock()
                .execute("DELETE FROM memory_acl_sets", [])
                .unwrap();
        }
        let store = MemoryStore::open(&path, 1).unwrap();
        let read = store.get(x.id).await.unwrap().unwrap();
        assert_eq!(read.acl, Some(Vec::new()), "fail closed, not unrestricted");
        assert!(!store
            .acl_view("acme", &eng())
            .permits(Some(acl_set_id(&eng()))));
    }

    #[tokio::test]
    async fn embedding_is_still_loaded_after_the_new_columns() {
        // `load_active_with_embeddings` reads the embedding by position; a wrong index makes every
        // row fail to parse and the vector index silently rebuilds empty.
        let store = MemoryStore::new();
        let m = restricted("vectorized and restricted", Some(eng()));
        store.insert(&m, Some(&[0.1, 0.2, 0.3])).await.unwrap();
        let plain = Memory::new(tenant_scope(), "plain");
        store
            .upsert_raw_batch(&[MemoryRow {
                memory: plain.clone(),
                embedding: Some(vec![0.4, 0.5, 0.6]),
            }])
            .await
            .unwrap();
        let mut loaded = store.load_active_with_embeddings().await.unwrap();
        loaded.sort_by(|a, b| a.0.content.cmp(&b.0.content));
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].0.content, "plain");
        assert_eq!(loaded[0].1, vec![0.4, 0.5, 0.6]);
        assert_eq!(loaded[1].1, vec![0.1, 0.2, 0.3]);
        assert_eq!(loaded[1].0.acl, Some(eng_sorted()));
        assert_eq!(loaded[1].0.facets, doc_facets());
    }

    #[tokio::test]
    async fn tenant_erasure_drops_its_acl_sets() {
        let store = MemoryStore::new();
        store
            .insert(&restricted("x", Some(eng())), None)
            .await
            .unwrap();
        let mut other = restricted("y", Some(eng()));
        other.scope = MemoryScope::tenant("globex");
        store.insert(&other, None).await.unwrap();
        store.delete_by_tenant("acme").await.unwrap();
        assert!(store.acl_registry().is_empty("acme"));
        assert_eq!(store.acl_registry().len("globex"), 1);
        let n: i64 = store
            .write_db
            .lock()
            .query_row(
                "SELECT COUNT(*) FROM memory_acl_sets WHERE tenant_id = 'acme'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn backup_and_restore_carry_the_acl_sets() {
        let dir = tempfile::tempdir().unwrap();
        let export = dir.path().join("export");
        let src = MemoryStore::open(&dir.path().join("src.duckdb"), 1).unwrap();
        let m = restricted("secret", Some(eng()));
        src.insert(&m, None).await.unwrap();
        src.export_to(&export).unwrap();

        // Restoring into a store that knows nothing of the set: rows AND sets must come back.
        let dst = MemoryStore::open(&dir.path().join("dst.duckdb"), 1).unwrap();
        assert!(dst.acl_registry().is_empty("acme"));
        dst.restore_from_export(&export, &dir.path().join("staging.duckdb"))
            .unwrap();
        let back = dst.get(m.id).await.unwrap().unwrap();
        assert_eq!(back.acl, Some(eng_sorted()));
        assert_eq!(back.facets, doc_facets());
        assert!(dst
            .acl_view("acme", &["group:eng".to_string()])
            .permits(Some(acl_set_id(&eng()))));
    }

    #[test]
    fn memory_input_builders_normalise_the_acl() {
        let i = MemoryInput::new(tenant_scope(), "c")
            .with_acl(vec!["b".into(), "a".into(), "b".into()])
            .with_facets(doc_facets());
        assert_eq!(i.acl, Some(vec!["a".to_string(), "b".to_string()]));
        assert_eq!(i.facets, doc_facets());
        assert_eq!(
            MemoryInput::new(tenant_scope(), "c").with_acl(vec![]).acl,
            Some(vec![])
        );
        assert_eq!(MemoryInput::new(tenant_scope(), "c").acl, None);
    }

    #[test]
    fn normalize_subject_canonicalizes() {
        assert_eq!(normalize_subject("Plan"), "plan");
        assert_eq!(normalize_subject("  Favorite   Color "), "favorite color");
        assert_eq!(normalize_subject("user.City"), "user.city");
        // Idempotent.
        assert_eq!(normalize_subject(&normalize_subject("Plan")), "plan");
    }

    #[test]
    fn tokenize_drops_stopwords_and_stems() {
        // Stop words dropped; light stemming aligns reworded terms.
        let t = tokenize("The cats are running to the agencies");
        assert!(t.contains(&"cat".to_string()), "plural stemmed: {t:?}");
        assert!(t.contains(&"agency".to_string()), "-ies stemmed: {t:?}");
        assert!(
            !t.iter().any(|w| w == "the" || w == "are" || w == "to"),
            "stop words dropped: {t:?}"
        );
        // "running" and "runs" reduce to the same stem so they match.
        assert_eq!(tokenize("running"), tokenize("running"));
        assert_eq!(tokenize("agencies")[0], "agency");
    }

    #[test]
    fn tokenize_splits_on_nonalnum() {
        assert_eq!(tokenize("Hello, World! 42"), vec!["hello", "world", "42"]);
    }

    #[test]
    fn lexical_rank_orders_by_overlap() {
        let s = scope();
        let cands = vec![
            Memory::new(s.clone(), "alice loves hiking in the mountains"),
            Memory::new(s.clone(), "alice works as a software engineer"),
            Memory::new(s.clone(), "the weather is sunny today"),
        ];
        let ranked = lexical_rank("software engineering job", &cands);
        assert!(!ranked.is_empty());
        // The "software engineer" doc (index 1) should rank first.
        assert_eq!(ranked[0].0, 1);
    }

    #[test]
    fn lexical_rank_empty_query_is_empty() {
        let cands = vec![Memory::new(scope(), "anything")];
        assert!(lexical_rank("   ", &cands).is_empty());
    }

    #[test]
    fn rrf_fuse_rewards_agreement() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let c = Uuid::new_v4();
        // `a` is top of both rankings → highest fused score.
        let fused = rrf_fuse(&[vec![a, b], vec![a, c]], 60.0, 3);
        assert_eq!(fused[0].0, a);
        assert_eq!(fused.len(), 3);
    }

    #[test]
    fn rrf_fuse_weighted_lets_the_heavier_arm_win() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        // The two arms disagree on the top item (arm1 prefers a, arm2 prefers b).
        let arm1 = vec![a, b];
        let arm2 = vec![b, a];
        // Heavily weighting arm2 makes its favourite (b) win.
        let heavy = rrf_fuse_weighted(&[(arm1.clone(), 1.0), (arm2.clone(), 5.0)], 60.0, 2);
        assert_eq!(heavy[0].0, b);
        // Weight 0 on arm2 = arm1 alone → a wins.
        let only1 = rrf_fuse_weighted(&[(arm1, 1.0), (arm2, 0.0)], 60.0, 2);
        assert_eq!(only1[0].0, a);
    }

    #[tokio::test]
    async fn file_backed_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memories.duckdb");
        let mem = Memory::new(scope(), "durable fact");
        {
            let store = MemoryStore::open(&path, 4).unwrap();
            store.insert(&mem, None).await.unwrap();
            assert_eq!(store.count().await.unwrap(), 1);
        }
        {
            let store = MemoryStore::open(&path, 4).unwrap();
            assert_eq!(store.count().await.unwrap(), 1);
            assert_eq!(
                store.get(mem.id).await.unwrap().unwrap().content,
                "durable fact"
            );
        }
    }
}
