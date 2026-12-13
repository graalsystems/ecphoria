//! Semantic memory store — HNSW vector index with metadata.

use dashmap::DashMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use uuid::Uuid;

use super::acl::{AclView, SearchFilter};
use crate::config::VectorScalar;

/// What the vector predicate needs to decide about an entry **without a DuckDB round trip**: the
/// ACL set id and the interned facets that [`SearchFilter`] can constrain.
///
/// Strings are `Arc<str>` interned per [`ScopedVectorIndex`] (a corpus has a handful of distinct
/// projects / sources / containers / languages, and ten-odd sections share each document path),
/// so an entry costs pointers, not copies.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntryAttrs {
    /// `memories.acl_set`: `None` = unrestricted.
    pub acl_set: Option<i64>,
    pub project: Option<Arc<str>>,
    pub source: Option<Arc<str>>,
    pub container: Option<Arc<str>>,
    pub lang: Option<Arc<str>>,
    /// `doc_modified` as microseconds since the epoch.
    pub modified_micros: Option<i64>,
    /// Document path: the subject before the first `#`.
    pub path: Option<Arc<str>>,
}

impl EntryAttrs {
    /// Attributes of a memory (its hydrated `acl` is turned back into the content-addressed id).
    pub fn from_memory(m: &super::cognition::Memory) -> Self {
        Self {
            acl_set: m.acl.as_ref().map(|a| super::acl::acl_set_id(a)),
            project: m.project.as_deref().map(Arc::from),
            source: m.facets.source.as_deref().map(Arc::from),
            container: m.facets.container.as_deref().map(Arc::from),
            lang: m.facets.lang.as_deref().map(Arc::from),
            modified_micros: m.facets.modified_at.map(|t| t.timestamp_micros()),
            path: m
                .subject
                .as_deref()
                .map(|s| Arc::from(s.split('#').next().unwrap_or(s))),
        }
    }

    fn interned(self, interner: &Interner) -> Self {
        Self {
            acl_set: self.acl_set,
            project: self.project.map(|s| interner.intern(&s)),
            source: self.source.map(|s| interner.intern(&s)),
            container: self.container.map(|s| interner.intern(&s)),
            lang: self.lang.map(|s| interner.intern(&s)),
            modified_micros: self.modified_micros,
            path: self.path.map(|s| interner.intern(&s)),
        }
    }
}

/// A tiny string interner (`Arc<str>` de-duplication).
#[derive(Debug, Default)]
struct Interner {
    pool: DashMap<Arc<str>, ()>,
}

impl Interner {
    fn intern(&self, s: &str) -> Arc<str> {
        if let Some(e) = self.pool.get(s) {
            return e.key().clone();
        }
        let a: Arc<str> = Arc::from(s);
        self.pool.insert(a.clone(), ());
        a
    }
}

/// The predicate of a filtered k-NN: an ACL view plus facet/project constraints.
#[derive(Debug, Clone, Copy)]
pub struct VectorFilter<'a> {
    pub view: &'a AclView,
    pub filter: &'a SearchFilter,
}

impl<'a> VectorFilter<'a> {
    pub fn new(view: &'a AclView, filter: &'a SearchFilter) -> Self {
        Self { view, filter }
    }

    /// No constraint at all: the plain (unfiltered) search is exact for this.
    pub fn is_trivial(&self) -> bool {
        self.view.is_bypass() && self.filter.is_empty()
    }

    /// Does an entry with these attributes pass? Same semantics as
    /// [`SearchFilter::matches_facets`] (a constraint on an absent facet fails).
    pub fn matches(&self, a: &EntryAttrs) -> bool {
        if !self.view.permits(a.acl_set) {
            return false;
        }
        let f = self.filter;
        if let Some(p) = &f.project {
            if a.project.as_deref() != Some(p.as_str()) {
                return false;
            }
        }
        let one_of = |wanted: &[String], have: &Option<Arc<str>>| {
            wanted.is_empty()
                || have
                    .as_deref()
                    .is_some_and(|h| wanted.iter().any(|w| w == h))
        };
        if !one_of(&f.sources, &a.source)
            || !one_of(&f.containers, &a.container)
            || !one_of(&f.langs, &a.lang)
        {
            return false;
        }
        if let Some(after) = f.modified_after {
            if !a
                .modified_micros
                .is_some_and(|m| m >= after.timestamp_micros())
            {
                return false;
            }
        }
        if let Some(before) = f.modified_before {
            if !a
                .modified_micros
                .is_some_and(|m| m < before.timestamp_micros())
            {
                return false;
            }
        }
        if let Some(prefix) = &f.path_prefix {
            if !a
                .path
                .as_deref()
                .is_some_and(|p| p.starts_with(prefix.as_str()))
            {
                return false;
            }
        }
        true
    }
}

/// A semantic memory entry with vector embedding and metadata (used for upsert).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticEntry {
    pub id: Uuid,
    pub content: String,
    pub embedding: Vec<f32>,
    pub metadata: serde_json::Value,
}

/// Lightweight metadata stored in the DashMap (no embedding vector).
///
/// This avoids duplicating the embedding between USearch and DashMap,
/// halving memory usage per entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntryMetadata {
    pub id: Uuid,
    pub content: String,
    pub metadata: serde_json::Value,
}

/// Search result with similarity score.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResult {
    pub entry: EntryMetadata,
    pub score: f32,
}

/// Graph parameters shared by every index (they are not stored in a saved file's header, so a
/// saved index is only trusted when these are the ones it was built with: see `vector_persist`).
pub(super) const HNSW_CONNECTIVITY: usize = 16;

pub(super) fn index_options(dimension: usize, scalar: VectorScalar) -> usearch::ffi::IndexOptions {
    usearch::ffi::IndexOptions {
        dimensions: dimension,
        metric: usearch::ffi::MetricKind::Cos,
        quantization: scalar_kind(scalar),
        connectivity: HNSW_CONNECTIVITY,
        expansion_add: 128,
        expansion_search: 64,
        multi: false,
    }
}

pub(super) fn scalar_kind(scalar: VectorScalar) -> usearch::ffi::ScalarKind {
    match scalar {
        VectorScalar::F32 => usearch::ffi::ScalarKind::F32,
        VectorScalar::F16 => usearch::ffi::ScalarKind::F16,
        VectorScalar::I8 => usearch::ffi::ScalarKind::I8,
    }
}

/// Default of `memory.vector.exact_scan_below`.
pub const DEFAULT_EXACT_SCAN_BELOW: usize = 5_000;

/// Settings and counters shared by a [`ScopedVectorIndex`] and every partition it creates.
#[derive(Debug)]
pub(super) struct SearchTuning {
    /// A filtered search whose visible set is bounded by at most this many entries is answered by
    /// an exact scan of those entries instead of the filtered graph walk. 0 disables it.
    pub(super) exact_scan_below: AtomicUsize,
    /// Filtered searches answered by the exact scan.
    pub(super) exact_searches: AtomicU64,
    /// Searches answered by the HNSW graph (filtered or not).
    pub(super) graph_searches: AtomicU64,
}

impl Default for SearchTuning {
    fn default() -> Self {
        Self {
            exact_scan_below: AtomicUsize::new(DEFAULT_EXACT_SCAN_BELOW),
            exact_searches: AtomicU64::new(0),
            graph_searches: AtomicU64::new(0),
        }
    }
}

/// Keys of a partition grouped by the attributes that bound what a reader can see: the ACL set
/// (`None` = unrestricted) and the container. Maintained next to `attrs` (never saved: boot
/// re-derives the attributes from the rows, and every attribute write goes through
/// [`SemanticStore::put_attrs`]), so the size of a few lists is a cheap upper bound of the entries
/// a [`VectorFilter`] can accept.
///
/// An entry with no container is in no container list: no search could use that slot (a container
/// constraint on an absent facet fails), and for a corpus without containers it would hold every key.
#[derive(Debug, Default)]
pub(super) struct Membership {
    by_acl: HashMap<Option<i64>, HashSet<u64>>,
    by_container: HashMap<Arc<str>, HashSet<u64>>,
}

impl Membership {
    fn add(&mut self, key: u64, acl: Option<i64>, container: Option<&Arc<str>>) {
        self.by_acl.entry(acl).or_default().insert(key);
        if let Some(c) = container {
            self.by_container.entry(c.clone()).or_default().insert(key);
        }
    }

    fn remove(&mut self, key: u64, acl: Option<i64>, container: Option<&Arc<str>>) {
        if let Some(set) = self.by_acl.get_mut(&acl) {
            set.remove(&key);
            if set.is_empty() {
                self.by_acl.remove(&acl);
            }
        }
        if let Some(c) = container {
            if let Some(set) = self.by_container.get_mut(&**c) {
                set.remove(&key);
                if set.is_empty() {
                    self.by_container.remove(&**c);
                }
            }
        }
    }

    fn clear(&mut self) {
        self.by_acl.clear();
        self.by_container.clear();
    }

    fn acl_bound(&self, view: &AclView) -> Option<usize> {
        match view {
            AclView::Bypass => None,
            AclView::Allowed(sets) => Some(
                self.by_acl.get(&None).map_or(0, HashSet::len)
                    + sets
                        .iter()
                        .map(|s| self.by_acl.get(&Some(*s)).map_or(0, HashSet::len))
                        .sum::<usize>(),
            ),
        }
    }

    fn container_bound(&self, containers: &[String]) -> Option<usize> {
        if containers.is_empty() {
            return None;
        }
        Some(
            containers
                .iter()
                .map(|c| self.by_container.get(c.as_str()).map_or(0, HashSet::len))
                .sum(),
        )
    }

    /// Upper bound of the entries `vf` can accept (`None`: no applicable list, no bound).
    fn bound(&self, vf: &VectorFilter<'_>) -> Option<usize> {
        match (
            self.acl_bound(vf.view),
            self.container_bound(&vf.filter.containers),
        ) {
            (Some(a), Some(c)) => Some(a.min(c)),
            (a, c) => a.or(c),
        }
    }

    /// The keys of the smaller applicable list(s): a superset of what `vf` accepts.
    fn candidates(&self, vf: &VectorFilter<'_>) -> Vec<u64> {
        let from_acl = |sets: &HashSet<i64>| {
            let mut keys: Vec<u64> = self
                .by_acl
                .get(&None)
                .map(|s| s.iter().copied().collect())
                .unwrap_or_default();
            for id in sets {
                if let Some(s) = self.by_acl.get(&Some(*id)) {
                    keys.extend(s.iter().copied());
                }
            }
            keys
        };
        let from_containers = |containers: &[String]| {
            let mut keys = Vec::new();
            for c in containers {
                if let Some(s) = self.by_container.get(c.as_str()) {
                    keys.extend(s.iter().copied());
                }
            }
            keys
        };
        let acl = match vf.view {
            AclView::Allowed(sets) => Some(sets),
            AclView::Bypass => None,
        };
        let by_container = self.container_bound(&vf.filter.containers);
        match (acl, by_container) {
            (Some(sets), Some(c)) => {
                if self.acl_bound(vf.view).unwrap_or(usize::MAX) <= c {
                    from_acl(sets)
                } else {
                    from_containers(&vf.filter.containers)
                }
            }
            (Some(sets), None) => from_acl(sets),
            (None, Some(_)) => from_containers(&vf.filter.containers),
            (None, None) => Vec::new(),
        }
    }
}

/// Vector storage backed by USearch HNSW index.
pub struct SemanticStore {
    pub(super) index: Mutex<usearch::Index>,
    /// Maps USearch u64 key → EntryMetadata (no embedding — stored only in USearch)
    pub(super) entries: DashMap<u64, EntryMetadata>,
    /// Maps UUID → USearch u64 key
    pub(super) uuid_to_key: DashMap<Uuid, u64>,
    /// Filter attributes per key (ACL set + facets), consulted by the filtered k-NN predicate.
    /// Written **before** the vector is added to the HNSW graph, so a concurrent search can never
    /// reach a key whose attributes are not yet known (it would otherwise read as unrestricted).
    pub(super) attrs: DashMap<u64, EntryAttrs>,
    /// Keys by ACL set and by container, kept in step with `attrs` (see [`Membership`]). Lock
    /// order: never take `index` while holding it.
    pub(super) members: Mutex<Membership>,
    /// Exact-scan threshold and path counters (shared with the owning [`ScopedVectorIndex`]).
    pub(super) tuning: Arc<SearchTuning>,
    /// Auto-incrementing key counter
    pub(super) next_key: AtomicU64,
    pub(super) dimension: usize,
    pub(super) scalar: VectorScalar,
}

impl std::fmt::Debug for SemanticStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SemanticStore")
            .field("dimension", &self.dimension)
            .field("size", &self.entries.len())
            .finish()
    }
}

impl SemanticStore {
    /// Create a new semantic store with the given vector dimension.
    pub fn with_dimension(dimension: usize) -> crate::Result<Self> {
        Self::with_options(dimension, VectorScalar::F32)
    }

    /// Create a store with the given dimension and stored scalar kind.
    pub fn with_options(dimension: usize, scalar: VectorScalar) -> crate::Result<Self> {
        Self::with_tuning(dimension, scalar, Arc::default())
    }

    pub(super) fn with_tuning(
        dimension: usize,
        scalar: VectorScalar,
        tuning: Arc<SearchTuning>,
    ) -> crate::Result<Self> {
        let options = index_options(dimension, scalar);

        let index = usearch::Index::new(&options)
            .map_err(|e| crate::Error::Storage(format!("failed to create index: {e}")))?;

        index
            .reserve(1024)
            .map_err(|e| crate::Error::Storage(format!("failed to reserve: {e}")))?;

        Ok(Self {
            index: Mutex::new(index),
            entries: DashMap::new(),
            uuid_to_key: DashMap::new(),
            attrs: DashMap::new(),
            members: Mutex::new(Membership::default()),
            tuning,
            next_key: AtomicU64::new(1),
            dimension,
            scalar,
        })
    }

    /// Record the attributes of `key` and move it between the membership lists accordingly.
    fn put_attrs(&self, key: u64, attrs: EntryAttrs) {
        let (acl, container) = (attrs.acl_set, attrs.container.clone());
        let mut members = self.members.lock();
        if let Some(old) = self.attrs.insert(key, attrs) {
            members.remove(key, old.acl_set, old.container.as_ref());
        }
        members.add(key, acl, container.as_ref());
    }

    /// Forget the attributes of `key` and drop it from the membership lists.
    fn drop_attrs(&self, key: u64) {
        let mut members = self.members.lock();
        if let Some((_, old)) = self.attrs.remove(&key) {
            members.remove(key, old.acl_set, old.container.as_ref());
        }
    }

    /// The scalar kind vectors are stored as.
    pub fn scalar(&self) -> VectorScalar {
        self.scalar
    }

    /// Create a new semantic store with default dimension (768).
    pub fn new() -> Self {
        Self::with_dimension(768).expect("failed to create semantic store")
    }

    /// Number of entries in the index.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the index is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Return up to `limit` entries (for SQL-based listing, no vector query needed).
    pub async fn search_all(&self, limit: usize) -> crate::Result<Vec<EntryMetadata>> {
        let mut results = Vec::with_capacity(limit.min(self.entries.len()));
        for entry in self.entries.iter() {
            if results.len() >= limit {
                break;
            }
            results.push(entry.value().clone());
        }
        Ok(results)
    }

    /// The vector dimension.
    pub fn dimension(&self) -> usize {
        self.dimension
    }

    /// Upsert an entry into the semantic store.
    pub async fn upsert(&self, entry: &SemanticEntry) -> crate::Result<()> {
        self.upsert_with_attrs(entry, EntryAttrs::default()).await
    }

    /// Upsert an entry together with the attributes the filtered search needs.
    pub async fn upsert_with_attrs(
        &self,
        entry: &SemanticEntry,
        attrs: EntryAttrs,
    ) -> crate::Result<()> {
        self.upsert_inner(entry, attrs).await.map(|_| ())
    }

    /// Whether `new` differs from the vector stored under `key` by more than the stored scalar
    /// kind's own rounding (an unreadable stored vector counts as different).
    fn vector_differs(&self, key: u64, new: &[f32]) -> bool {
        let mut old = vec![0.0_f32; self.dimension];
        let index = self.index.lock();
        match index.get(key, &mut old) {
            Ok(n) if n > 0 => {}
            _ => return true,
        }
        drop(index);
        let dot: f32 = old.iter().zip(new).map(|(a, b)| a * b).sum();
        let na: f32 = old.iter().map(|a| a * a).sum::<f32>().sqrt();
        let nb: f32 = new.iter().map(|b| b * b).sum::<f32>().sqrt();
        if na == 0.0 || nb == 0.0 {
            return na != nb;
        }
        let tolerance = match self.scalar {
            VectorScalar::F32 => 1e-6,
            VectorScalar::F16 => 1e-4,
            VectorScalar::I8 => 2e-3,
        };
        1.0 - dot / (na * nb) > tolerance
    }

    /// [`Self::upsert_with_attrs`]; returns whether it **replaced the stored vector of an id with
    /// a different one** (a re-embedding, a changed text): what a saved copy of the graph cannot
    /// know about.
    pub(super) async fn upsert_inner(
        &self,
        entry: &SemanticEntry,
        attrs: EntryAttrs,
    ) -> crate::Result<bool> {
        if entry.embedding.len() != self.dimension {
            return Err(crate::Error::Storage(format!(
                "embedding dimension mismatch: expected {}, got {}",
                self.dimension,
                entry.embedding.len()
            )));
        }

        // Remove old entry if exists
        let mut replaced = false;
        let previous = self.uuid_to_key.get(&entry.id).map(|k| *k.value());
        if let Some(old_key) = previous {
            replaced = self.vector_differs(old_key, &entry.embedding);
        }
        if let Some((_, old_key)) = self.uuid_to_key.remove(&entry.id) {
            let index = self.index.lock();
            let _ = index.remove(old_key);
            self.entries.remove(&old_key);
            self.drop_attrs(old_key);
        }

        // Assign new key
        let key = self.next_key.fetch_add(1, Ordering::Relaxed);

        // Attributes and metadata first: once the vector is in the graph a concurrent filtered
        // search may reach this key, and a missing attribute row must not read as "unrestricted".
        self.put_attrs(key, attrs);
        self.entries.insert(
            key,
            EntryMetadata {
                id: entry.id,
                content: entry.content.clone(),
                metadata: entry.metadata.clone(),
            },
        );

        // Add to USearch index. The key map is filled under the same lock, so a snapshot taken
        // under it (see `vector_persist`) never sees a vector without its id.
        let added = {
            let index = self.index.lock();
            // Ensure capacity
            let reserve = if index.size() >= index.capacity() {
                index
                    .reserve(index.capacity() * 2 + 1024)
                    .map_err(|e| crate::Error::Storage(format!("reserve failed: {e}")))
            } else {
                Ok(())
            };
            reserve
                .and_then(|()| {
                    index
                        .add(key, &entry.embedding)
                        .map_err(|e| crate::Error::Storage(format!("add to index failed: {e}")))
                })
                .map(|()| {
                    self.uuid_to_key.insert(entry.id, key);
                })
        };
        if let Err(e) = added {
            self.drop_attrs(key);
            self.entries.remove(&key);
            return Err(e);
        }

        Ok(replaced)
    }

    /// Replace the filter attributes of an entry in place (an ACL or facet change that does not
    /// touch the vector). Returns whether the entry exists.
    pub fn set_attrs(&self, id: Uuid, attrs: EntryAttrs) -> bool {
        match self.uuid_to_key.get(&id) {
            Some(k) => {
                self.put_attrs(*k.value(), attrs);
                true
            }
            None => false,
        }
    }

    /// Search for the k nearest neighbors to the given vector.
    pub async fn search(&self, vector: &[f32], k: usize) -> crate::Result<Vec<SearchResult>> {
        if k == 0 || self.entries.is_empty() {
            return Ok(vec![]);
        }

        if vector.len() != self.dimension {
            return Err(crate::Error::Query(format!(
                "query dimension mismatch: expected {}, got {}",
                self.dimension,
                vector.len()
            )));
        }

        let matches = {
            let index = self.index.lock();
            index
                .search(vector, k)
                .map_err(|e| crate::Error::Query(format!("search failed: {e}")))?
        };

        let mut results = Vec::with_capacity(matches.keys.len());
        for (key, distance) in matches.keys.iter().zip(matches.distances.iter()) {
            if let Some(entry) = self.entries.get(key) {
                // USearch returns distance — convert to similarity score
                // For cosine: similarity = 1 - distance
                let score = 1.0 - distance;
                results.push(SearchResult {
                    entry: entry.value().clone(),
                    score,
                });
            }
        }

        Ok(results)
    }

    /// k-NN restricted by a [`VectorFilter`], **inside** the HNSW traversal.
    ///
    /// Uses usearch's `filtered_search`: the predicate runs on every candidate the graph walk
    /// visits and only accepted ones count toward `k`, so `k` permitted neighbours come back even
    /// when 1 % of the index is permitted — a post-filter over a fixed top-k loses them.
    /// A key whose attributes are unknown is rejected (fail closed).
    ///
    /// When the filter bounds the visible entries by at most `exact_scan_below` (the ACL sets the
    /// caller holds, or the containers it names, see [`Membership`]), those few vectors are read
    /// back and ranked exactly instead: the filtered graph walk is slowest precisely when almost
    /// nothing is visible. Scores are the same cosine similarity (`1 - distance`) either way.
    pub async fn search_with_filter(
        &self,
        vector: &[f32],
        k: usize,
        vf: &VectorFilter<'_>,
    ) -> crate::Result<Vec<SearchResult>> {
        if vf.is_trivial() {
            self.count_path("graph");
            return self.search(vector, k).await;
        }
        if k == 0 || self.entries.is_empty() {
            return Ok(vec![]);
        }
        if vector.len() != self.dimension {
            return Err(crate::Error::Query(format!(
                "query dimension mismatch: expected {}, got {}",
                self.dimension,
                vector.len()
            )));
        }
        let threshold = self.tuning.exact_scan_below.load(Ordering::Relaxed);
        if threshold > 0 {
            let planned = {
                let members = self.members.lock();
                members
                    .bound(vf)
                    .filter(|b| *b <= threshold)
                    .map(|_| members.candidates(vf))
            };
            if let Some(candidates) = planned {
                self.count_path("exact");
                return Ok(self.exact_scan(vector, k, vf, candidates));
            }
        }
        self.count_path("graph");
        let matches = {
            let index = self.index.lock();
            index
                .filtered_search(vector, k, |key| {
                    self.attrs.get(&key).is_some_and(|a| vf.matches(a.value()))
                })
                .map_err(|e| crate::Error::Query(format!("filtered search failed: {e}")))?
        };
        let mut results = Vec::with_capacity(matches.keys.len());
        for (key, distance) in matches.keys.iter().zip(matches.distances.iter()) {
            if let Some(entry) = self.entries.get(key) {
                results.push(SearchResult {
                    entry: entry.value().clone(),
                    score: 1.0 - distance,
                });
            }
        }
        Ok(results)
    }

    fn count_path(&self, path: &'static str) {
        let counter = if path == "exact" {
            &self.tuning.exact_searches
        } else {
            &self.tuning.graph_searches
        };
        counter.fetch_add(1, Ordering::Relaxed);
        metrics::counter!("ecphoria_vector_filtered_searches_total", "path" => path).increment(1);
    }

    /// Rank `candidates` (keys of the smaller membership list) exactly: keep those the filter
    /// accepts (no attribute row = not visible, as in the graph walk), read each stored vector
    /// back, score by cosine similarity and return the best `k`. The index lock is taken once.
    fn exact_scan(
        &self,
        vector: &[f32],
        k: usize,
        vf: &VectorFilter<'_>,
        candidates: Vec<u64>,
    ) -> Vec<SearchResult> {
        let qn = vector.iter().map(|x| x * x).sum::<f32>().sqrt();
        let mut buf = vec![0.0_f32; self.dimension];
        let mut scored: Vec<(u64, f32)> = Vec::with_capacity(candidates.len());
        {
            let index = self.index.lock();
            for key in candidates {
                if !self.attrs.get(&key).is_some_and(|a| vf.matches(a.value())) {
                    continue;
                }
                // Not in the graph (yet, or any more): nothing to rank.
                if !matches!(index.get(key, &mut buf), Ok(n) if n > 0) {
                    continue;
                }
                let dot: f32 = buf.iter().zip(vector).map(|(a, b)| a * b).sum();
                let vn = buf.iter().map(|x| x * x).sum::<f32>().sqrt();
                let sim = if qn == 0.0 || vn == 0.0 {
                    0.0
                } else {
                    dot / (qn * vn)
                };
                scored.push((key, sim));
            }
        }
        scored.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        scored.truncate(k);
        scored
            .into_iter()
            .filter_map(|(key, score)| {
                self.entries.get(&key).map(|e| SearchResult {
                    entry: e.value().clone(),
                    score,
                })
            })
            .collect()
    }

    /// Search with metadata filters (post-filter approach).
    ///
    /// Fetches k * oversample_factor candidates from the index, then filters by
    /// the provided predicate, returning at most k results.
    pub async fn search_filtered<F>(
        &self,
        vector: &[f32],
        k: usize,
        filter: F,
    ) -> crate::Result<Vec<SearchResult>>
    where
        F: Fn(&EntryMetadata) -> bool,
    {
        if k == 0 || self.entries.is_empty() {
            return Ok(vec![]);
        }

        if vector.len() != self.dimension {
            return Err(crate::Error::Query(format!(
                "query dimension mismatch: expected {}, got {}",
                self.dimension,
                vector.len()
            )));
        }

        // Oversample to compensate for filtered-out results
        let oversample = (k * 4).min(self.entries.len());

        let matches = {
            let index = self.index.lock();
            index
                .search(vector, oversample)
                .map_err(|e| crate::Error::Query(format!("search failed: {e}")))?
        };

        let mut results = Vec::with_capacity(k);
        for (key, distance) in matches.keys.iter().zip(matches.distances.iter()) {
            if results.len() >= k {
                break;
            }
            if let Some(entry) = self.entries.get(key) {
                if filter(entry.value()) {
                    let score = 1.0 - distance;
                    results.push(SearchResult {
                        entry: entry.value().clone(),
                        score,
                    });
                }
            }
        }

        Ok(results)
    }

    /// Delete an entry by UUID.
    pub async fn delete(&self, id: Uuid) -> crate::Result<()> {
        if let Some((_, key)) = self.uuid_to_key.remove(&id) {
            let index = self.index.lock();
            let _ = index.remove(key);
            self.entries.remove(&key);
            self.drop_attrs(key);
        }
        Ok(())
    }

    /// Delete every vector whose metadata `tenant_id` matches (GDPR tenant erasure). Returns count.
    pub async fn delete_by_tenant(&self, tenant: &str) -> crate::Result<u64> {
        let ids: Vec<Uuid> = self
            .entries
            .iter()
            .filter(|e| {
                e.value().metadata.get("tenant_id").and_then(|v| v.as_str()) == Some(tenant)
            })
            .map(|e| e.value().id)
            .collect();
        let n = ids.len() as u64;
        for id in ids {
            self.delete(id).await?;
        }
        Ok(n)
    }

    /// Save the index and metadata to disk for persistence.
    ///
    /// Saves the USearch index to `{dir}/index.usearch` and metadata to `{dir}/metadata.json`.
    pub fn save(&self, dir: &Path) -> crate::Result<()> {
        std::fs::create_dir_all(dir).map_err(|e| crate::Error::Storage(format!("mkdir: {e}")))?;

        // Save USearch index
        let index_path = dir.join("index.usearch");
        let index_str = index_path.to_string_lossy();
        {
            let index = self.index.lock();
            index
                .save(&index_str)
                .map_err(|e| crate::Error::Storage(format!("save index: {e}")))?;
        }

        // Save metadata (entries + uuid_to_key + next_key + dimension)
        let meta = SerializedMetadata {
            entries: self
                .entries
                .iter()
                .map(|e| (*e.key(), e.value().clone()))
                .collect(),
            uuid_to_key: self
                .uuid_to_key
                .iter()
                .map(|e| (*e.key(), *e.value()))
                .collect(),
            next_key: self.next_key.load(Ordering::Relaxed),
            dimension: self.dimension,
        };
        let meta_path = dir.join("metadata.json");
        let meta_json = serde_json::to_string(&meta)
            .map_err(|e| crate::Error::Storage(format!("serialize metadata: {e}")))?;
        std::fs::write(&meta_path, meta_json)
            .map_err(|e| crate::Error::Storage(format!("write metadata: {e}")))?;

        tracing::info!(entries = self.entries.len(), path = %dir.display(), "semantic store saved");
        Ok(())
    }

    /// Load a previously saved semantic store from disk.
    pub fn load(dir: &Path) -> crate::Result<Self> {
        let meta_path = dir.join("metadata.json");
        let meta_json = std::fs::read_to_string(&meta_path)
            .map_err(|e| crate::Error::Storage(format!("read metadata: {e}")))?;
        let meta: SerializedMetadata = serde_json::from_str(&meta_json)
            .map_err(|e| crate::Error::Storage(format!("parse metadata: {e}")))?;

        let index_path = dir.join("index.usearch");
        let index_str = index_path.to_string_lossy();
        let options = index_options(meta.dimension, VectorScalar::F32);
        let index = usearch::Index::new(&options)
            .map_err(|e| crate::Error::Storage(format!("create index: {e}")))?;
        index
            .load(&index_str)
            .map_err(|e| crate::Error::Storage(format!("load index: {e}")))?;

        let entries = DashMap::new();
        for (k, v) in meta.entries {
            entries.insert(k, v);
        }
        let uuid_to_key = DashMap::new();
        for (k, v) in meta.uuid_to_key {
            uuid_to_key.insert(k, v);
        }

        tracing::info!(entries = entries.len(), path = %dir.display(), "semantic store loaded");
        Ok(Self {
            index: Mutex::new(index),
            entries,
            uuid_to_key,
            attrs: DashMap::new(),
            members: Mutex::new(Membership::default()),
            tuning: Arc::default(),
            next_key: AtomicU64::new(meta.next_key),
            dimension: meta.dimension,
            scalar: VectorScalar::F32,
        })
    }

    /// Reload this store's contents from a saved directory on disk.
    ///
    /// This replaces the current in-memory index and metadata with the
    /// contents from disk, used for Raft snapshot restore.
    pub fn load_from(&self, dir: &Path) -> crate::Result<()> {
        let meta_path = dir.join("metadata.json");
        let meta_json = std::fs::read_to_string(&meta_path)
            .map_err(|e| crate::Error::Storage(format!("read metadata: {e}")))?;
        let meta: SerializedMetadata = serde_json::from_str(&meta_json)
            .map_err(|e| crate::Error::Storage(format!("parse metadata: {e}")))?;

        let index_path = dir.join("index.usearch");
        let index_str = index_path.to_string_lossy();
        let options = index_options(meta.dimension, VectorScalar::F32);
        let new_index = usearch::Index::new(&options)
            .map_err(|e| crate::Error::Storage(format!("create index: {e}")))?;
        new_index
            .load(&index_str)
            .map_err(|e| crate::Error::Storage(format!("load index: {e}")))?;

        // Replace the current index
        {
            let mut index = self.index.lock();
            *index = new_index;
        }

        // Replace metadata
        self.entries.clear();
        for (k, v) in meta.entries {
            self.entries.insert(k, v);
        }
        self.uuid_to_key.clear();
        {
            let mut members = self.members.lock();
            self.attrs.clear();
            members.clear();
        }
        for (k, v) in meta.uuid_to_key {
            self.uuid_to_key.insert(k, v);
        }
        self.next_key.store(meta.next_key, Ordering::Relaxed);

        tracing::info!(entries = self.entries.len(), path = %dir.display(), "semantic store reloaded from snapshot");
        Ok(())
    }
}

/// Serialization format for semantic store metadata.
#[derive(Serialize, Deserialize)]
struct SerializedMetadata {
    entries: Vec<(u64, EntryMetadata)>,
    uuid_to_key: Vec<(Uuid, u64)>,
    next_key: u64,
    dimension: usize,
}

impl Default for SemanticStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Multi-modal vector store: one HNSW index **per modality**, each with its own dimension fixed on
/// first upsert. This lets different modalities (e.g. 768-d text + 512-d CLIP image vectors) coexist
/// — they can't share a single index because HNSW requires a uniform dimension.
#[derive(Debug, Default)]
pub struct MultiModalStore {
    indexes: DashMap<String, std::sync::Arc<SemanticStore>>,
}

impl MultiModalStore {
    pub fn new() -> Self {
        Self {
            indexes: DashMap::new(),
        }
    }

    /// Get (or lazily create, with `dim`) the index for a modality.
    fn index_for(&self, modality: &str, dim: usize) -> std::sync::Arc<SemanticStore> {
        self.indexes
            .entry(modality.to_string())
            .or_insert_with(|| {
                std::sync::Arc::new(
                    SemanticStore::with_dimension(dim).unwrap_or_else(|_| SemanticStore::new()),
                )
            })
            .clone()
    }

    /// Upsert into the modality's index (created with this vector's dimension if new).
    pub async fn upsert(&self, modality: &str, entry: &SemanticEntry) -> crate::Result<()> {
        let idx = self.index_for(modality, entry.embedding.len());
        idx.upsert(entry).await
    }

    /// Search one modality's index. Empty if the modality has no entries yet.
    pub async fn search(
        &self,
        modality: &str,
        vector: &[f32],
        k: usize,
    ) -> crate::Result<Vec<SearchResult>> {
        match self.indexes.get(modality) {
            Some(idx) => idx.search(vector, k).await,
            None => Ok(vec![]),
        }
    }

    /// Search across every modality whose dimension matches the query vector, merged by score.
    pub async fn search_all(&self, vector: &[f32], k: usize) -> crate::Result<Vec<SearchResult>> {
        let stores: Vec<_> = self.indexes.iter().map(|e| e.value().clone()).collect();
        let mut merged = Vec::new();
        for store in stores {
            if store.dimension() == vector.len() {
                if let Ok(hits) = store.search(vector, k).await {
                    merged.extend(hits);
                }
            }
        }
        merged.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        merged.truncate(k);
        Ok(merged)
    }

    /// Known modalities.
    pub fn modalities(&self) -> Vec<String> {
        self.indexes.iter().map(|e| e.key().clone()).collect()
    }
}

/// A vector index **partitioned by an opaque string key** (in Ecphoria: an exact memory scope).
///
/// A single shared HNSW index with *post-filtering* has a recall ceiling: a top-K over the whole
/// index can be entirely filled by other partitions' vectors before the caller's scope filter runs,
/// so the caller's true neighbours are dropped before they're ever seen (the more tenants/users
/// share the index, the worse it gets). Here every partition is an independent HNSW index, so a
/// search only ever traverses vectors that already belong to the caller's partition — no
/// oversample, no starvation. Partitions are created lazily and share one dimension.
pub struct ScopedVectorIndex {
    pub(super) dimension: usize,
    pub(super) scalar: VectorScalar,
    pub(super) partitions: DashMap<Arc<str>, Arc<SemanticStore>>,
    /// id → partition key, so `delete(id)` can route without the caller knowing the scope, and a
    /// re-scoped upsert can evict the stale copy from its old partition. The key is shared with
    /// `partitions` (one allocation per scope, not one per entry).
    pub(super) id_partition: DashMap<Uuid, Arc<str>>,
    /// Shared by every partition's attribute rows.
    interner: Interner,
    /// Writes (upserts, deletes, attribute changes) since the process started: the persistence
    /// loop compares it with the value at the last save to know whether anything changed.
    mutations: AtomicU64,
    /// Times an indexed id had its vector replaced by a different one. A saved copy of the graph
    /// holds the old vector and nothing in the rows says so (a re-embedding leaves `updated_at`
    /// alone), so the engine invalidates the saved file when this moves.
    replaced: AtomicU64,
    /// Exact-scan threshold and search-path counters, shared with every partition.
    tuning: Arc<SearchTuning>,
}

impl std::fmt::Debug for ScopedVectorIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedVectorIndex")
            .field("dimension", &self.dimension)
            .field("scalar", &self.scalar)
            .field("partitions", &self.partitions.len())
            .field("entries", &self.id_partition.len())
            .finish()
    }
}

impl ScopedVectorIndex {
    /// Create an empty partitioned index; every partition is created with `dimension`.
    pub fn with_dimension(dimension: usize) -> Self {
        Self::with_options(dimension, VectorScalar::F32)
    }

    /// [`Self::with_dimension`] with a chosen stored scalar kind.
    pub fn with_options(dimension: usize, scalar: VectorScalar) -> Self {
        Self {
            dimension,
            scalar,
            partitions: DashMap::new(),
            id_partition: DashMap::new(),
            interner: Interner::default(),
            mutations: AtomicU64::new(0),
            replaced: AtomicU64::new(0),
            tuning: Arc::default(),
        }
    }

    /// Set `memory.vector.exact_scan_below` (0 = never scan exactly). Applies to every partition,
    /// existing and future.
    pub fn set_exact_scan_below(&self, n: usize) {
        self.tuning.exact_scan_below.store(n, Ordering::Relaxed);
    }

    pub(super) fn tuning_handle(&self) -> Arc<SearchTuning> {
        self.tuning.clone()
    }

    /// Filtered searches answered by an exact scan of the few entries the caller can see.
    pub fn exact_searches(&self) -> u64 {
        self.tuning.exact_searches.load(Ordering::Relaxed)
    }

    /// Searches answered by walking the HNSW graph.
    pub fn graph_searches(&self) -> u64 {
        self.tuning.graph_searches.load(Ordering::Relaxed)
    }

    /// Upper bound of the entries of partition `key` that `vf` can accept, from the membership
    /// lists (`None`: no list applies, e.g. a bypass view without a container constraint).
    pub fn visible_bound(&self, key: &str, vf: &VectorFilter<'_>) -> Option<usize> {
        let store = self.partitions.get(key).map(|p| p.clone())?;
        let members = store.members.lock();
        members.bound(vf)
    }

    /// Check that every partition's membership lists are exactly what its attribute rows imply.
    pub fn membership_consistent(&self) -> Result<(), String> {
        for p in self.partitions.iter() {
            let store = p.value();
            let mut want = Membership::default();
            for a in store.attrs.iter() {
                want.add(*a.key(), a.value().acl_set, a.value().container.as_ref());
            }
            let have = store.members.lock();
            if have.by_acl != want.by_acl || have.by_container != want.by_container {
                return Err(format!("partition {:?}: membership lists differ", p.key()));
            }
        }
        Ok(())
    }

    /// How many times an indexed id has had its vector replaced by a different one.
    pub fn replaced(&self) -> u64 {
        self.replaced.load(Ordering::Relaxed)
    }

    pub fn dimension(&self) -> usize {
        self.dimension
    }

    pub fn scalar(&self) -> VectorScalar {
        self.scalar
    }

    /// Number of writes applied so far (monotonic; not persisted).
    pub fn mutations(&self) -> u64 {
        self.mutations.load(Ordering::Relaxed)
    }

    pub(super) fn bump(&self) {
        self.mutations.fetch_add(1, Ordering::Relaxed);
    }

    fn partition(&self, key: &str) -> Arc<SemanticStore> {
        if let Some(p) = self.partitions.get(key) {
            return p.clone();
        }
        self.partitions
            .entry(Arc::from(key))
            .or_insert_with(|| {
                Arc::new(
                    SemanticStore::with_tuning(self.dimension, self.scalar, self.tuning.clone())
                        .or_else(|_| {
                            SemanticStore::with_tuning(
                                self.dimension,
                                VectorScalar::F32,
                                self.tuning.clone(),
                            )
                        })
                        .unwrap_or_else(|_| SemanticStore::new()),
                )
            })
            .clone()
    }

    /// Partition key as the shared allocation (the one `partitions` holds).
    pub(super) fn partition_key(&self, key: &str) -> Arc<str> {
        self.partitions
            .get(key)
            .map(|e| e.key().clone())
            .unwrap_or_else(|| Arc::from(key))
    }

    /// Upsert `entry` into partition `key`. If the id previously lived in another partition (its
    /// scope changed), it is removed from the old partition first so it can't be found there.
    pub async fn upsert(&self, key: &str, entry: &SemanticEntry) -> crate::Result<()> {
        self.upsert_with_attrs(key, entry, EntryAttrs::default())
            .await
    }

    /// [`Self::upsert`] carrying the ACL set and facets the filtered search predicate reads.
    pub async fn upsert_with_attrs(
        &self,
        key: &str,
        entry: &SemanticEntry,
        attrs: EntryAttrs,
    ) -> crate::Result<()> {
        let attrs = attrs.interned(&self.interner);
        let prev = self.id_partition.get(&entry.id).map(|p| p.value().clone());
        if let Some(prev) = prev {
            if &*prev != key {
                if let Some(store) = self.partitions.get(&*prev) {
                    let _ = store.delete(entry.id).await;
                }
            }
        }
        let store = self.partition(key);
        if store.upsert_inner(entry, attrs).await? {
            self.replaced.fetch_add(1, Ordering::Relaxed);
        }
        self.id_partition.insert(entry.id, self.partition_key(key));
        self.bump();
        Ok(())
    }

    /// Change an entry's filter attributes without touching its vector (ACL / facet update).
    /// Returns whether the entry is indexed.
    pub fn update_attrs(&self, id: Uuid, attrs: EntryAttrs) -> bool {
        let attrs = attrs.interned(&self.interner);
        let Some(key) = self.id_partition.get(&id).map(|k| k.value().clone()) else {
            return false;
        };
        // Not a `bump`: attributes are never written to a saved index (boot re-derives them from
        // the rows), so changing one makes nothing a save would contain stale.
        self.partitions
            .get(&*key)
            .is_some_and(|store| store.set_attrs(id, attrs))
    }

    /// Drop every entry and partition (a restore that replaces the whole corpus).
    pub fn clear(&self) {
        self.partitions.clear();
        self.id_partition.clear();
        self.bump();
    }

    /// The partition an id lives in, if indexed.
    pub fn partition_of(&self, id: Uuid) -> Option<Arc<str>> {
        self.id_partition.get(&id).map(|p| p.value().clone())
    }

    /// Whether an id is indexed.
    pub fn contains(&self, id: Uuid) -> bool {
        self.id_partition.contains_key(&id)
    }

    /// Ids currently indexed.
    pub fn ids(&self) -> Vec<Uuid> {
        self.id_partition.iter().map(|e| *e.key()).collect()
    }

    /// Filtered k-NN within a partition (see [`SemanticStore::search_with_filter`]).
    pub async fn search_with_filter(
        &self,
        key: &str,
        vector: &[f32],
        k: usize,
        vf: &VectorFilter<'_>,
    ) -> crate::Result<Vec<SearchResult>> {
        match self.partitions.get(key).map(|p| p.clone()) {
            Some(store) => store.search_with_filter(vector, k, vf).await,
            None => Ok(vec![]),
        }
    }

    /// k-NN search within a single partition. Empty when the partition has no entries yet.
    pub async fn search(
        &self,
        key: &str,
        vector: &[f32],
        k: usize,
    ) -> crate::Result<Vec<SearchResult>> {
        match self.partitions.get(key).map(|p| p.clone()) {
            Some(store) => store.search(vector, k).await,
            None => Ok(vec![]),
        }
    }

    /// Delete an entry by id, routing to its partition via the id→partition map.
    pub async fn delete(&self, id: Uuid) -> crate::Result<()> {
        if let Some((_, key)) = self.id_partition.remove(&id) {
            let store = self.partitions.get(&*key).map(|p| p.clone());
            if let Some(store) = store {
                store.delete(id).await?;
            }
            self.bump();
        }
        Ok(())
    }

    /// Whether the index holds no entries in any partition.
    pub fn is_empty(&self) -> bool {
        self.id_partition.is_empty()
    }

    /// Total entries across all partitions.
    pub fn len(&self) -> usize {
        self.id_partition.len()
    }

    /// Number of live partitions (distinct scopes seen).
    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_entry(content: &str, embedding: Vec<f32>) -> SemanticEntry {
        SemanticEntry {
            id: Uuid::new_v4(),
            content: content.into(),
            embedding,
            metadata: serde_json::json!({"source": "test"}),
        }
    }

    #[tokio::test]
    async fn new_store_is_empty() {
        let store = SemanticStore::with_dimension(4).unwrap();
        assert!(store.is_empty());
        assert_eq!(store.len(), 0);
        assert_eq!(store.dimension(), 4);
    }

    #[tokio::test]
    async fn upsert_and_search() {
        let store = SemanticStore::with_dimension(4).unwrap();

        // Insert 3 vectors
        store
            .upsert(&make_entry("cat", vec![1.0, 0.0, 0.0, 0.0]))
            .await
            .unwrap();
        store
            .upsert(&make_entry("dog", vec![0.9, 0.1, 0.0, 0.0]))
            .await
            .unwrap();
        store
            .upsert(&make_entry("fish", vec![0.0, 0.0, 1.0, 0.0]))
            .await
            .unwrap();

        assert_eq!(store.len(), 3);

        // Search for something similar to "cat"
        let results = store.search(&[1.0, 0.0, 0.0, 0.0], 2).await.unwrap();
        assert_eq!(results.len(), 2);
        // "cat" should be the closest match
        assert_eq!(results[0].entry.content, "cat");
        assert!(results[0].score > 0.9);
    }

    #[tokio::test]
    async fn search_empty_store() {
        let store = SemanticStore::with_dimension(4).unwrap();
        let results = store.search(&[1.0, 0.0, 0.0, 0.0], 5).await.unwrap();
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn search_with_zero_k() {
        let store = SemanticStore::with_dimension(4).unwrap();
        store
            .upsert(&make_entry("a", vec![1.0, 0.0, 0.0, 0.0]))
            .await
            .unwrap();
        let results = store.search(&[1.0, 0.0, 0.0, 0.0], 0).await.unwrap();
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn upsert_overwrites() {
        let store = SemanticStore::with_dimension(4).unwrap();
        let id = Uuid::new_v4();

        let entry1 = SemanticEntry {
            id,
            content: "version 1".into(),
            embedding: vec![1.0, 0.0, 0.0, 0.0],
            metadata: serde_json::json!({}),
        };
        store.upsert(&entry1).await.unwrap();

        let entry2 = SemanticEntry {
            id,
            content: "version 2".into(),
            embedding: vec![0.0, 1.0, 0.0, 0.0],
            metadata: serde_json::json!({}),
        };
        store.upsert(&entry2).await.unwrap();

        // Should still have 1 entry
        assert_eq!(store.len(), 1);

        // Search for the new vector
        let results = store.search(&[0.0, 1.0, 0.0, 0.0], 1).await.unwrap();
        assert_eq!(results[0].entry.content, "version 2");
    }

    #[tokio::test]
    async fn delete_entry() {
        let store = SemanticStore::with_dimension(4).unwrap();
        let entry = make_entry("to delete", vec![1.0, 0.0, 0.0, 0.0]);
        let id = entry.id;
        store.upsert(&entry).await.unwrap();
        assert_eq!(store.len(), 1);

        store.delete(id).await.unwrap();
        assert_eq!(store.len(), 0);
    }

    #[tokio::test]
    async fn delete_nonexistent_is_ok() {
        let store = SemanticStore::with_dimension(4).unwrap();
        store.delete(Uuid::new_v4()).await.unwrap();
    }

    #[tokio::test]
    async fn dimension_mismatch_on_upsert() {
        let store = SemanticStore::with_dimension(4).unwrap();
        let entry = make_entry("wrong dim", vec![1.0, 0.0]); // 2 dims, expect 4
        let result = store.upsert(&entry).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn dimension_mismatch_on_search() {
        let store = SemanticStore::with_dimension(4).unwrap();
        store
            .upsert(&make_entry("a", vec![1.0, 0.0, 0.0, 0.0]))
            .await
            .unwrap();
        let result = store.search(&[1.0, 0.0], 1).await;
        assert!(result.is_err());
    }

    #[test]
    fn entry_serialization_roundtrip() {
        let entry = make_entry("hello", vec![0.1, 0.2, 0.3, 0.4]);
        let json = serde_json::to_string(&entry).unwrap();
        let deserialized: SemanticEntry = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.content, "hello");
        assert_eq!(deserialized.embedding.len(), 4);
    }

    #[test]
    fn search_result_serialization() {
        let result = SearchResult {
            entry: EntryMetadata {
                id: Uuid::new_v4(),
                content: "result".into(),
                metadata: serde_json::json!({"source": "test"}),
            },
            score: 0.95,
        };
        let json = serde_json::to_string(&result).unwrap();
        let deserialized: SearchResult = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.score, 0.95);
    }

    #[tokio::test]
    async fn many_vectors() {
        let store = SemanticStore::with_dimension(4).unwrap();
        for i in 0..100 {
            let v = vec![i as f32 / 100.0, 0.0, 0.0, 1.0 - i as f32 / 100.0];
            store
                .upsert(&make_entry(&format!("entry-{i}"), v))
                .await
                .unwrap();
        }
        assert_eq!(store.len(), 100);

        let results = store.search(&[1.0, 0.0, 0.0, 0.0], 3).await.unwrap();
        assert_eq!(results.len(), 3);
    }

    #[tokio::test]
    async fn save_and_load_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let save_path = dir.path().join("semantic");

        // Create store, add entries, save
        {
            let store = SemanticStore::with_dimension(4).unwrap();
            store
                .upsert(&make_entry("cat", vec![1.0, 0.0, 0.0, 0.0]))
                .await
                .unwrap();
            store
                .upsert(&make_entry("dog", vec![0.9, 0.1, 0.0, 0.0]))
                .await
                .unwrap();
            assert_eq!(store.len(), 2);
            store.save(&save_path).unwrap();
        }

        // Load and verify
        {
            let store = SemanticStore::load(&save_path).unwrap();
            assert_eq!(store.len(), 2);
            assert_eq!(store.dimension(), 4);

            let results = store.search(&[1.0, 0.0, 0.0, 0.0], 1).await.unwrap();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].entry.content, "cat");
        }
    }

    #[tokio::test]
    async fn scoped_index_isolates_partitions() {
        let idx = ScopedVectorIndex::with_dimension(4);
        idx.upsert("alice", &make_entry("a", vec![1.0, 0.0, 0.0, 0.0]))
            .await
            .unwrap();
        idx.upsert("bob", &make_entry("b", vec![1.0, 0.0, 0.0, 0.0]))
            .await
            .unwrap();
        assert_eq!(idx.len(), 2);
        assert_eq!(idx.partition_count(), 2);
        // A query in alice's partition never returns bob's vector, even with identical embeddings.
        let hits = idx
            .search("alice", &[1.0, 0.0, 0.0, 0.0], 10)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].entry.content, "a");
        // Unknown partition → empty, not an error.
        assert!(idx
            .search("carol", &[1.0, 0.0, 0.0, 0.0], 5)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn scoped_index_no_starvation_under_load() {
        // The shared-index failure mode: many same-direction vectors in a big "other" partition must
        // NOT crowd out a small partition's own neighbour. With a single post-filtered index the
        // needle would be pushed out of any bounded top-K; here it is always found.
        let idx = ScopedVectorIndex::with_dimension(4);
        for i in 0..500 {
            let v = vec![1.0, i as f32 * 1e-4, 0.0, 0.0];
            idx.upsert("big", &make_entry(&format!("big-{i}"), v))
                .await
                .unwrap();
        }
        idx.upsert("small", &make_entry("needle", vec![0.0, 0.0, 1.0, 0.0]))
            .await
            .unwrap();
        let hits = idx.search("small", &[0.0, 0.0, 1.0, 0.0], 5).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].entry.content, "needle");
    }

    #[tokio::test]
    async fn scoped_index_delete_and_rescope() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let e = make_entry("x", vec![1.0, 0.0, 0.0, 0.0]);
        let id = e.id;
        idx.upsert("p1", &e).await.unwrap();
        // Re-upsert the same id under a new partition → it must vanish from the old one.
        let mut e2 = e.clone();
        e2.content = "x2".into();
        idx.upsert("p2", &e2).await.unwrap();
        assert!(idx
            .search("p1", &[1.0, 0.0, 0.0, 0.0], 5)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            idx.search("p2", &[1.0, 0.0, 0.0, 0.0], 5).await.unwrap()[0]
                .entry
                .content,
            "x2"
        );
        assert_eq!(idx.len(), 1);
        // Delete-by-id routes to the current partition.
        idx.delete(id).await.unwrap();
        assert!(idx.is_empty());
    }

    /// Deterministic pseudo-random unit-ish vectors (no `rand` dependency in this crate's tests).
    fn lcg_vectors(n: usize, dim: usize, seed: u64) -> Vec<Vec<f32>> {
        let mut state = seed;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((state >> 33) as f32 / (1u64 << 31) as f32) * 2.0 - 1.0
        };
        (0..n).map(|_| (0..dim).map(|_| next()).collect()).collect()
    }

    fn cosine(a: &[f32], b: &[f32]) -> f32 {
        let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
        let na: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
        let nb: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
        dot / (na * nb)
    }

    /// The security-relevant recall property: with 1 % of the index permitted, the k nearest
    /// *permitted* vectors must all come back. A top-k-then-filter (even with 4x oversampling)
    /// returns almost none of them, so this test fails under post-filtering.
    #[tokio::test]
    async fn filtered_search_returns_k_permitted_neighbours_at_one_percent_selectivity() {
        const N: usize = 2_000;
        const DIM: usize = 16;
        const K: usize = 10;
        let vectors = lcg_vectors(N, DIM, 42);
        let idx = ScopedVectorIndex::with_dimension(DIM);
        // This test is about the filtered graph walk; the exact scan has its own tests.
        idx.set_exact_scan_below(0);
        let mut permitted: Vec<(usize, Uuid)> = Vec::new();
        for (i, v) in vectors.iter().enumerate() {
            let entry = make_entry(&format!("doc-{i}"), v.clone());
            let restricted_open = i % 100 == 0; // 1 % carry the set the caller holds
            let acl_set = if restricted_open { Some(7) } else { Some(8) };
            if restricted_open {
                permitted.push((i, entry.id));
            }
            idx.upsert_with_attrs(
                "p",
                &entry,
                EntryAttrs {
                    acl_set,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(permitted.len(), 20);
        let view = AclView::Allowed(std::collections::HashSet::from([7]));
        let none = SearchFilter::default();
        let vf = VectorFilter::new(&view, &none);

        for q in lcg_vectors(5, DIM, 7) {
            // Ground truth: exact top-K among permitted rows.
            let mut truth: Vec<(f32, Uuid)> = permitted
                .iter()
                .map(|(i, id)| (cosine(&q, &vectors[*i]), *id))
                .collect();
            truth.sort_by(|a, b| b.0.total_cmp(&a.0));
            let want: std::collections::HashSet<Uuid> =
                truth.iter().take(K).map(|(_, id)| *id).collect();

            let got = idx.search_with_filter("p", &q, K, &vf).await.unwrap();
            let got_ids: std::collections::HashSet<Uuid> = got.iter().map(|h| h.entry.id).collect();
            assert_eq!(got.len(), K, "k permitted hits must come back");
            assert_eq!(got_ids, want, "the k nearest permitted vectors, exactly");

            // The failure mode this replaces: k * 4 oversampled then filtered.
            let post = idx.search("p", &q, K * 4).await.unwrap();
            let post_permitted = post
                .iter()
                .filter(|h| permitted.iter().any(|(_, id)| *id == h.entry.id))
                .count();
            assert!(
                post_permitted < K,
                "post-filtering would have found only {post_permitted}/{K}"
            );
        }
    }

    #[tokio::test]
    async fn filtered_search_applies_facets_project_acl_and_fails_closed() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let mk = |c: &str, v: Vec<f32>| make_entry(c, v);
        let open = mk("open", vec![1.0, 0.0, 0.0, 0.0]);
        let mine = mk("mine", vec![0.9, 0.1, 0.0, 0.0]);
        let other = mk("other", vec![0.8, 0.2, 0.0, 0.0]);
        let nobody = mk("nobody", vec![0.7, 0.3, 0.0, 0.0]);
        let attrs = |acl_set, project: &str, container: &str| EntryAttrs {
            acl_set,
            project: Some(project.into()),
            container: Some(container.into()),
            path: Some(format!("{container}/doc").as_str().into()),
            ..Default::default()
        };
        for (e, a) in [
            (&open, attrs(None, "kb", "ENG")),
            (&mine, attrs(Some(1), "kb", "ENG")),
            (&other, attrs(Some(2), "kb", "ENG")),
            (&nobody, attrs(Some(acl_set_id_empty()), "kb", "OPS")),
        ] {
            idx.upsert_with_attrs("p", e, a).await.unwrap();
        }
        let q = [1.0, 0.0, 0.0, 0.0];
        let names = |hits: Vec<SearchResult>| {
            let mut v: Vec<String> = hits.into_iter().map(|h| h.entry.content).collect();
            v.sort();
            v
        };
        let none = SearchFilter::default();

        // No principals: unrestricted only.
        let view = AclView::unrestricted_only();
        let vf = VectorFilter::new(&view, &none);
        assert_eq!(
            names(idx.search_with_filter("p", &q, 10, &vf).await.unwrap()),
            ["open"]
        );

        // Holding set 1: open + mine, never set 2 or the empty set.
        let view = AclView::Allowed(std::collections::HashSet::from([1]));
        let vf = VectorFilter::new(&view, &none);
        assert_eq!(
            names(idx.search_with_filter("p", &q, 10, &vf).await.unwrap()),
            ["mine", "open"]
        );

        // Facet + project + path prefix narrow further; bypass sees the rest of the matches.
        let f = SearchFilter {
            project: Some("kb".into()),
            containers: vec!["OPS".into()],
            path_prefix: Some("OPS/".into()),
            ..Default::default()
        };
        let bypass = AclView::Bypass;
        let vf = VectorFilter::new(&bypass, &f);
        assert_eq!(
            names(idx.search_with_filter("p", &q, 10, &vf).await.unwrap()),
            ["nobody"]
        );
        let vf = VectorFilter::new(&view, &f);
        assert!(idx
            .search_with_filter("p", &q, 10, &vf)
            .await
            .unwrap()
            .is_empty());
        let wrong_project = SearchFilter {
            project: Some("other".into()),
            ..Default::default()
        };
        let vf = VectorFilter::new(&bypass, &wrong_project);
        assert!(idx
            .search_with_filter("p", &q, 10, &vf)
            .await
            .unwrap()
            .is_empty());

        // An in-place ACL change takes effect without re-embedding.
        assert!(idx.update_attrs(other.id, attrs(None, "kb", "ENG")));
        let unrestricted = AclView::unrestricted_only();
        let vf = VectorFilter::new(&unrestricted, &none);
        assert_eq!(
            names(idx.search_with_filter("p", &q, 10, &vf).await.unwrap()),
            ["open", "other"]
        );
        assert!(!idx.update_attrs(Uuid::new_v4(), EntryAttrs::default()));
    }

    fn acl_set_id_empty() -> i64 {
        crate::memory::acl::acl_set_id(&[])
    }

    #[tokio::test]
    async fn attrs_follow_delete_and_rescope() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let e = make_entry("x", vec![1.0, 0.0, 0.0, 0.0]);
        idx.upsert_with_attrs(
            "p1",
            &e,
            EntryAttrs {
                acl_set: Some(3),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        idx.upsert_with_attrs("p2", &e, EntryAttrs::default())
            .await
            .unwrap();
        let none = SearchFilter::default();
        let view = AclView::unrestricted_only();
        let vf = VectorFilter::new(&view, &none);
        assert!(idx
            .search_with_filter("p1", &[1.0, 0.0, 0.0, 0.0], 5, &vf)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            idx.search_with_filter("p2", &[1.0, 0.0, 0.0, 0.0], 5, &vf)
                .await
                .unwrap()
                .len(),
            1
        );
        idx.delete(e.id).await.unwrap();
        assert!(idx
            .search_with_filter("p2", &[1.0, 0.0, 0.0, 0.0], 5, &vf)
            .await
            .unwrap()
            .is_empty());
    }

    // ── Exact scan below `exact_scan_below` ─────────────────────────────────────────────────

    fn attrs_of(acl_set: Option<i64>, container: Option<&str>) -> EntryAttrs {
        EntryAttrs {
            acl_set,
            container: container.map(Arc::from),
            ..Default::default()
        }
    }

    /// 300 entries in partition "p": ACL set cycling over {none, 1, 2, 3}, container over
    /// {A, B, none}. Returns the entries with the attributes they were written with.
    async fn exact_fixture(idx: &ScopedVectorIndex) -> Vec<(SemanticEntry, EntryAttrs)> {
        let vectors = lcg_vectors(300, 4, 7);
        let mut out = Vec::new();
        for (i, v) in vectors.into_iter().enumerate() {
            let acl = [None, Some(1), Some(2), Some(3)][i % 4];
            let container = [Some("A"), Some("B"), None][i % 3];
            let entry = make_entry(&format!("e{i}"), v);
            let attrs = attrs_of(acl, container);
            idx.upsert_with_attrs("p", &entry, attrs.clone())
                .await
                .unwrap();
            out.push((entry, attrs));
        }
        out
    }

    fn brute_force(
        data: &[(SemanticEntry, EntryAttrs)],
        q: &[f32],
        k: usize,
        vf: &VectorFilter<'_>,
    ) -> Vec<(Uuid, f32)> {
        let mut v: Vec<(Uuid, f32)> = data
            .iter()
            .filter(|(_, a)| vf.matches(a))
            .map(|(e, _)| (e.id, cosine(&e.embedding, q)))
            .collect();
        v.sort_by(|a, b| b.1.total_cmp(&a.1));
        v.truncate(k);
        v
    }

    #[tokio::test]
    async fn the_exact_path_returns_the_brute_force_top_k_of_the_visible_set() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let data = exact_fixture(&idx).await;
        let q = [0.3_f32, -0.2, 0.9, 0.1];

        // An ACL view: unrestricted + sets 1 and 2 (225 of 300 entries, under the default 5000).
        let view = AclView::Allowed([1_i64, 2].into_iter().collect());
        let none = SearchFilter::default();
        let vf = VectorFilter::new(&view, &none);
        let got = idx.search_with_filter("p", &q, 10, &vf).await.unwrap();
        let want = brute_force(&data, &q, 10, &vf);
        assert_eq!(idx.exact_searches(), 1);
        assert_eq!(idx.graph_searches(), 0);
        assert_eq!(got.len(), 10);
        for (g, (id, score)) in got.iter().zip(&want) {
            assert_eq!(g.entry.id, *id);
            assert!((g.score - score).abs() < 1e-5, "{} vs {score}", g.score);
        }

        // A bypass view narrowed by containers is bounded by the container lists.
        let filter = SearchFilter {
            containers: vec!["B".into()],
            ..Default::default()
        };
        let vf = VectorFilter::new(&AclView::Bypass, &filter);
        let got = idx.search_with_filter("p", &q, 7, &vf).await.unwrap();
        let want = brute_force(&data, &q, 7, &vf);
        assert_eq!(idx.exact_searches(), 2);
        assert_eq!(
            got.iter().map(|r| r.entry.id).collect::<Vec<_>>(),
            want.iter().map(|w| w.0).collect::<Vec<_>>()
        );

        // Both bounds apply: the result honours the ACL and the container.
        let view = AclView::unrestricted_only();
        let vf = VectorFilter::new(&view, &filter);
        let got = idx.search_with_filter("p", &q, 50, &vf).await.unwrap();
        let want = brute_force(&data, &q, 50, &vf);
        assert_eq!(got.len(), want.len());
        assert!(got.iter().zip(&want).all(|(g, w)| g.entry.id == w.0));
        // Fewer visible entries than k: all of them, nothing else.
        let view = AclView::Allowed(HashSet::new());
        let vf = VectorFilter::new(&view, &none);
        let some = idx.search_with_filter("p", &q, 1000, &vf).await.unwrap();
        assert_eq!(some.len(), 75);
    }

    #[tokio::test]
    async fn the_exact_path_agrees_with_the_graph_path() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let _ = exact_fixture(&idx).await;
        let q = [0.9_f32, 0.1, -0.4, 0.2];
        let view = AclView::Allowed([3_i64].into_iter().collect());
        let none = SearchFilter::default();
        let vf = VectorFilter::new(&view, &none);
        let exact = idx.search_with_filter("p", &q, 5, &vf).await.unwrap();
        idx.set_exact_scan_below(0);
        let graph = idx.search_with_filter("p", &q, 5, &vf).await.unwrap();
        assert_eq!((idx.exact_searches(), idx.graph_searches()), (1, 1));
        // Same score convention (similarity, higher is better) and same neighbours.
        for (e, g) in exact.iter().zip(&graph) {
            assert_eq!(e.entry.id, g.entry.id);
            assert!((e.score - g.score).abs() < 1e-4);
        }
        assert!(exact[0].score >= exact[1].score);
    }

    #[tokio::test]
    async fn an_entry_whose_attributes_are_missing_is_never_returned_by_the_exact_path() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let e = make_entry("lost", vec![1.0, 0.0, 0.0, 0.0]);
        let kept = make_entry("kept", vec![0.9, 0.1, 0.0, 0.0]);
        for x in [&e, &kept] {
            idx.upsert_with_attrs("p", x, EntryAttrs::default())
                .await
                .unwrap();
        }
        // The attribute row disappears while the key is still in the membership list.
        let store = idx.partitions.get("p").unwrap().clone();
        let key = *store.uuid_to_key.get(&e.id).unwrap();
        store.attrs.remove(&key);

        let view = AclView::unrestricted_only();
        let none = SearchFilter::default();
        let vf = VectorFilter::new(&view, &none);
        let got = idx
            .search_with_filter("p", &[1.0, 0.0, 0.0, 0.0], 5, &vf)
            .await
            .unwrap();
        assert_eq!(idx.exact_searches(), 1);
        assert_eq!(
            got.iter().map(|r| r.entry.id).collect::<Vec<_>>(),
            vec![kept.id]
        );
    }

    #[tokio::test]
    async fn changing_an_acl_moves_the_entry_between_lists() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let e = make_entry("x", vec![1.0, 0.0, 0.0, 0.0]);
        idx.upsert_with_attrs("p", &e, attrs_of(Some(1), Some("A")))
            .await
            .unwrap();
        let none = SearchFilter::default();
        let holds = |sets: &[i64]| AclView::Allowed(sets.iter().copied().collect());
        let search = |view: AclView| {
            let idx = &idx;
            let none = &none;
            async move {
                let vf = VectorFilter::new(&view, none);
                idx.search_with_filter("p", &[1.0, 0.0, 0.0, 0.0], 5, &vf)
                    .await
                    .unwrap()
                    .len()
            }
        };
        let bound = |view: AclView| {
            let vf = VectorFilter::new(&view, &none);
            idx.visible_bound("p", &vf)
        };
        assert_eq!(
            (search(holds(&[1])).await, search(holds(&[2])).await),
            (1, 0)
        );
        assert_eq!((bound(holds(&[1])), bound(holds(&[2]))), (Some(1), Some(0)));

        // The audience moves from set 1 to set 2 and the container from A to B.
        assert!(idx.update_attrs(e.id, attrs_of(Some(2), Some("B"))));
        assert_eq!(
            (search(holds(&[1])).await, search(holds(&[2])).await),
            (0, 1)
        );
        assert_eq!((bound(holds(&[1])), bound(holds(&[2]))), (Some(0), Some(1)));
        let in_a = SearchFilter {
            containers: vec!["A".into()],
            ..Default::default()
        };
        let in_b = SearchFilter {
            containers: vec!["B".into()],
            ..Default::default()
        };
        assert_eq!(
            idx.visible_bound("p", &VectorFilter::new(&AclView::Bypass, &in_a)),
            Some(0)
        );
        assert_eq!(
            idx.visible_bound("p", &VectorFilter::new(&AclView::Bypass, &in_b)),
            Some(1)
        );
        // Unrestricted now: every view sees it.
        assert!(idx.update_attrs(e.id, attrs_of(None, None)));
        assert_eq!(search(holds(&[])).await, 1);
        assert_eq!(
            idx.visible_bound("p", &VectorFilter::new(&AclView::Bypass, &in_b)),
            Some(0)
        );
        idx.membership_consistent().unwrap();
    }

    #[tokio::test]
    async fn a_delete_or_a_rescope_removes_the_entry_from_the_lists() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let a = make_entry("a", vec![1.0, 0.0, 0.0, 0.0]);
        let b = make_entry("b", vec![0.0, 1.0, 0.0, 0.0]);
        idx.upsert_with_attrs("p", &a, attrs_of(Some(1), Some("A")))
            .await
            .unwrap();
        idx.upsert_with_attrs("p", &b, attrs_of(Some(1), Some("A")))
            .await
            .unwrap();
        let view = AclView::Allowed([1_i64].into_iter().collect());
        let none = SearchFilter::default();
        let vf = VectorFilter::new(&view, &none);
        assert_eq!(idx.visible_bound("p", &vf), Some(2));
        idx.delete(a.id).await.unwrap();
        assert_eq!(idx.visible_bound("p", &vf), Some(1));
        // An upsert of the same id replaces its old attribute row.
        idx.upsert_with_attrs("p", &b, attrs_of(None, None))
            .await
            .unwrap();
        let in_a = SearchFilter {
            containers: vec!["A".into()],
            ..Default::default()
        };
        assert_eq!(
            idx.visible_bound("p", &VectorFilter::new(&AclView::Bypass, &in_a)),
            Some(0)
        );
        // Moving to another partition leaves nothing behind in the first one.
        idx.upsert_with_attrs("q", &b, attrs_of(Some(1), None))
            .await
            .unwrap();
        assert_eq!(idx.visible_bound("p", &vf), Some(0));
        assert_eq!(idx.visible_bound("q", &vf), Some(1));
        idx.membership_consistent().unwrap();
        let got = idx
            .search_with_filter("p", &[0.0, 1.0, 0.0, 0.0], 5, &vf)
            .await
            .unwrap();
        assert!(got.is_empty());
    }

    #[tokio::test]
    async fn above_the_threshold_or_with_no_bound_the_graph_is_walked() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let _ = exact_fixture(&idx).await;
        let q = [0.1_f32, 0.2, 0.3, 0.4];
        let none = SearchFilter::default();

        // 75 entries in set 1 + unrestricted 75 + ... bound 150 > threshold 100: graph.
        idx.set_exact_scan_below(100);
        let view = AclView::Allowed([1_i64].into_iter().collect());
        let vf = VectorFilter::new(&view, &none);
        assert_eq!(idx.visible_bound("p", &vf), Some(150));
        idx.search_with_filter("p", &q, 5, &vf).await.unwrap();
        assert_eq!((idx.exact_searches(), idx.graph_searches()), (0, 1));
        // At the threshold exactly it is exact.
        idx.set_exact_scan_below(150);
        idx.search_with_filter("p", &q, 5, &vf).await.unwrap();
        assert_eq!((idx.exact_searches(), idx.graph_searches()), (1, 1));

        // A bypass view with no container constraint has no bound, whatever the threshold.
        idx.set_exact_scan_below(usize::MAX);
        let vf = VectorFilter::new(&AclView::Bypass, &none);
        assert_eq!(idx.visible_bound("p", &vf), None);
        idx.search_with_filter("p", &q, 5, &vf).await.unwrap();
        assert_eq!((idx.exact_searches(), idx.graph_searches()), (1, 2));

        // A bypass view that names a facet other than a container has no bound either.
        let filter = SearchFilter {
            langs: vec!["en".into()],
            ..Default::default()
        };
        let vf = VectorFilter::new(&AclView::Bypass, &filter);
        assert_eq!(idx.visible_bound("p", &vf), None);
    }

    #[tokio::test]
    async fn a_threshold_of_zero_never_scans_exactly() {
        let idx = ScopedVectorIndex::with_dimension(4);
        let _ = exact_fixture(&idx).await;
        idx.set_exact_scan_below(0);
        let view = AclView::Allowed(HashSet::new());
        let none = SearchFilter::default();
        let vf = VectorFilter::new(&view, &none);
        assert_eq!(idx.visible_bound("p", &vf), Some(75));
        for _ in 0..3 {
            idx.search_with_filter("p", &[1.0, 0.0, 0.0, 0.0], 5, &vf)
                .await
                .unwrap();
        }
        assert_eq!((idx.exact_searches(), idx.graph_searches()), (0, 3));
    }

    #[tokio::test]
    async fn the_exact_path_works_on_quantized_scalars() {
        for scalar in [VectorScalar::F16, VectorScalar::I8] {
            let idx = ScopedVectorIndex::with_options(4, scalar);
            let data = exact_fixture(&idx).await;
            let view = AclView::Allowed([2_i64].into_iter().collect());
            let none = SearchFilter::default();
            let vf = VectorFilter::new(&view, &none);
            let q = [0.5_f32, 0.5, -0.5, 0.5];
            let got = idx.search_with_filter("p", &q, 5, &vf).await.unwrap();
            let want = brute_force(&data, &q, 5, &vf);
            assert_eq!(idx.exact_searches(), 1, "{scalar:?}");
            assert_eq!(got.len(), 5);
            // Dequantized vectors may reorder near ties: the best hit is among the true top few.
            let top: HashSet<Uuid> = brute_force(&data, &q, 12, &vf)
                .into_iter()
                .map(|w| w.0)
                .collect();
            assert!(top.contains(&got[0].entry.id), "{scalar:?} {want:?}");
            assert!(got
                .iter()
                .all(|g| vf.matches(&data.iter().find(|(e, _)| e.id == g.entry.id).unwrap().1)));
        }
    }
}
