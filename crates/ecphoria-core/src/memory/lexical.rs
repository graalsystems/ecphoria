//! Inverted lexical index over the `memories` corpus — SQLite FTS5.
//!
//! ## Why this exists
//!
//! The original lexical arm ([`super::cognition::lexical_rank`]) scores BM25 in Rust over a
//! candidate window fetched with `list_active(scope, retrieval_scan_cap)` — the top *N* memories
//! by `importance DESC, valid_from DESC`. That is a hard recall ceiling, not a latency knob: once
//! a scope holds more than `retrieval_scan_cap` memories, everything below the cutoff is
//! **structurally invisible** to keyword search, no matter how well it matches. A knowledge base
//! that keeps growing keeps burying its own history.
//!
//! FTS5 replaces the window with a real inverted index: every term, every document, ranked by
//! SQLite's built-in `bm25()`. No new dependency — `rusqlite` is already in the tree for the state
//! store, and its bundled SQLite is compiled with `-DSQLITE_ENABLE_FTS5` unconditionally.
//!
//! ## Tokenization
//!
//! [`super::cognition::tokenize`] splits on every non-alphanumeric character, which shreds exactly
//! the terms an engineering corpus is searched by: `ECPHORIA_STORAGE__DATA_DIR` becomes four
//! common words, `ecphoria-core` becomes two, `PROJ-1234` becomes a stopword-ish `proj` plus a
//! bare number. This index configures `unicode61` with `tokenchars '-_.'` so identifiers, env
//! vars, ticket keys and dotted paths survive as single terms — worth 20 points of identifier
//! recall@5 on the KB eval set (`examples/kb_eval.rs`).
//!
//! `porter` stems on top of that. It is applied to documents and queries alike, so it can only
//! merge terms, never desynchronise the two sides; measured on the KB set it is worth ~1.5 points
//! at 5k memories and costs ~1.5 at 50 documents.
//!
//! ## What this index does and does not decide
//!
//! It decides **which** memories are considered, not in **what order** they come back. The engine
//! runs it as stage one of a two-stage lexical arm: FTS5 proposes candidates from the whole
//! corpus, then [`super::cognition::lexical_rank`] — the in-Rust BM25 that predates this module —
//! scores them. That split is deliberate and measured: SQLite's `bm25()` ranks this corpus a few
//! points worse (it counts stop words toward document length, penalising prose against terse
//! reference docs), while `lexical_rank` alone cannot see past a fixed candidate window. Together
//! recall stays flat from 50 to 200k memories with no ranking regression.
//!
//! ## Consistency contract: the index is *advisory*
//!
//! Entries are written best-effort alongside the DuckDB row, exactly like the USearch vector
//! index. The index is never the source of truth: it returns candidate **ids**, and the caller
//! re-reads those ids from DuckDB filtered to `state = 'active'` and to the exact scope. A stale
//! entry therefore costs one wasted candidate slot and can never surface a deleted, superseded or
//! out-of-scope memory. Rebuild-on-boot and `/admin/reindex` converge it.

use std::path::Path;

use parking_lot::Mutex;
use rusqlite::types::Value;
use rusqlite::Connection;
use uuid::Uuid;

use super::acl::{AclView, DocFacets, SearchFilter};
use super::lexical_ml::{self, LexicalProfile, MlConfig};

/// Version of the on-disk layout (`PRAGMA user_version`). Bumped whenever `mem_docs` changes shape:
/// an index written by an older build is dropped on open and refilled by the boot-time rebuild
/// from DuckDB (the source of truth), never read with columns it does not have.
///
/// - 1 (implicit, `user_version = 0`): `id, scope, project`.
/// - 2: adds `acl_set`, `doc_source`, `doc_container`, `doc_lang`, `doc_modified`, `path`.
/// - 3: the indexed text has its edge punctuation separated (`facture.` is the token `facture`, no
///   longer `facture.`), and the tokenizer profile is stored in `lex_meta`.
const SCHEMA_VERSION: i64 = 3;

static FILTERED_SEARCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static EXAMINED_ROWS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static CEILING_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Process-wide counters of the filtered lexical search, for diagnostics and the scale benchmark:
/// `(searches, ranked rows examined, searches that hit the examined-rows ceiling short of their
/// limit)`.
pub fn filtered_search_counters() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        FILTERED_SEARCHES.load(Relaxed),
        EXAMINED_ROWS.load(Relaxed),
        CEILING_HITS.load(Relaxed),
    )
}

/// Up to this many permitted set ids are pushed into the SQL (`acl_set IN (…)`); beyond it the
/// ACL is checked in Rust while the ranked matches are enumerated, so a caller holding thousands
/// of sets does not build a statement of thousands of literals.
pub const ACL_SQL_PUSHDOWN_MAX: usize = 256;

/// One memory as the index stores it.
#[derive(Debug, Clone)]
pub struct LexicalEntry {
    pub id: Uuid,
    /// Exact-scope partition key (see [`super::cognition::scope_partition_key`]).
    pub scope_key: String,
    /// Project within that scope, for narrowing a search without splitting the store.
    pub project: Option<String>,
    pub subject: Option<String>,
    pub content: String,
    /// `memories.acl_set`: `None` = unrestricted.
    pub acl_set: Option<i64>,
    pub facets: DocFacets,
}

impl LexicalEntry {
    /// Entry for a memory (the ACL set id is re-derived from the hydrated `Memory.acl`).
    pub fn from_memory(m: &super::cognition::Memory) -> Self {
        Self {
            id: m.id,
            scope_key: super::cognition::scope_partition_key(&m.scope),
            project: m.project.clone(),
            subject: m.subject.clone(),
            content: m.content.clone(),
            acl_set: m.acl.as_ref().map(|a| super::acl::acl_set_id(a)),
            facets: m.facets.clone(),
        }
    }
}

/// What one filtered lexical search found and how much work it took.
#[derive(Debug, Clone, Default)]
pub struct LexicalHits {
    /// `(id, score)` best first, only rows the view permits and the filter matches.
    pub hits: Vec<(Uuid, f32)>,
    /// Ranked matches read from the index (permitted or not).
    pub examined: usize,
    /// The ceiling on examined rows stopped the enumeration before `limit` permitted hits were
    /// found: recall for this caller may be incomplete.
    pub ceiling_reached: bool,
}

/// Inverted index over memory `subject` + `content`, partitioned by exact scope.
///
/// ## Where the ACL and facets live
///
/// `mem_docs` is already the rowid-keyed side table of the FTS5 table, so the ACL set id, the
/// facets and the document path are ordinary columns there rather than `UNINDEXED` FTS5 columns:
/// regular columns can be filtered in SQL with the existing `(scope, project)` index, they are
/// never tokenised, and updating one needs no FTS5 delete/insert of the text.
pub struct LexicalIndex {
    db: Mutex<Connection>,
    /// The file on disk was written by an older layout and has been emptied; the caller must
    /// refill it (the engine always does on boot).
    migrated: bool,
    profile: LexicalProfile,
    ml: MlConfig,
}

impl std::fmt::Debug for LexicalIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LexicalIndex").finish()
    }
}

impl LexicalIndex {
    /// Open (or create) the index. `:memory:` gives a private in-process index.
    pub fn open(path: &Path) -> crate::Result<Self> {
        Self::open_with(path, &crate::config::LexicalConfig::default())
    }

    /// Open (or create) the index under the configured lexical profile. An index on disk that was
    /// built with another profile (or an older layout) is emptied and must be refilled.
    pub fn open_with(path: &Path, cfg: &crate::config::LexicalConfig) -> crate::Result<Self> {
        let profile = cfg.profile;
        let conn = if path.as_os_str() == ":memory:" {
            Connection::open_in_memory()
        } else {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    crate::Error::Storage(format!("failed to create directory: {e}"))
                })?;
            }
            Connection::open(path)
        }
        .map_err(|e| crate::Error::Storage(format!("failed to open lexical index: {e}")))?;

        crate::sqlite::open_in_wal(&conn)
            .map_err(|e| crate::Error::Storage(format!("failed to init lexical index: {e}")))?;

        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(|e| crate::Error::Storage(format!("lexical version: {e}")))?;
        let has_tables: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('mem_docs', 'mem_fts')",
                [],
                |r| r.get(0),
            )
            .map_err(|e| crate::Error::Storage(format!("lexical schema probe: {e}")))?;
        // The profile the existing tables were built with (absent in a layout older than 3).
        let stored_profile: Option<String> = conn
            .query_row("SELECT v FROM lex_meta WHERE k = 'profile'", [], |r| {
                r.get(0)
            })
            .ok();
        let outdated = version < SCHEMA_VERSION && has_tables > 0;
        let other_profile =
            has_tables > 0 && stored_profile.as_deref().unwrap_or("default") != profile.as_str();
        let migrated = outdated || other_profile;
        if migrated {
            // An old layout has no ACL column to filter on, and an index tokenized by another
            // profile answers queries of the wrong shape: drop it whole. Rebuilding from DuckDB
            // is the designed recovery.
            tracing::warn!(
                from = version,
                to = SCHEMA_VERSION,
                profile = profile.as_str(),
                was = stored_profile.as_deref().unwrap_or("default"),
                "lexical index layout or profile changed: dropping it, it will be rebuilt from \
                 the store"
            );
            conn.execute_batch(
                "DROP TABLE IF EXISTS mem_fts; DROP TABLE IF EXISTS mem_docs;
                 DROP TABLE IF EXISTS lex_meta;",
            )
            .map_err(|e| crate::Error::Storage(format!("lexical migrate: {e}")))?;
        }

        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS mem_docs (
                 rowid         INTEGER PRIMARY KEY AUTOINCREMENT,
                 id            TEXT NOT NULL UNIQUE,
                 scope         TEXT NOT NULL,
                 project       TEXT,
                 acl_set       INTEGER,
                 doc_source    TEXT,
                 doc_container TEXT,
                 doc_lang      TEXT,
                 doc_modified  INTEGER,
                 path          TEXT
             );
             CREATE INDEX IF NOT EXISTS mem_docs_scope ON mem_docs(scope);
             CREATE INDEX IF NOT EXISTS mem_docs_project ON mem_docs(scope, project);
             CREATE VIRTUAL TABLE IF NOT EXISTS mem_fts USING fts5(
                 subject,
                 content,
                 tokenize = \"{tokenizer}\"
             );
             CREATE TABLE IF NOT EXISTS lex_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
             INSERT OR REPLACE INTO lex_meta(k, v) VALUES('profile', '{profile_name}');
             PRAGMA user_version = {SCHEMA_VERSION};",
            tokenizer = profile.tokenizer(),
            profile_name = profile.as_str(),
        ))
        .map_err(|e| crate::Error::Storage(format!("failed to init lexical index: {e}")))?;

        Ok(Self {
            db: Mutex::new(conn),
            migrated,
            profile,
            ml: MlConfig::from_config(cfg),
        })
    }

    /// In-memory index (tests, embedded mode without a data dir).
    pub fn in_memory() -> crate::Result<Self> {
        Self::open(Path::new(":memory:"))
    }

    /// The lexical profile this index was opened under.
    pub fn profile(&self) -> LexicalProfile {
        self.profile
    }

    /// Whether opening dropped an index written by an older layout (so it is empty and needs a
    /// rebuild from the store).
    pub fn was_migrated(&self) -> bool {
        self.migrated
    }

    /// Document path of a section subject: the part before the first `#`.
    fn path_of(subject: Option<&str>) -> Option<String> {
        subject.map(|s| s.split('#').next().unwrap_or(s).to_string())
    }

    fn write_entry(tx: &rusqlite::Transaction<'_>, e: &LexicalEntry) -> crate::Result<()> {
        let id_s = e.id.to_string();
        // Drop any previous body for this id before re-inserting: FTS5 has no upsert.
        // Prepared once per connection, not once per row: a rebuild writes millions of rows.
        tx.prepare_cached(
            "DELETE FROM mem_fts WHERE rowid = (SELECT rowid FROM mem_docs WHERE id = ?1)",
        )
        .and_then(|mut st| st.execute([&id_s]))
        .map_err(|e| crate::Error::Storage(format!("lexical delete: {e}")))?;
        tx.prepare_cached(
            "INSERT INTO mem_docs(id, scope, project, acl_set, doc_source, doc_container,
                                  doc_lang, doc_modified, path)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(id) DO UPDATE SET
                 scope = excluded.scope, project = excluded.project,
                 acl_set = excluded.acl_set, doc_source = excluded.doc_source,
                 doc_container = excluded.doc_container, doc_lang = excluded.doc_lang,
                 doc_modified = excluded.doc_modified, path = excluded.path",
        )
        .and_then(|mut st| {
            st.execute(rusqlite::params![
                &id_s,
                e.scope_key,
                e.project,
                e.acl_set,
                e.facets.source,
                e.facets.container,
                e.facets.lang,
                e.facets.modified_at.map(|t| t.timestamp_micros()),
                Self::path_of(e.subject.as_deref()),
            ])
        })
        .map_err(|e| crate::Error::Storage(format!("lexical doc upsert: {e}")))?;
        let rowid: i64 = tx
            .prepare_cached("SELECT rowid FROM mem_docs WHERE id = ?1")
            .and_then(|mut st| st.query_row([&id_s], |r| r.get(0)))
            .map_err(|e| crate::Error::Storage(format!("lexical rowid: {e}")))?;
        // `tokenchars '-_.'` would glue a sentence's full stop to its last word; the text FTS5
        // sees has edge punctuation separated (the query side does the same when it splits).
        tx.prepare_cached("INSERT INTO mem_fts(rowid, subject, content) VALUES(?1, ?2, ?3)")
            .and_then(|mut st| {
                st.execute(rusqlite::params![
                    rowid,
                    lexical_ml::trim_edge_punct(e.subject.as_deref().unwrap_or("")),
                    lexical_ml::trim_edge_punct(&e.content)
                ])
            })
            .map_err(|e| crate::Error::Storage(format!("lexical fts insert: {e}")))?;
        Ok(())
    }

    /// Index (or re-index) one memory. Idempotent on `id`.
    pub fn upsert(&self, entry: &LexicalEntry) -> crate::Result<()> {
        self.upsert_batch(std::slice::from_ref(entry))
    }

    /// Index many memories in a single transaction.
    ///
    /// SQLite commits (and fsyncs) per transaction, so one-at-a-time `upsert` pays that cost per
    /// memory. Bulk ingest of a document corpus is the case this exists for.
    pub fn upsert_batch(&self, rows: &[LexicalEntry]) -> crate::Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut db = self.db.lock();
        let tx = db
            .transaction()
            .map_err(|e| crate::Error::Storage(format!("lexical tx: {e}")))?;
        for row in rows {
            Self::write_entry(&tx, row)?;
        }
        tx.commit()
            .map_err(|e| crate::Error::Storage(format!("lexical commit: {e}")))?;
        Ok(())
    }

    /// Change only the ACL set of an already indexed memory (no re-tokenisation). Returns whether
    /// the id was indexed.
    pub fn set_acl(&self, id: Uuid, acl_set: Option<i64>) -> crate::Result<bool> {
        let db = self.db.lock();
        let n = db
            .execute(
                "UPDATE mem_docs SET acl_set = ?2 WHERE id = ?1",
                rusqlite::params![id.to_string(), acl_set],
            )
            .map_err(|e| crate::Error::Storage(format!("lexical set acl: {e}")))?;
        Ok(n > 0)
    }

    /// Remove a memory from the index. Absent ids are a no-op.
    pub fn remove(&self, id: Uuid) -> crate::Result<()> {
        self.remove_batch(std::slice::from_ref(&id))
    }

    /// Remove many memories in a single transaction. Absent ids are a no-op.
    ///
    /// The counterpart of [`Self::upsert_batch`]: one commit (and one fsync) for the whole set.
    /// Re-importing an edited document expires its previous sections, and removing them one
    /// transaction each cost ~30 ms per section: 200 re-imported documents took minutes instead of
    /// seconds, holding the server busy long enough to fail its liveness probe on a small node.
    pub fn remove_batch(&self, ids: &[Uuid]) -> crate::Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut db = self.db.lock();
        let tx = db
            .transaction()
            .map_err(|e| crate::Error::Storage(format!("lexical tx: {e}")))?;
        {
            let mut fts = tx
                .prepare_cached(
                    "DELETE FROM mem_fts WHERE rowid = (SELECT rowid FROM mem_docs WHERE id = ?1)",
                )
                .map_err(|e| crate::Error::Storage(format!("lexical delete: {e}")))?;
            let mut docs = tx
                .prepare_cached("DELETE FROM mem_docs WHERE id = ?1")
                .map_err(|e| crate::Error::Storage(format!("lexical doc delete: {e}")))?;
            for id in ids {
                let id_s = id.to_string();
                fts.execute([&id_s])
                    .map_err(|e| crate::Error::Storage(format!("lexical delete: {e}")))?;
                docs.execute([&id_s])
                    .map_err(|e| crate::Error::Storage(format!("lexical doc delete: {e}")))?;
            }
        }
        tx.commit()
            .map_err(|e| crate::Error::Storage(format!("lexical commit: {e}")))?;
        Ok(())
    }

    /// Drop every entry (used before a full rebuild).
    pub fn clear(&self) -> crate::Result<()> {
        let db = self.db.lock();
        db.execute_batch("DELETE FROM mem_fts; DELETE FROM mem_docs;")
            .map_err(|e| crate::Error::Storage(format!("lexical clear: {e}")))?;
        Ok(())
    }

    /// Take the "complete as of this fingerprint" marker, if one was left by a clean shutdown,
    /// and remove it: from here on the index is being written to, so a crash must not leave a
    /// marker that claims it is complete.
    pub fn take_clean_marker(&self) -> Option<String> {
        let db = self.db.lock();
        let v: Option<String> = db
            .query_row(
                "SELECT v FROM lex_meta WHERE k = 'clean_fingerprint'",
                [],
                |r| r.get(0),
            )
            .ok();
        let _ = db.execute("DELETE FROM lex_meta WHERE k = 'clean_fingerprint'", []);
        v
    }

    /// Record that the index is complete as of `fingerprint` (the store's
    /// `lexical_fingerprint`). Call it only when no write is in flight (a clean shutdown).
    pub fn set_clean_marker(&self, fingerprint: &str) -> crate::Result<()> {
        let db = self.db.lock();
        db.execute(
            "INSERT OR REPLACE INTO lex_meta(k, v) VALUES('clean_fingerprint', ?1)",
            [fingerprint],
        )
        .map_err(|e| crate::Error::Storage(format!("lexical marker: {e}")))?;
        Ok(())
    }

    /// Number of indexed memories.
    pub fn len(&self) -> usize {
        let db = self.db.lock();
        db.query_row("SELECT COUNT(*) FROM mem_docs", [], |r| r.get::<_, i64>(0))
            .map(|n| n as usize)
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Rank memories in `scope_key` against `query`, best first, with no ACL and no facet filter
    /// (internal callers and tests; a caller-facing read uses [`Self::search_filtered`]).
    ///
    /// Returns `(id, score)` with score > 0 and larger = better (SQLite's `bm25()` returns
    /// negative values where more-negative is a better match, so it is negated here to match the
    /// convention of [`super::cognition::lexical_rank`]).
    ///
    /// An empty result is returned — rather than an error — when the query has no usable terms,
    /// so callers can treat "no lexical signal" and "index unavailable" the same way.
    pub fn search(
        &self,
        scope_key: &str,
        project: Option<&str>,
        query: &str,
        limit: usize,
    ) -> crate::Result<Vec<(Uuid, f32)>> {
        let filter = SearchFilter {
            project: project.map(str::to_string),
            ..Default::default()
        };
        Ok(self
            .search_filtered(
                scope_key,
                &filter,
                &AclView::Bypass,
                query,
                limit,
                usize::MAX,
            )?
            .hits)
    }

    /// Ranked search for a caller with a view.
    ///
    /// Project and facets are filtered in SQL. The ACL is applied **while enumerating** the
    /// ranked matches: rows are read best-first until `limit` *permitted* candidates are
    /// collected, so a selective ACL cannot starve the result the way a post-filter over a fixed
    /// top-N does. `max_examined` bounds the rows read in the worst case (a caller who may see
    /// almost nothing in a huge match set); hitting it is reported in
    /// [`LexicalHits::ceiling_reached`], logged, and counted in
    /// `ecphoria_lexical_acl_ceiling_total`.
    ///
    /// A small allowed-set list is also pushed into the SQL (`acl_set IS NULL OR acl_set IN (…)`)
    /// so non-permitted rows are never read at all; with thousands of sets the check stays in Rust.
    /// The check in Rust always runs, whichever way the SQL went.
    pub fn search_filtered(
        &self,
        scope_key: &str,
        filter: &SearchFilter,
        view: &AclView,
        query: &str,
        limit: usize,
        max_examined: usize,
    ) -> crate::Result<LexicalHits> {
        let expr = match self.profile {
            LexicalProfile::Default => build_match_expr(query),
            LexicalProfile::Multilingual => lexical_ml::build_match_expr_ml(query, &self.ml),
        };
        let match_expr = match expr {
            Some(e) => e,
            None => return Ok(LexicalHits::default()),
        };
        if limit == 0 {
            return Ok(LexicalHits::default());
        }

        let mut sql = String::from(
            "SELECT d.id, d.acl_set, bm25(mem_fts) AS score
             FROM mem_fts
             JOIN mem_docs d ON d.rowid = mem_fts.rowid
             WHERE mem_fts MATCH ?1 AND d.scope = ?2",
        );
        let mut params: Vec<Value> =
            vec![Value::Text(match_expr), Value::Text(scope_key.to_string())];
        // Bind a value and return its positional name (`?N`).
        fn bind(params: &mut Vec<Value>, v: Value) -> String {
            params.push(v);
            format!("?{}", params.len())
        }
        if let Some(p) = &filter.project {
            let n = bind(&mut params, Value::Text(p.clone()));
            sql.push_str(&format!(" AND d.project = {n}"));
        }
        for (col, wanted) in [
            ("d.doc_source", &filter.sources),
            ("d.doc_container", &filter.containers),
            ("d.doc_lang", &filter.langs),
        ] {
            if wanted.is_empty() {
                continue;
            }
            let marks: Vec<String> = wanted
                .iter()
                .map(|w| bind(&mut params, Value::Text(w.clone())))
                .collect();
            sql.push_str(&format!(" AND {col} IN ({})", marks.join(",")));
        }
        if let Some(t) = filter.modified_after {
            let n = bind(&mut params, Value::Integer(t.timestamp_micros()));
            sql.push_str(&format!(" AND d.doc_modified >= {n}"));
        }
        if let Some(t) = filter.modified_before {
            let n = bind(&mut params, Value::Integer(t.timestamp_micros()));
            sql.push_str(&format!(" AND d.doc_modified < {n}"));
        }
        if let Some(prefix) = &filter.path_prefix {
            let n = bind(&mut params, Value::Integer(prefix.chars().count() as i64));
            let p = bind(&mut params, Value::Text(prefix.clone()));
            sql.push_str(&format!(" AND substr(d.path, 1, {n}) = {p}"));
        }
        if let AclView::Allowed(sets) = view {
            if sets.len() <= ACL_SQL_PUSHDOWN_MAX {
                sql.push_str(&view.sql_clause("d.acl_set"));
            }
        }
        sql.push_str(" ORDER BY score");
        // The SQL bound is the ceiling itself: SQLite then keeps a top-N heap instead of sorting
        // every match, and the loop below can never read more than the ceiling.
        let sql_cap = max_examined.min(i64::MAX as usize) as i64;
        let n = bind(&mut params, Value::Integer(sql_cap));
        sql.push_str(&format!(" LIMIT {n}"));

        let db = self.db.lock();
        let mut stmt = db
            .prepare(&sql)
            .map_err(|e| crate::Error::Query(format!("lexical prepare: {e}")))?;
        let mut rows = stmt
            .query(rusqlite::params_from_iter(params.iter()))
            .map_err(|e| crate::Error::Query(format!("lexical query: {e}")))?;

        let mut out = LexicalHits::default();
        while let Some(row) = rows
            .next()
            .map_err(|e| crate::Error::Query(format!("lexical row: {e}")))?
        {
            out.examined += 1;
            let id: String = row
                .get(0)
                .map_err(|e| crate::Error::Query(format!("lexical row: {e}")))?;
            let acl_set: Option<i64> = row
                .get(1)
                .map_err(|e| crate::Error::Query(format!("lexical row: {e}")))?;
            let score: f64 = row
                .get(2)
                .map_err(|e| crate::Error::Query(format!("lexical row: {e}")))?;
            if view.permits(acl_set) {
                if let Ok(u) = Uuid::parse_str(&id) {
                    out.hits.push((u, -score as f32));
                }
                if out.hits.len() >= limit {
                    break;
                }
            }
            if out.examined >= max_examined {
                out.ceiling_reached = true;
                break;
            }
        }
        FILTERED_SEARCHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        EXAMINED_ROWS.fetch_add(out.examined as u64, std::sync::atomic::Ordering::Relaxed);
        if out.ceiling_reached && out.hits.len() < limit {
            CEILING_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            metrics::counter!("ecphoria_lexical_acl_ceiling_total").increment(1);
            tracing::warn!(
                examined = out.examined,
                found = out.hits.len(),
                wanted = limit,
                "lexical ACL enumeration hit its examined-rows ceiling; recall for this caller \
                 may be incomplete (raise memory.cognition.retrieval_lexical_max_examined)"
            );
        } else {
            out.ceiling_reached = false;
        }
        Ok(out)
    }
}

/// Turn free text into a safe FTS5 `MATCH` expression.
///
/// FTS5's MATCH argument is a query *language* (`AND`, `OR`, `NOT`, `NEAR`, `*`, `^`, column
/// filters, parentheses). Passing raw user text through would either error on stray punctuation or
/// silently reinterpret words like `OR` as operators. Every term is therefore extracted, quoted as
/// a literal phrase, and joined with explicit `OR` — bag-of-words semantics matching what
/// [`super::cognition::lexical_rank`] does, with `bm25()` doing the weighting.
///
/// Returns `None` when nothing usable survives (empty query, all stop words, all punctuation).
pub(crate) fn build_match_expr(query: &str) -> Option<String> {
    let terms: Vec<String> = query
        .split(|c: char| !(c.is_alphanumeric() || c == '-' || c == '_' || c == '.'))
        .filter(|t| !t.is_empty())
        // Trim punctuation that is a token char mid-word but noise at the edges ("v1." → "v1").
        .map(|t| t.trim_matches(|c| c == '.' || c == '-' || c == '_'))
        .filter(|t| !t.is_empty())
        .map(|t| t.to_lowercase())
        .filter(|t| !super::cognition::is_stop_word(t))
        .collect();
    if terms.is_empty() {
        return None;
    }
    // Escape embedded double quotes by doubling them (FTS5 string-literal rules).
    Some(
        terms
            .iter()
            .map(|t| format!("\"{}\"", t.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" OR "),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idx() -> LexicalIndex {
        LexicalIndex::in_memory().expect("index")
    }

    /// Index a plain (unrestricted, facet-less) memory.
    trait Put {
        fn put(
            &self,
            id: Uuid,
            scope: &str,
            project: Option<&str>,
            subject: Option<&str>,
            body: &str,
        );
        fn put_acl(
            &self,
            id: Uuid,
            acl_set: Option<i64>,
            facets: DocFacets,
            subject: &str,
            body: &str,
        );
    }

    impl Put for LexicalIndex {
        fn put(
            &self,
            id: Uuid,
            scope: &str,
            project: Option<&str>,
            subject: Option<&str>,
            body: &str,
        ) {
            self.upsert(&LexicalEntry {
                id,
                scope_key: scope.into(),
                project: project.map(str::to_string),
                subject: subject.map(str::to_string),
                content: body.into(),
                acl_set: None,
                facets: DocFacets::default(),
            })
            .unwrap();
        }

        fn put_acl(
            &self,
            id: Uuid,
            acl_set: Option<i64>,
            facets: DocFacets,
            subject: &str,
            body: &str,
        ) {
            self.upsert(&LexicalEntry {
                id,
                scope_key: "t".into(),
                project: Some("kb".into()),
                subject: Some(subject.into()),
                content: body.into(),
                acl_set,
                facets,
            })
            .unwrap();
        }
    }

    #[test]
    fn indexes_and_ranks_by_relevance() {
        let ix = idx();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        ix.put(
            a,
            "t",
            None,
            Some("adr-002"),
            "USearch was chosen over pgvector for the index",
        );
        ix.put(
            b,
            "t",
            None,
            Some("readme"),
            "A general overview of the project",
        );
        let hits = ix
            .search("t", None, "why usearch over pgvector", 10)
            .unwrap();
        assert_eq!(hits[0].0, a, "the matching document ranks first");
        assert!(hits[0].1 > 0.0, "scores are positive, larger = better");
    }

    #[test]
    fn identifiers_survive_tokenization() {
        // The whole point of `tokenchars '-_.'`: these must not shred into common words.
        let ix = idx();
        let target = Uuid::new_v4();
        let decoy = Uuid::new_v4();
        ix.put(
            target,
            "t",
            None,
            None,
            "Set ECPHORIA_STORAGE__DATA_DIR to change the data directory",
        );
        ix.put(
            decoy,
            "t",
            None,
            None,
            "The storage engine writes data to a directory on disk",
        );
        let hits = ix
            .search("t", None, "ECPHORIA_STORAGE__DATA_DIR", 10)
            .unwrap();
        assert_eq!(hits.len(), 1, "only the exact identifier matches: {hits:?}");
        assert_eq!(hits[0].0, target);

        let hits = ix.search("t", None, "ecphoria-core crate", 10).unwrap();
        assert!(
            hits.is_empty(),
            "hyphenated identifier is one term, not two"
        );
    }

    #[test]
    fn scope_partitions_are_isolated() {
        let ix = idx();
        let mine = Uuid::new_v4();
        ix.put(mine, "tenant-a", None, None, "shared secret plan");
        ix.put(Uuid::new_v4(), "tenant-b", None, None, "shared secret plan");
        let hits = ix
            .search("tenant-a", None, "shared secret plan", 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0, mine);
    }

    #[test]
    fn upsert_replaces_rather_than_duplicates() {
        let ix = idx();
        let id = Uuid::new_v4();
        ix.put(id, "t", None, None, "the original body");
        ix.put(id, "t", None, None, "a completely rewritten body");
        assert_eq!(ix.len(), 1);
        assert!(ix.search("t", None, "original", 10).unwrap().is_empty());
        assert_eq!(ix.search("t", None, "rewritten", 10).unwrap().len(), 1);
    }

    #[test]
    fn remove_and_clear() {
        let ix = idx();
        let id = Uuid::new_v4();
        ix.put(id, "t", None, None, "transient note");
        ix.remove(id).unwrap();
        assert!(ix.is_empty());
        assert!(ix.search("t", None, "transient", 10).unwrap().is_empty());

        ix.put(Uuid::new_v4(), "t", None, None, "another note");
        ix.clear().unwrap();
        assert!(ix.is_empty());
    }

    #[test]
    fn remove_batch_removes_only_the_named_ids() {
        let ix = idx();
        let (a, b, c) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        ix.put(a, "t", None, None, "alpha section");
        ix.put(b, "t", None, None, "beta section");
        ix.put(c, "t", None, None, "gamma section");

        // An id that was never indexed is a no-op, like `remove`.
        ix.remove_batch(&[a, c, Uuid::new_v4()]).unwrap();

        assert_eq!(ix.len(), 1);
        assert!(ix.search("t", None, "alpha", 10).unwrap().is_empty());
        assert!(ix.search("t", None, "gamma", 10).unwrap().is_empty());
        assert_eq!(ix.search("t", None, "beta", 10).unwrap().len(), 1);
        ix.remove_batch(&[]).unwrap();
        assert_eq!(ix.len(), 1);
    }

    #[test]
    fn query_operators_are_treated_as_literal_text() {
        // FTS5 would otherwise parse these as syntax and error or mis-rank.
        let ix = idx();
        let id = Uuid::new_v4();
        ix.put(id, "t", None, None, "the release notes mention a fix");
        for q in [
            "release OR notes",
            "release AND notes",
            "\"release\" NEAR notes",
            "release*",
            "(release notes)",
            "release -notes",
            "NOT release",
        ] {
            let hits = ix
                .search("t", None, q, 10)
                .expect("query must not error: {q}");
            assert_eq!(hits.len(), 1, "query {q:?} should match the one document");
        }
    }

    #[test]
    fn empty_and_stopword_only_queries_return_nothing() {
        let ix = idx();
        ix.put(Uuid::new_v4(), "t", None, None, "some content");
        assert!(ix.search("t", None, "", 10).unwrap().is_empty());
        assert!(ix.search("t", None, "   ", 10).unwrap().is_empty());
        assert!(ix.search("t", None, "the a of and", 10).unwrap().is_empty());
        assert!(ix.search("t", None, "!!! ??? ...", 10).unwrap().is_empty());
    }

    #[test]
    fn recall_does_not_degrade_with_corpus_size() {
        // The regression this module exists to prevent: the old lexical arm scanned a fixed
        // window ordered by importance/recency, so a document added early became unreachable once
        // enough newer memories existed. Here the needle is indexed *first*, then buried.
        let ix = idx();
        let needle = Uuid::new_v4();
        ix.put(
            needle,
            "t",
            None,
            Some("adr-007"),
            "we adopted quorum leases for shard handoff",
        );
        for i in 0..5_000 {
            ix.put(
                Uuid::new_v4(),
                "t",
                None,
                None,
                &format!("routine background compaction completed for partition {i}"),
            );
        }
        let hits = ix
            .search("t", None, "quorum leases shard handoff", 10)
            .unwrap();
        assert_eq!(
            hits[0].0, needle,
            "buried document is still rank 1 among 5001"
        );
    }

    fn set(ids: &[i64]) -> AclView {
        AclView::Allowed(ids.iter().copied().collect())
    }

    #[test]
    fn acl_is_enforced_while_enumerating_and_never_starves_the_result() {
        // 300 better-ranked documents the caller may NOT see, then 5 it may. A top-k-then-filter
        // (k = 5) would return nothing; enumeration continues past the denied rows.
        let ix = idx();
        for i in 0..300 {
            ix.put_acl(
                Uuid::new_v4(),
                Some(99),
                DocFacets::default(),
                &format!("secret/{i}"),
                "quorum quorum quorum quorum lease handoff",
            );
        }
        let mine: Vec<Uuid> = (0..5).map(|_| Uuid::new_v4()).collect();
        for (i, id) in mine.iter().enumerate() {
            ix.put_acl(
                *id,
                Some(1),
                DocFacets::default(),
                &format!("mine/{i}"),
                "quorum lease handoff padding words to rank lower than the secret ones",
            );
        }
        let open = Uuid::new_v4();
        ix.put_acl(
            open,
            None,
            DocFacets::default(),
            "open/0",
            "quorum lease handoff open page",
        );

        let f = SearchFilter::default();
        // Rust-side path (set list above the pushdown threshold) and SQL-side path agree.
        let mut big: Vec<i64> = (1000..1000 + ACL_SQL_PUSHDOWN_MAX as i64 + 10).collect();
        big.push(1);
        for view in [set(&[1]), set(&big)] {
            let r = ix
                .search_filtered("t", &f, &view, "quorum lease handoff", 6, 10_000)
                .unwrap();
            let ids: std::collections::HashSet<Uuid> = r.hits.iter().map(|h| h.0).collect();
            assert_eq!(r.hits.len(), 6, "5 permitted + 1 unrestricted: {r:?}");
            assert!(mine.iter().all(|m| ids.contains(m)) && ids.contains(&open));
            assert!(!r.ceiling_reached);
        }
        // Unrestricted-only caller sees exactly the one open page.
        let r = ix
            .search_filtered(
                "t",
                &f,
                &AclView::unrestricted_only(),
                "quorum lease handoff",
                6,
                10_000,
            )
            .unwrap();
        assert_eq!(r.hits.iter().map(|h| h.0).collect::<Vec<_>>(), vec![open]);
        // Bypass sees all of them (limit applies).
        let r = ix
            .search_filtered(
                "t",
                &f,
                &AclView::Bypass,
                "quorum lease handoff",
                400,
                10_000,
            )
            .unwrap();
        assert_eq!(r.hits.len(), 306);
    }

    #[test]
    fn examined_rows_ceiling_stops_the_enumeration_and_says_so() {
        let ix = idx();
        for i in 0..50 {
            ix.put_acl(
                Uuid::new_v4(),
                Some(99),
                DocFacets::default(),
                &format!("secret/{i}"),
                "ceiling ceiling ceiling probe",
            );
        }
        ix.put_acl(
            Uuid::new_v4(),
            None,
            DocFacets::default(),
            "open/0",
            "ceiling probe low rank text",
        );
        let f = SearchFilter::default();
        // Rust-side filtering (big set list) so denied rows are actually read and counted.
        let big: Vec<i64> = (1000..1000 + ACL_SQL_PUSHDOWN_MAX as i64 + 1).collect();
        let r = ix
            .search_filtered("t", &f, &set(&big), "ceiling probe", 5, 20)
            .unwrap();
        assert!(
            r.ceiling_reached,
            "the open page ranks below 50 denied rows"
        );
        assert_eq!(r.examined, 20);
        assert!(r.hits.is_empty());
        // With a high enough ceiling it is found.
        let r = ix
            .search_filtered("t", &f, &set(&big), "ceiling probe", 5, 1000)
            .unwrap();
        assert!(!r.ceiling_reached);
        assert_eq!(r.hits.len(), 1);
    }

    #[test]
    fn facets_project_and_path_are_filtered_in_sql() {
        use chrono::TimeZone;
        let ix = idx();
        let t = |d: u32| chrono::Utc.with_ymd_and_hms(2026, 11, d, 0, 0, 0).unwrap();
        let facets = |src: &str, c: &str, lang: &str, d: u32| DocFacets {
            source: Some(src.into()),
            container: Some(c.into()),
            lang: Some(lang.into()),
            modified_at: Some(t(d)),
        };
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let c = Uuid::new_v4();
        ix.put_acl(
            a,
            None,
            facets("confluence", "ENG", "fr", 10),
            "confluence/h/ENG/1#Intro",
            "rollback runbook",
        );
        ix.put_acl(
            b,
            None,
            facets("sharepoint", "OPS", "en", 20),
            "sharepoint/s/d/2#Intro",
            "rollback runbook",
        );
        ix.put_acl(c, None, DocFacets::default(), "plain", "rollback runbook");
        let f = |mut f: SearchFilter| {
            f.project = Some("kb".into());
            f
        };
        let run = |flt: SearchFilter| -> Vec<Uuid> {
            let mut v: Vec<Uuid> = ix
                .search_filtered("t", &flt, &AclView::Bypass, "rollback runbook", 10, 1000)
                .unwrap()
                .hits
                .into_iter()
                .map(|h| h.0)
                .collect();
            v.sort();
            v
        };
        let sorted = |mut v: Vec<Uuid>| {
            v.sort();
            v
        };
        assert_eq!(run(f(SearchFilter::default())), sorted(vec![a, b, c]));
        assert_eq!(
            run(SearchFilter {
                project: Some("other".into()),
                ..Default::default()
            }),
            Vec::<Uuid>::new()
        );
        assert_eq!(
            run(f(SearchFilter {
                sources: vec!["confluence".into()],
                ..Default::default()
            })),
            vec![a]
        );
        assert_eq!(
            run(f(SearchFilter {
                containers: vec!["OPS".into(), "ENG".into()],
                ..Default::default()
            })),
            sorted(vec![a, b])
        );
        assert_eq!(
            run(f(SearchFilter {
                langs: vec!["en".into()],
                ..Default::default()
            })),
            vec![b]
        );
        assert_eq!(
            run(f(SearchFilter {
                modified_after: Some(t(10)),
                ..Default::default()
            })),
            sorted(vec![a, b])
        );
        assert_eq!(
            run(f(SearchFilter {
                modified_after: Some(t(11)),
                modified_before: Some(t(21)),
                ..Default::default()
            })),
            vec![b]
        );
        assert_eq!(
            run(f(SearchFilter {
                modified_before: Some(t(10)),
                ..Default::default()
            })),
            Vec::<Uuid>::new()
        );
        assert_eq!(
            run(f(SearchFilter {
                path_prefix: Some("confluence/h/ENG/".into()),
                ..Default::default()
            })),
            vec![a]
        );
        assert_eq!(
            run(f(SearchFilter {
                path_prefix: Some("Intro".into()),
                ..Default::default()
            })),
            Vec::<Uuid>::new()
        );
    }

    #[test]
    fn set_acl_changes_visibility_without_reindexing_text() {
        let ix = idx();
        let id = Uuid::new_v4();
        ix.put_acl(id, Some(5), DocFacets::default(), "d/1", "needle haystack");
        let f = SearchFilter::default();
        let hit = |view: &AclView| {
            ix.search_filtered("t", &f, view, "needle", 5, 100)
                .unwrap()
                .hits
                .len()
        };
        assert_eq!(hit(&AclView::unrestricted_only()), 0);
        assert!(ix.set_acl(id, None).unwrap());
        assert_eq!(hit(&AclView::unrestricted_only()), 1);
        assert!(!ix.set_acl(Uuid::new_v4(), None).unwrap());
    }

    #[test]
    fn an_index_written_by_the_previous_layout_is_dropped_and_flagged_for_rebuild() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.fts.sqlite");
        {
            // The layout before ACLs: three columns, no user_version.
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE mem_docs (rowid INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
                                        scope TEXT NOT NULL, project TEXT);
                 CREATE VIRTUAL TABLE mem_fts USING fts5(subject, content,
                                        tokenize = \"porter unicode61 tokenchars '-_.'\");
                 INSERT INTO mem_docs(id, scope, project) VALUES('3f1c8f0e-0000-4000-8000-000000000001','t',NULL);
                 INSERT INTO mem_fts(rowid, subject, content) VALUES(1, '', 'legacy secret text');",
            )
            .unwrap();
        }
        let ix = LexicalIndex::open(&path).unwrap();
        assert!(ix.was_migrated(), "an outdated layout must be reported");
        assert!(
            ix.is_empty(),
            "stale entries (no ACL column) are not trusted"
        );
        // The new columns exist and work.
        let id = Uuid::new_v4();
        ix.put_acl(id, Some(3), DocFacets::default(), "d", "fresh text");
        assert_eq!(ix.len(), 1);
        drop(ix);
        // A second open of the current layout is not a migration.
        let ix = LexicalIndex::open(&path).unwrap();
        assert!(!ix.was_migrated());
        assert_eq!(ix.len(), 1);
        // A brand-new file is not one either.
        assert!(!LexicalIndex::in_memory().unwrap().was_migrated());
    }

    #[test]
    fn a_profile_change_empties_the_file_and_the_same_profile_keeps_it() {
        use crate::config::LexicalConfig;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.fts.sqlite");
        let cfg = |profile| LexicalConfig {
            profile,
            ..Default::default()
        };
        let a = Uuid::new_v4();
        {
            let ix = LexicalIndex::open_with(&path, &cfg(LexicalProfile::Default)).unwrap();
            ix.put(a, "t", None, Some("s"), "les factures du réseau");
            assert_eq!(ix.len(), 1);
        }
        // Same profile: kept as is.
        {
            let ix = LexicalIndex::open_with(&path, &cfg(LexicalProfile::Default)).unwrap();
            assert!(!ix.was_migrated());
            assert_eq!(ix.len(), 1);
        }
        // Another profile: dropped, to be refilled from the store.
        let ix = LexicalIndex::open_with(&path, &cfg(LexicalProfile::Multilingual)).unwrap();
        assert!(ix.was_migrated());
        assert_eq!(ix.len(), 0);
        ix.put(a, "t", None, Some("s"), "les factures du réseau");
        assert_eq!(ix.search("t", None, "facture", 5).unwrap().len(), 1);
        assert_eq!(ix.search("t", None, "reseaux", 5).unwrap().len(), 1);
        drop(ix);
        let ix = LexicalIndex::open_with(&path, &cfg(LexicalProfile::Multilingual)).unwrap();
        assert!(!ix.was_migrated());
        assert_eq!(ix.len(), 1);
    }

    #[test]
    fn a_layout_older_than_the_edge_punctuation_fix_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.fts.sqlite");
        LexicalIndex::open(&path)
            .unwrap()
            .put(Uuid::new_v4(), "t", None, None, "x y");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch("PRAGMA user_version = 2; DROP TABLE lex_meta;")
                .unwrap();
        }
        assert!(LexicalIndex::open(&path).unwrap().was_migrated());
    }

    #[test]
    fn a_sentence_final_word_is_indexed_without_its_full_stop() {
        let ix = idx();
        let a = Uuid::new_v4();
        ix.put(
            a,
            "t",
            None,
            None,
            "voir la facture. Puis (ecphoria-core), v1.2.3; PROJ-1234!",
        );
        for q in [
            "facture",
            "facture.",
            "ecphoria-core",
            "v1.2.3",
            "proj-1234",
        ] {
            assert_eq!(ix.search("t", None, q, 5).unwrap().len(), 1, "{q}");
        }
    }
}
