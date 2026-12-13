//! Boot, reconcile and save of the memory layer's vector index.
//!
//! The index is derived data. Its source of truth is the `memories` table of DuckDB, where each
//! embedding is stored as JSON; rebuilding from it parses millions of arrays, so a verified saved
//! copy (see [`crate::memory::vector_persist`]) is loaded when there is one. Either way the
//! index then goes through [`reconcile_memory_index`], which makes it agree with the table:
//!
//! - **attributes** (ACL set, project, facets, path) are always re-derived from the rows, never
//!   read from the file: that is what keeps a permission change made after the save, or by an
//!   in-place update that travelled without its vector, from being served stale;
//! - rows **added** since the save (not in the index) and rows **rewritten** since it (newer
//!   `updated_at` than the header's watermark, minus a safety margin) get their embedding read
//!   back and are (re)inserted;
//! - ids in the index that are no longer active rows (expired, superseded, deleted) are removed.
//!
//! With no usable file the same function runs against an empty index and simply adds everything.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use uuid::Uuid;

use super::EcphoriaEngine;
use crate::config::CoreConfig;
use crate::memory::cognition::MemoryStore;
use crate::memory::semantic::{ScopedVectorIndex, SemanticEntry};
use crate::memory::vector_persist::SaveReport;
use crate::Result;

/// Rows per keyset page while reconciling.
const PAGE: usize = 5_000;

/// What a reconcile did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    /// Rows read from DuckDB.
    pub scanned: usize,
    /// Rows whose vector was (re)inserted: new, or rewritten since the save.
    pub inserted: usize,
    /// Indexed ids that are no longer active rows, removed.
    pub removed: usize,
}

/// How the memory vector index was obtained at boot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorBoot {
    /// Loaded from a saved file, then reconciled.
    Loaded(ReconcileReport),
    /// Rebuilt from the table: no usable file (reason given).
    Rebuilt {
        reason: String,
        report: ReconcileReport,
    },
}

/// Directory of the saved memory vector index, or `None` when it is not persisted (in-memory
/// store, or `memory.vector.persist = false`).
pub(super) fn vector_dir(config: &CoreConfig) -> Option<PathBuf> {
    let v = &config.memory.vector;
    if !v.persist {
        return None;
    }
    let db = &config.memory.cognition.db_path;
    if db == ":memory:" || db.is_empty() {
        return None;
    }
    if !v.dir.is_empty() {
        return if v.dir == ":memory:" {
            None
        } else {
            Some(PathBuf::from(&v.dir))
        };
    }
    Some(std::path::Path::new(db).with_extension("vectors"))
}

/// Build the memory vector index for `config` and bring it in line with `store`.
pub(super) async fn boot_memory_index(
    config: &CoreConfig,
    store: &MemoryStore,
) -> (Arc<ScopedVectorIndex>, VectorBoot) {
    let dim = config.embedding.dimension;
    let scalar = config.memory.vector.scalar;
    let margin = config
        .memory
        .vector
        .replay_margin_secs
        .saturating_mul(1_000_000) as i64;
    let fresh = || Arc::new(ScopedVectorIndex::with_options(dim, scalar));

    let mut refusal: Option<String> = None;
    let mut loaded: Option<(Arc<ScopedVectorIndex>, i64)> = None;
    if let Some(dir) = vector_dir(config) {
        if dir.exists() {
            let d = dir.clone();
            let t0 = std::time::Instant::now();
            match tokio::task::spawn_blocking(move || {
                ScopedVectorIndex::load_verified(&d, dim, scalar)
            })
            .await
            {
                Ok(Ok((index, header))) => {
                    tracing::info!(
                        entries = header.count, partitions = header.partitions.len(),
                        scalar = %header.scalar, elapsed_ms = t0.elapsed().as_millis() as u64,
                        "loaded the saved memory vector index"
                    );
                    loaded = Some((Arc::new(index), header.watermark_micros));
                }
                Ok(Err(reason)) => {
                    tracing::warn!(
                        path = %dir.display(), %reason,
                        "saved memory vector index refused; rebuilding it from the store"
                    );
                    refusal = Some(reason);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "loading the saved vector index failed; rebuilding");
                    refusal = Some(format!("load task failed: {e}"));
                }
            }
        } else {
            refusal = Some("no saved index".into());
        }
    } else {
        refusal = Some("persistence is off for this store".into());
    }

    match loaded {
        Some((index, watermark)) => {
            let report = match reconcile_memory_index(store, &index, Some(watermark), margin).await
            {
                Ok(r) => r,
                Err(e) => {
                    // The loaded index may now be half-reconciled: do not serve it.
                    tracing::warn!(error = %e, "reconciling the saved vector index failed; rebuilding");
                    let index = fresh();
                    let report = reconcile_memory_index(store, &index, None, margin)
                        .await
                        .unwrap_or_else(|e| {
                            tracing::warn!(error = %e, "failed to rebuild memory index");
                            ReconcileReport::default()
                        });
                    return (
                        index,
                        VectorBoot::Rebuilt {
                            reason: format!("reconcile failed: {e}"),
                            report,
                        },
                    );
                }
            };
            tracing::info!(
                scanned = report.scanned,
                inserted = report.inserted,
                removed = report.removed,
                "reconciled the memory vector index with the store"
            );
            (index.clone(), VectorBoot::Loaded(report))
        }
        None => {
            let index = fresh();
            let report = reconcile_memory_index(store, &index, None, margin)
                .await
                .unwrap_or_else(|e| {
                    tracing::warn!(error = %e, "failed to rebuild memory index");
                    ReconcileReport::default()
                });
            if report.inserted > 0 {
                tracing::info!(
                    memories = report.inserted,
                    "rebuilt memory vector index from disk"
                );
            }
            (
                index,
                VectorBoot::Rebuilt {
                    reason: refusal.unwrap_or_default(),
                    report,
                },
            )
        }
    }
}

/// Make `index` agree with the active rows of `store` (see the module doc).
///
/// `watermark: None` means "trust nothing": every row's vector is read back (a rebuild when the
/// index is empty).
pub(super) async fn reconcile_memory_index(
    store: &MemoryStore,
    index: &ScopedVectorIndex,
    watermark: Option<i64>,
    margin_micros: i64,
) -> Result<ReconcileReport> {
    let mut report = ReconcileReport::default();
    let reload_after = watermark.map(|w| w.saturating_sub(margin_micros));
    // Reading every embedding is needed exactly when no row can be skipped.
    let read_all = reload_after.is_none();
    let mut seen: HashSet<Uuid> = HashSet::new();
    let mut after: Option<String> = None;
    loop {
        let (page, last) = store
            .vector_index_page(after.as_deref(), PAGE, read_all)
            .await?;
        let Some(last) = last else { break };
        after = Some(last);
        report.scanned += page.len();

        let mut pending = Vec::new();
        for row in page {
            if !read_all {
                seen.insert(row.id);
                let same_place = index
                    .partition_of(row.id)
                    .is_some_and(|p| *p == *row.scope_key);
                let rewritten = reload_after.is_some_and(|w| row.updated_micros > w);
                if same_place && !rewritten {
                    // Only the attributes can have moved; they are never trusted from a file.
                    index.update_attrs(row.id, row.attrs);
                    continue;
                }
                pending.push(row);
            } else {
                pending.push(row);
            }
        }
        if pending.is_empty() {
            continue;
        }
        let mut embeddings = if read_all {
            std::collections::HashMap::new()
        } else {
            let ids: Vec<Uuid> = pending.iter().map(|r| r.id).collect();
            store.embeddings_by_ids(&ids).await?
        };
        for row in pending {
            let embedding = match row.embedding {
                Some(e) => e,
                None => match embeddings.remove(&row.id) {
                    Some(e) => e,
                    None => continue,
                },
            };
            let entry = SemanticEntry {
                id: row.id,
                content: String::new(),
                embedding,
                metadata: serde_json::Value::Null,
            };
            // A vector of the wrong width (a model change without a re-embed) is skipped, as the
            // write path does: the row stays searchable by keyword.
            if index
                .upsert_with_attrs(&row.scope_key, &entry, row.attrs)
                .await
                .is_ok()
            {
                report.inserted += 1;
            }
        }
    }
    if !read_all {
        let gone: Vec<Uuid> = index
            .ids()
            .into_iter()
            .filter(|id| !seen.contains(id))
            .collect();
        for id in gone {
            index.delete(id).await?;
            report.removed += 1;
        }
    }
    Ok(report)
}

impl EcphoriaEngine {
    /// How the memory vector index was obtained at boot.
    pub fn vector_boot(&self) -> &VectorBoot {
        &self.vector_boot
    }

    /// Memory vector searches answered since start: `(exact scans, graph walks)`. A caller that
    /// can see at most `memory.vector.exact_scan_below` vectors takes the exact path.
    pub fn vector_search_counts(&self) -> (u64, u64) {
        (
            self.memory_index.exact_searches(),
            self.memory_index.graph_searches(),
        )
    }

    /// Replace the in-memory index with a rebuild from the table (after a restore replaced it).
    pub(super) async fn rebuild_memory_index(&self) -> Result<ReconcileReport> {
        // The saved copy describes the table that was just replaced: a crash before the next save
        // must rebuild, not reconcile against rows whose `updated_at` went back in time.
        self.invalidate_saved_vectors();
        self.memory_index.clear();
        reconcile_memory_index(&self.memory_store, &self.memory_index, None, 0).await
    }

    /// Write the memory vector index to its directory now. `Ok(None)` when it is not persisted
    /// or nothing changed since the last save.
    pub async fn persist_memory_index(&self) -> Result<Option<SaveReport>> {
        let Some(dir) = vector_dir(&self.config) else {
            return Ok(None);
        };
        let before = self.memory_index.mutations();
        if before == self.vector_saved_mutations.load(Ordering::Relaxed)
            && dir.join("header.json").exists()
        {
            return Ok(None);
        }
        let watermark = self.memory_store.max_updated_micros().await?;
        let replaced_before = self.memory_index.replaced();
        let index = self.memory_index.clone();
        let t0 = std::time::Instant::now();
        let report = tokio::task::spawn_blocking(move || index.save_verified(&dir, watermark))
            .await
            .map_err(|e| crate::Error::Internal(anyhow::anyhow!("vector save join: {e}")))??;
        self.vector_saved_mutations.store(before, Ordering::Relaxed);
        *self.vector_saved_at.lock() = std::time::Instant::now();
        // A vector was replaced while the file was being written: it may hold the old one.
        if self.memory_index.replaced() != replaced_before {
            self.invalidate_saved_vectors();
        }
        tracing::info!(
            entries = report.entries,
            partitions = report.partitions,
            bytes = report.bytes,
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "saved the memory vector index"
        );
        Ok(Some(report))
    }

    /// Remove the saved index's commit record: the next boot rebuilds instead of trusting it.
    fn invalidate_saved_vectors(&self) {
        if let Some(dir) = vector_dir(&self.config) {
            let _ = std::fs::remove_file(dir.join("header.json"));
        }
    }

    /// A saved copy of the graph keeps the vector an id had when it was written, and the rows
    /// cannot say it changed (a re-embedding does not touch `updated_at`). So the first time an
    /// indexed id gets a *different* vector after a save, the saved file is invalidated: a crash
    /// from here on rebuilds, and the next save (a clean shutdown at the latest) writes a new one.
    pub(super) fn note_vector_replacements(&self) {
        let now = self.memory_index.replaced();
        if now != self.vector_replaced_seen.swap(now, Ordering::Relaxed) {
            self.invalidate_saved_vectors();
        }
    }

    /// Save the memory vector index if it is due: it changed, and either `save_after_writes`
    /// writes accumulated or `save_interval_secs` elapsed since the last save. Cheap to call
    /// often (the server calls it every few seconds).
    pub async fn persist_memory_index_if_due(&self) -> Result<Option<SaveReport>> {
        let cfg = &self.config.memory.vector;
        let changed = self
            .memory_index
            .mutations()
            .saturating_sub(self.vector_saved_mutations.load(Ordering::Relaxed));
        if changed == 0 {
            return Ok(None);
        }
        let by_count = cfg.save_after_writes > 0 && changed >= cfg.save_after_writes;
        let by_time = cfg.save_interval_secs > 0
            && self.vector_saved_at.lock().elapsed().as_secs() >= cfg.save_interval_secs;
        if by_count || by_time {
            self.persist_memory_index().await
        } else {
            Ok(None)
        }
    }

    /// Everything a clean shutdown should leave behind: the event semantic index (as
    /// [`Self::persist`]), the memory vector index, and the lexical index's "complete as of this
    /// fingerprint" marker. Call it once nothing writes any more (after the gateway stopped).
    pub async fn persist_for_shutdown(&self) -> Result<()> {
        self.persist().await?;
        if self.lexical_file_backed {
            // Computed after the save: no write is in flight, so it describes what the index holds.
            match self.memory_store.lexical_fingerprint().await {
                Ok(fp) => {
                    if let Err(e) = self.lexical_index.set_clean_marker(&fp) {
                        tracing::warn!(error = %e, "could not mark the lexical index complete");
                    }
                }
                Err(e) => tracing::warn!(error = %e, "could not fingerprint the memory store"),
            }
        }
        Ok(())
    }
}
