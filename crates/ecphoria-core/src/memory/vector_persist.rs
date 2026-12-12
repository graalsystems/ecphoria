//! Saving and loading the memory layer's vector index (`ScopedVectorIndex`).
//!
//! Rebuilding the index at boot means reading every embedding back from DuckDB, where it is
//! stored as JSON text, parsing it and re-inserting it into the HNSW graph: minutes per million
//! sections. A saved index is loaded in a fraction of that, but a file that is trusted blindly is
//! worse than a slow boot, so this module only ever hands back an index it has **verified**.
//!
//! ## On-disk layout (a directory, replaced atomically)
//!
//! ```text
//! <dir>/header.json   the commit record, written last
//! <dir>/p<N>.usearch  one USearch file per partition (scope)
//! <dir>/p<N>.keys     that partition's `u64 key -> uuid` map
//! ```
//!
//! The directory is written under `<dir>.tmp` and renamed into place, so a crash while saving
//! leaves either the previous complete save or none, never a half-written one.
//!
//! ## What is trusted and what is not
//!
//! The file holds **vectors and ids only**. The per-entry filter attributes (ACL set, project and
//! facets) are *not* saved: boot re-derives them from the DuckDB rows (the engine's
//! `reconcile_memory_index`), which is what keeps them from drifting. An entry loaded from the
//! file has no attributes until then, and a filtered search rejects a key whose attributes are
//! unknown, so nothing can be shown through a stale or missing attribute row.
//!
//! The header carries what must match for the file to be usable at all (format version, vector
//! dimension, scalar kind, metric, graph connectivity) and what lets boot check the files are
//! whole (sizes, counts). A `watermark_micros` records the newest `updated_at` DuckDB held when
//! the save started; the reconcile re-reads every row newer than it (minus a safety margin) and
//! diffs the id sets for rows added or removed since. Any refusal here is a rebuild, never an
//! error for the caller and never a silently stale index.

use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::semantic::{
    index_options, scalar_kind, EntryMetadata, ScopedVectorIndex, SemanticStore, HNSW_CONNECTIVITY,
};
use crate::config::VectorScalar;

/// Bumped whenever the layout above changes shape.
pub const FORMAT_VERSION: u32 = 1;
const KIND: &str = "ecphoria-memory-vectors";
const KEYS_MAGIC: &[u8; 8] = b"ECPHKEY1";
const HEADER_FILE: &str = "header.json";
/// Largest header read at boot; a header is a few hundred bytes plus one line per scope.
const HEADER_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// One partition's entry in the header.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SavedPartition {
    pub key: String,
    pub file: String,
    pub keys_file: String,
    /// Vectors in the USearch file.
    pub count: u64,
    /// Entries in the key map.
    pub keys_count: u64,
    pub usearch_bytes: u64,
    pub keys_bytes: u64,
    pub next_key: u64,
}

/// The commit record of a save.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SavedHeader {
    pub kind: String,
    pub format_version: u32,
    pub dimension: usize,
    pub scalar: String,
    pub metric: String,
    pub connectivity: usize,
    /// Entries across all partitions.
    pub count: u64,
    /// Newest `memories.updated_at` (microseconds since the epoch) when the save began. Rows
    /// written after it are re-read at boot.
    pub watermark_micros: i64,
    pub saved_at: String,
    pub partitions: Vec<SavedPartition>,
}

/// What a save wrote.
#[derive(Debug, Clone)]
pub struct SaveReport {
    pub entries: u64,
    pub partitions: usize,
    pub bytes: u64,
}

fn io_err(what: &str, e: impl std::fmt::Display) -> crate::Error {
    crate::Error::Storage(format!("vector index {what}: {e}"))
}

fn tmp_dir(dir: &Path) -> PathBuf {
    let mut s = dir.as_os_str().to_owned();
    s.push(".tmp");
    PathBuf::from(s)
}

fn old_dir(dir: &Path) -> PathBuf {
    let mut s = dir.as_os_str().to_owned();
    s.push(".old");
    PathBuf::from(s)
}

impl ScopedVectorIndex {
    /// Save the index under `dir` (replacing a previous save atomically).
    ///
    /// Each partition is saved under its own lock, so writes to one scope wait for that scope's
    /// file to be written and the others carry on. The id map of a partition is copied under the
    /// same lock as its graph, which is what makes the two agree.
    pub fn save_verified(&self, dir: &Path, watermark_micros: i64) -> crate::Result<SaveReport> {
        let tmp = tmp_dir(dir);
        let _ = std::fs::remove_dir_all(&tmp);
        let _ = std::fs::remove_dir_all(old_dir(dir));
        std::fs::create_dir_all(&tmp).map_err(|e| io_err("mkdir", e))?;

        let mut parts = Vec::new();
        let mut total = 0u64;
        let mut bytes = 0u64;
        let stores: Vec<(Arc<str>, Arc<SemanticStore>)> = self
            .partitions
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        for (n, (key, store)) in stores.into_iter().enumerate() {
            let file = format!("p{n}.usearch");
            let keys_file = format!("p{n}.keys");
            let usearch_path = tmp.join(&file);
            // Graph and key map under one lock: `upsert` fills the map under it too.
            let (count, pairs) = {
                let index = store.index.lock();
                let count = index.size() as u64;
                if count == 0 {
                    continue;
                }
                index
                    .save(&usearch_path.to_string_lossy())
                    .map_err(|e| io_err("save", e))?;
                // USearch does not sync what it writes. Without this, a power loss after the
                // rename can leave a file of the right length and the wrong content, which the
                // size check below would accept.
                std::fs::File::open(&usearch_path)
                    .and_then(|f| f.sync_all())
                    .map_err(|e| io_err("sync", e))?;
                let pairs: Vec<(u64, Uuid)> = store
                    .uuid_to_key
                    .iter()
                    .map(|e| (*e.value(), *e.key()))
                    .collect();
                (count, pairs)
            };
            let keys_path = tmp.join(&keys_file);
            let mut w = BufWriter::new(
                std::fs::File::create(&keys_path).map_err(|e| io_err("create keys", e))?,
            );
            w.write_all(KEYS_MAGIC)
                .map_err(|e| io_err("write keys", e))?;
            w.write_all(&(pairs.len() as u64).to_le_bytes())
                .map_err(|e| io_err("write keys", e))?;
            for (k, id) in &pairs {
                w.write_all(&k.to_le_bytes())
                    .and_then(|()| w.write_all(id.as_bytes()))
                    .map_err(|e| io_err("write keys", e))?;
            }
            w.flush().map_err(|e| io_err("write keys", e))?;
            w.get_ref().sync_all().map_err(|e| io_err("sync keys", e))?;
            drop(w);

            let usearch_bytes = std::fs::metadata(&usearch_path)
                .map_err(|e| io_err("stat", e))?
                .len();
            let keys_bytes = std::fs::metadata(&keys_path)
                .map_err(|e| io_err("stat", e))?
                .len();
            total += pairs.len() as u64;
            bytes += usearch_bytes + keys_bytes;
            parts.push(SavedPartition {
                key: key.to_string(),
                file,
                keys_file,
                count,
                keys_count: pairs.len() as u64,
                usearch_bytes,
                keys_bytes,
                next_key: store.next_key.load(Ordering::Relaxed),
            });
        }

        let header = SavedHeader {
            kind: KIND.into(),
            format_version: FORMAT_VERSION,
            dimension: self.dimension,
            scalar: self.scalar.as_str().into(),
            metric: "cos".into(),
            connectivity: HNSW_CONNECTIVITY,
            count: total,
            watermark_micros,
            saved_at: chrono::Utc::now().to_rfc3339(),
            partitions: parts,
        };
        let header_path = tmp.join(HEADER_FILE);
        let json = serde_json::to_vec(&header).map_err(|e| io_err("header", e))?;
        {
            let mut f = std::fs::File::create(&header_path).map_err(|e| io_err("header", e))?;
            f.write_all(&json).map_err(|e| io_err("header", e))?;
            f.sync_all().map_err(|e| io_err("header sync", e))?;
        }

        // Swap in: a crash between the two renames leaves no `dir` (=> a rebuild), never a mix.
        let old = old_dir(dir);
        if dir.exists() {
            std::fs::rename(dir, &old).map_err(|e| io_err("replace", e))?;
        }
        std::fs::rename(&tmp, dir).map_err(|e| io_err("replace", e))?;
        let _ = std::fs::remove_dir_all(&old);

        Ok(SaveReport {
            entries: total,
            partitions: header.partitions.len(),
            bytes: bytes + json.len() as u64,
        })
    }

    /// Load a saved index, refusing (with the reason) anything that is not whole and compatible.
    ///
    /// `Err` carries a human-readable reason: the caller logs it and rebuilds. No panic and no
    /// `unwrap` on the content of the files.
    pub fn load_verified(
        dir: &Path,
        dimension: usize,
        scalar: VectorScalar,
    ) -> Result<(Self, SavedHeader), String> {
        let header_path = dir.join(HEADER_FILE);
        let meta = std::fs::metadata(&header_path)
            .map_err(|e| format!("no usable header ({}): {e}", header_path.display()))?;
        if meta.len() > HEADER_MAX_BYTES {
            return Err(format!(
                "header is implausibly large ({} bytes)",
                meta.len()
            ));
        }
        let raw = std::fs::read(&header_path).map_err(|e| format!("header unreadable: {e}"))?;
        let header: SavedHeader =
            serde_json::from_slice(&raw).map_err(|e| format!("header unparseable: {e}"))?;
        if header.kind != KIND {
            return Err(format!(
                "not a memory vector index (kind {:?})",
                header.kind
            ));
        }
        if header.format_version != FORMAT_VERSION {
            return Err(format!(
                "format version {} (this build reads {FORMAT_VERSION})",
                header.format_version
            ));
        }
        if header.dimension != dimension {
            return Err(format!(
                "dimension {} on disk, {dimension} configured",
                header.dimension
            ));
        }
        if header.scalar != scalar.as_str() {
            return Err(format!(
                "scalar kind {} on disk, {} configured",
                header.scalar,
                scalar.as_str()
            ));
        }
        if header.metric != "cos" || header.connectivity != HNSW_CONNECTIVITY {
            return Err(format!(
                "graph parameters differ (metric {}, connectivity {})",
                header.metric, header.connectivity
            ));
        }
        let declared: u64 = header.partitions.iter().map(|p| p.keys_count).sum();
        if declared != header.count {
            return Err(format!(
                "header counts disagree ({declared} in partitions, {} total)",
                header.count
            ));
        }

        let loaded = Self::with_options(dimension, scalar);
        for p in &header.partitions {
            // File names come from the header: never follow a path out of the directory.
            if p.file.contains(['/', '\\']) || p.keys_file.contains(['/', '\\']) {
                return Err(format!("partition file name {:?} is not plain", p.file));
            }
            let usearch_path = dir.join(&p.file);
            let keys_path = dir.join(&p.keys_file);
            let usearch_len = std::fs::metadata(&usearch_path)
                .map_err(|e| format!("{} missing: {e}", p.file))?
                .len();
            let keys_len = std::fs::metadata(&keys_path)
                .map_err(|e| format!("{} missing: {e}", p.keys_file))?
                .len();
            if usearch_len != p.usearch_bytes {
                return Err(format!(
                    "{} is {usearch_len} bytes, the header says {} (truncated or replaced)",
                    p.file, p.usearch_bytes
                ));
            }
            // Checked: the count comes from the file, and a header must never make this overflow.
            let keys_expected = p
                .keys_count
                .checked_mul(24)
                .and_then(|n| n.checked_add(16))
                .ok_or_else(|| format!("{} declares an impossible count", p.keys_file))?;
            if keys_len != p.keys_bytes || keys_len != keys_expected {
                return Err(format!(
                    "{} is {keys_len} bytes, expected {keys_expected}",
                    p.keys_file
                ));
            }
            let path_str = usearch_path.to_string_lossy();
            let on_disk = usearch::Index::metadata(&path_str)
                .map_err(|e| format!("{} has no readable USearch header: {e}", p.file))?;
            if on_disk.dimensions != dimension as u64
                || on_disk.quantization != scalar_kind(scalar)
                || on_disk.multi
            {
                return Err(format!(
                    "{} was built with another shape ({} dims, {:?})",
                    p.file, on_disk.dimensions, on_disk.quantization
                ));
            }
            let index = usearch::Index::new(&index_options(dimension, scalar))
                .map_err(|e| format!("cannot create an index: {e}"))?;
            index
                .load(&path_str)
                .map_err(|e| format!("{} does not load: {e}", p.file))?;
            if index.size() as u64 != p.count {
                return Err(format!(
                    "{} holds {} vectors, the header says {}",
                    p.file,
                    index.size(),
                    p.count
                ));
            }

            // The key map.
            let mut r = BufReader::new(
                std::fs::File::open(&keys_path).map_err(|e| format!("{}: {e}", p.keys_file))?,
            );
            let mut magic = [0u8; 8];
            r.read_exact(&mut magic)
                .map_err(|e| format!("{}: {e}", p.keys_file))?;
            if &magic != KEYS_MAGIC {
                return Err(format!("{} has the wrong magic", p.keys_file));
            }
            let mut n = [0u8; 8];
            r.read_exact(&mut n)
                .map_err(|e| format!("{}: {e}", p.keys_file))?;
            if u64::from_le_bytes(n) != p.keys_count {
                return Err(format!(
                    "{} counts differently from the header",
                    p.keys_file
                ));
            }
            let entries: DashMap<u64, EntryMetadata> =
                DashMap::with_capacity(p.keys_count as usize);
            let uuid_to_key: DashMap<Uuid, u64> = DashMap::with_capacity(p.keys_count as usize);
            let mut max_key = 0u64;
            let mut buf = [0u8; 24];
            for _ in 0..p.keys_count {
                r.read_exact(&mut buf)
                    .map_err(|e| format!("{}: {e}", p.keys_file))?;
                let mut kb = [0u8; 8];
                kb.copy_from_slice(&buf[..8]);
                let key = u64::from_le_bytes(kb);
                let mut ib = [0u8; 16];
                ib.copy_from_slice(&buf[8..]);
                let id = Uuid::from_bytes(ib);
                // A key the graph does not hold (removed while the file was being written) is
                // not an entry; and a duplicate id means the file is not what it claims to be.
                if !index.contains(key) {
                    continue;
                }
                if uuid_to_key.insert(id, key).is_some() {
                    return Err(format!("{} lists an id twice", p.keys_file));
                }
                entries.insert(
                    key,
                    EntryMetadata {
                        id,
                        content: String::new(),
                        metadata: serde_json::Value::Null,
                    },
                );
                max_key = max_key.max(key);
            }
            // Graph keys with no id (the converse) cannot be reached by id and would take result
            // slots from real entries: take them out of the graph.
            if index.size() != entries.len() {
                let orphans = index.size() - entries.len().min(index.size());
                tracing::warn!(
                    partition = %p.key, orphans,
                    "saved vector index holds keys without an id; dropping them"
                );
                // The graph cannot enumerate keys cheaply; walk the key space instead.
                let mut dropped = 0usize;
                let mut k = 0u64;
                while dropped < orphans && k <= p.next_key.max(max_key + 1) {
                    if index.contains(k) && !entries.contains_key(&k) {
                        let _ = index.remove(k);
                        dropped += 1;
                    }
                    k += 1;
                }
            }

            let store = SemanticStore {
                index: Mutex::new(index),
                entries,
                uuid_to_key,
                attrs: DashMap::new(),
                members: Mutex::new(Default::default()),
                tuning: loaded.tuning_handle(),
                next_key: AtomicU64::new(p.next_key.max(max_key + 1)),
                dimension,
                scalar,
            };
            let key: Arc<str> = Arc::from(p.key.as_str());
            for e in store.uuid_to_key.iter() {
                loaded.id_partition.insert(*e.key(), key.clone());
            }
            loaded.partitions.insert(key, Arc::new(store));
        }
        Ok((loaded, header))
    }
}
