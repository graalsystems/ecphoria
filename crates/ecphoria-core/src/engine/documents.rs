//! The documents API of the engine: batch ingest, permissions, expiry, prune, search, read, stats.
//!
//! A document is a set of **sections** — one memory (`mem_type = "chunk"`) per heading-addressed
//! piece, subject `path#Heading > Sub`. Everything here is expressed as *plans*: a function that
//! reads the store and returns the rows that would have to be written, and a thin wrapper that
//! applies them locally. The cluster leader calls the plan, ships the rows through **one** Raft
//! `MemoryUpsert` and lets every node apply them; nothing here needs a new log entry type.
//!
//! ## What a path is
//!
//! The document path is the part of a section's subject before the first `#`. Subjects are
//! normalised (whitespace collapsed, lower-cased) like every subject, so **path identity is
//! case-insensitive** in the store; the path as the client wrote it is kept in
//! `metadata.doc_path` and is what hits, reads and `unknown_paths` return.
//!
//! ## Visibility
//!
//! Every read takes the caller's [`AclView`]. A document the view does not permit is
//! indistinguishable from one that does not exist.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};

use super::*;
use crate::ingest::chunk::{chunk_markdown, Chunk, ChunkOptions};
use crate::memory::acl::{normalize_principals, DocFacets};
use crate::memory::cognition::{normalize_subject, DocumentStats};

/// Documents per batch call. Above it the call is refused as a whole.
pub const MAX_DOCUMENTS_PER_BATCH: usize = 500;
/// Hits per search, at most.
pub const MAX_DOCUMENT_HITS: usize = 20;
/// Characters of a hit's excerpt, at most.
pub const EXCERPT_CHARS: usize = 600;
/// The widest candidate window a document search will ask the retriever for while looking for
/// enough document-derived, label-matching hits.
const SEARCH_WIDEN_CAP: usize = 2_000;

/// The facets of a document as the API states them.
#[derive(Debug, Clone, Default)]
pub struct DocumentFacetsIn {
    pub source: Option<String>,
    pub container: Option<String>,
    pub title: Option<String>,
    pub url: Option<String>,
    pub author: Option<String>,
    pub labels: Vec<String>,
    pub mime: Option<String>,
    pub lang: Option<String>,
    pub modified_at: Option<DateTime<Utc>>,
}

/// One document of a batch.
#[derive(Debug, Clone, Default)]
pub struct DocumentBatchItem {
    pub path: String,
    pub content: String,
    /// Valid-time of this version (e.g. the source's modification date).
    pub valid_from: Option<DateTime<Utc>>,
    /// `None` = unrestricted, `Some([])` = nobody.
    pub acl: Option<Vec<String>>,
    pub facets: DocumentFacetsIn,
    /// Extra metadata merged under the facets (facets win on a clash).
    pub metadata: serde_json::Value,
}

/// A document that could not be ingested; the rest of the batch is unaffected.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DocumentError {
    pub path: String,
    pub error: String,
}

/// What a batch would write (see [`EcphoriaEngine::document_plan_batch`]).
#[derive(Debug, Default)]
pub struct DocumentBatchPlan {
    pub results: Vec<DocumentIngestResult>,
    pub errors: Vec<DocumentError>,
    /// The rows to write, grouped by document so a caller that has to split the write keeps a
    /// document's rows (the superseded version and its successor) together.
    pub groups: Vec<Vec<MemoryRow>>,
}

impl DocumentBatchPlan {
    /// Every row, in order.
    pub fn rows(&self) -> impl Iterator<Item = &MemoryRow> {
        self.groups.iter().flatten()
    }
}

/// The outcome of an applied batch.
#[derive(Debug, Default, serde::Serialize)]
pub struct DocumentBatchOutcome {
    pub results: Vec<DocumentIngestResult>,
    pub errors: Vec<DocumentError>,
}

/// Retrieval constraints of a document search / read.
#[derive(Debug, Clone, Default)]
pub struct DocumentFilters {
    pub sources: Vec<String>,
    pub containers: Vec<String>,
    pub langs: Vec<String>,
    /// Matched against `metadata.labels` (any of).
    pub labels: Vec<String>,
    pub modified_after: Option<DateTime<Utc>>,
    pub modified_before: Option<DateTime<Utc>>,
    pub path_prefix: Option<String>,
}

impl DocumentFilters {
    fn to_search_filter(&self, project: &str) -> SearchFilter {
        SearchFilter {
            project: Some(project.to_string()),
            sources: self.sources.clone(),
            containers: self.containers.clone(),
            langs: self.langs.clone(),
            modified_after: self.modified_after,
            modified_before: self.modified_before,
            // Subjects are normalised; so is the prefix they are compared with.
            path_prefix: self
                .path_prefix
                .as_deref()
                .filter(|p| !p.is_empty())
                .map(normalize_subject),
        }
    }
}

/// One search hit.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DocumentHit {
    pub path: String,
    /// The heading trail (`Heading > Sub`), empty for a preamble.
    pub section: String,
    pub ordinal: usize,
    pub excerpt: String,
    pub score: f32,
    pub title: Option<String>,
    pub url: Option<String>,
    pub source: Option<String>,
    pub container: Option<String>,
    pub modified_at: Option<String>,
}

/// A document search answer.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DocumentSearch {
    /// `hybrid` when a vector arm took part, else `lexical`.
    pub mode: &'static str,
    pub hits: Vec<DocumentHit>,
}

/// A document read back.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DocumentRead {
    pub path: String,
    pub title: Option<String>,
    pub url: Option<String>,
    pub markdown: String,
    /// The heading trails of the whole document, in order.
    pub sections: Vec<String>,
}

/// `POST /documents/acl` outcome.
#[derive(Debug, Default, serde::Serialize)]
pub struct DocumentAclOutcome {
    pub updated: usize,
    pub unknown_paths: Vec<String>,
}

fn micros(t: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(t.timestamp_micros()).unwrap_or(t)
}

fn rfc3339(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

fn meta_str(m: &Memory, key: &str) -> Option<String> {
    m.metadata
        .get(key)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// The document path as the client wrote it (falls back to the subject's path part).
fn doc_path_of(m: &Memory) -> String {
    meta_str(m, "doc_path").unwrap_or_else(|| {
        m.subject
            .as_deref()
            .map(|s| s.split('#').next().unwrap_or(s).to_string())
            .unwrap_or_default()
    })
}

/// The heading trail of a section, original case.
fn section_of(m: &Memory) -> String {
    heading_trail(m)
}

fn heading_trail(m: &Memory) -> String {
    m.metadata
        .get("heading_path")
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(" > ")
        })
        .unwrap_or_default()
}

fn ordinal_of(m: &Memory) -> usize {
    m.metadata
        .get("ordinal")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as usize
}

fn labels_of(m: &Memory) -> Vec<String> {
    m.metadata
        .get("labels")
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// A section's text without the heading trail the chunker prefixes for retrieval.
fn body_of(m: &Memory) -> &str {
    let section = heading_trail(m);
    if section.is_empty() {
        return m.content.as_str();
    }
    m.content
        .strip_prefix(&format!("{section}\n\n"))
        .unwrap_or(m.content.as_str())
}

fn is_section(m: &Memory, project: &str) -> bool {
    // An empty `project` is "no project" (the legacy single-document route): it matches the
    // project-less sections, never the ones of a named project.
    m.mem_type == "chunk" && m.project.as_deref().unwrap_or("") == project
}

/// Why a document path is not acceptable, if it is not.
fn path_problem(path: &str) -> Option<&'static str> {
    if path.trim().is_empty() {
        Some("path is empty")
    } else if path.contains('#') {
        Some("path must not contain `#` (it separates the document from its section)")
    } else if path.contains('\n') || path.contains('\r') {
        Some("path must not contain a line break")
    } else {
        None
    }
}

/// Truncate to at most `max` characters (never inside a character).
fn truncate_chars(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((i, _)) => s[..i].to_string(),
        None => s.to_string(),
    }
}

impl EcphoriaEngine {
    // ── Embedding ────────────────────────────────────────────────────────────

    /// Embed `texts` in provider-sized batches. A failed batch leaves its slots `None` (the
    /// sections are then BM25-only, loudly) rather than failing the write.
    async fn embed_batch_best_effort(&self, texts: &[String]) -> Vec<Option<Vec<f32>>> {
        let Some(provider) = self.embedding.as_ref() else {
            return vec![None; texts.len()];
        };
        let size = self.config.embedding.batch_size.max(1);
        let mut out: Vec<Option<Vec<f32>>> = Vec::with_capacity(texts.len());
        for chunk in texts.chunks(size) {
            match provider.embed_documents(chunk).await {
                Ok(vs) if vs.len() == chunk.len() => out.extend(vs.into_iter().map(Some)),
                _ => {
                    metrics::counter!("ecphoria_memory_embed_failures_total", "op" => "ingest")
                        .increment(chunk.len() as u64);
                    tracing::warn!(
                        batch = chunk.len(),
                        "batch embedding failed — sections stored without vectors (search degraded to BM25)"
                    );
                    out.extend(std::iter::repeat_n(None, chunk.len()));
                }
            }
        }
        out
    }

    // ── Reads of what is stored ──────────────────────────────────────────────

    /// The active sections of one document of `project`, in ordinal order.
    async fn document_sections(
        &self,
        scope: &MemoryScope,
        project: &str,
        path: &str,
    ) -> Result<Vec<Memory>> {
        let mut found: Vec<Memory> = self
            .memory_store
            .find_active_by_document(scope, path)
            .await?
            .into_iter()
            .filter(|m| is_section(m, project))
            .collect();
        found.sort_by_key(ordinal_of);
        Ok(found)
    }

    /// The audience and facets a document currently carries, read from its active sections, or
    /// `None` when the document does not exist (no active section for that scope + project +
    /// path). Used by the content-only legacy route, which cannot state an audience itself and
    /// must therefore keep the one the document has.
    ///
    /// Sections of one document share their ACL and facets (every write path sets them per
    /// document), so the first section in ordinal order speaks for the document. No [`AclView`]
    /// is involved: this is the writer's own re-ingest, not a read served to a caller.
    pub async fn document_current_audience(
        &self,
        scope: &MemoryScope,
        project: &str,
        path: &str,
    ) -> Result<Option<(Option<Vec<String>>, DocumentFacetsIn)>> {
        if path_problem(path).is_some() {
            return Ok(None);
        }
        let sections = self.document_sections(scope, project, path).await?;
        let Some(first) = sections.first() else {
            return Ok(None);
        };
        let facets = DocumentFacetsIn {
            source: first.facets.source.clone(),
            container: first.facets.container.clone(),
            title: meta_str(first, "title"),
            url: meta_str(first, "url"),
            author: meta_str(first, "author"),
            labels: labels_of(first),
            mime: meta_str(first, "mime"),
            lang: first.facets.lang.clone(),
            modified_at: first.facets.modified_at,
        };
        Ok(Some((first.acl.clone(), facets)))
    }

    // ── Batch ingest ─────────────────────────────────────────────────────────

    /// Decide what a batch of documents changes, **without writing anything**.
    ///
    /// For each document: chunk it, compare each section with the active one at the same subject
    /// (unchanged text is *confirmed*; changed text *supersedes*; a new section is *inserted*; a
    /// section that vanished is *expired*), and let a confirmed section whose ACL, facets or
    /// metadata moved be rewritten **in place** — same row id, no new version, vector untouched.
    /// A reload of an unchanged document yields no rows at all. Only sections whose text is new
    /// are embedded.
    ///
    /// An empty `project` means "no project": sections are stored without one (the legacy
    /// single-document route sends none; the batch route always names one).
    ///
    /// A document that is invalid is reported in `errors` and costs the others nothing. A path
    /// that occurs twice in one batch (compared as the store compares it: case-folded) is an error
    /// for its second occurrence, because planning is read-only and could not see the first.
    pub async fn document_plan_batch(
        &self,
        scope: &MemoryScope,
        project: &str,
        target_chars: Option<usize>,
        docs: Vec<DocumentBatchItem>,
    ) -> Result<DocumentBatchPlan> {
        let mut opts = ChunkOptions::default();
        if let Some(n) = target_chars.filter(|n| *n > 0) {
            opts.target_chars = n;
            opts.max_chars = opts.max_chars.max(n * 2);
        }

        struct Prepared {
            item: DocumentBatchItem,
            inputs: Vec<MemoryInput>,
            previous: Vec<Memory>,
            /// Active rows under the path, for the per-section contradiction lookup.
            under_path: Vec<Memory>,
            /// Index into the flat list of texts to embed, per input (`None` = no embedding needed).
            embed_slot: Vec<Option<usize>>,
        }

        let mut plan = DocumentBatchPlan::default();
        let mut prepared: Vec<Prepared> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut to_embed: Vec<String> = Vec::new();

        // What is already stored under these documents, read once for the whole batch.
        let paths: Vec<String> = docs
            .iter()
            .filter(|d| path_problem(&d.path).is_none())
            .map(|d| d.path.clone())
            .collect();
        let mut stored = self
            .memory_store
            .find_active_by_documents(scope, &paths)
            .await?;

        for item in docs {
            if let Some(why) = path_problem(&item.path) {
                plan.errors.push(DocumentError {
                    path: item.path.clone(),
                    error: why.into(),
                });
                continue;
            }
            if item.content.trim().is_empty() {
                plan.errors.push(DocumentError {
                    path: item.path.clone(),
                    error: "content is empty".into(),
                });
                continue;
            }
            if let Some(acl) = &item.acl {
                if acl.iter().any(|p| p.trim().is_empty()) {
                    plan.errors.push(DocumentError {
                        path: item.path.clone(),
                        error: "acl contains an empty principal".into(),
                    });
                    continue;
                }
            }
            if !(item.metadata.is_null() || item.metadata.is_object()) {
                plan.errors.push(DocumentError {
                    path: item.path.clone(),
                    error: "metadata must be an object".into(),
                });
                continue;
            }
            if !seen.insert(normalize_subject(&item.path)) {
                plan.errors.push(DocumentError {
                    path: item.path.clone(),
                    error: "path occurs twice in this batch (paths compare case-insensitively)"
                        .into(),
                });
                continue;
            }

            let acl = item.acl.as_deref().map(normalize_principals);
            let facets = DocFacets {
                source: item.facets.source.clone().filter(|s| !s.is_empty()),
                container: item.facets.container.clone().filter(|s| !s.is_empty()),
                lang: item.facets.lang.clone().filter(|s| !s.is_empty()),
                modified_at: item.facets.modified_at.map(micros),
            };
            let valid_from = item.valid_from.map(micros);

            let mut chunks = chunk_markdown(&item.content, &opts);
            if chunks.is_empty() {
                // Only headings: no body text to cut sections from. The document still exists, so
                // it is kept as one section (its own text) rather than silently dropped — a loader
                // counting documents would otherwise see a permanent drift.
                let title = item
                    .content
                    .lines()
                    .find_map(|l| {
                        l.trim()
                            .strip_prefix('#')
                            .map(|t| t.trim_start_matches('#'))
                    })
                    .map(|t| t.trim().to_string())
                    .filter(|t| !t.is_empty());
                chunks.push((
                    Chunk {
                        heading_path: title.into_iter().collect(),
                        text: item.content.trim().to_string(),
                        ordinal: 0,
                    },
                    0,
                ));
            }

            // Every active row under this path (any kind, any project), newest first: the lookup
            // for each section's contradiction check is answered from it too.
            let under_path: Vec<Memory> = stored
                .remove(&normalize_subject(&item.path))
                .unwrap_or_default();
            let previous: Vec<Memory> = {
                let mut v: Vec<Memory> = under_path
                    .iter()
                    .filter(|m| is_section(m, project))
                    .cloned()
                    .collect();
                // `find_active_by_document` ordered by subject.
                v.sort_by(|a, b| a.subject.cmp(&b.subject));
                v
            };
            let existing: HashMap<&str, &str> = previous
                .iter()
                .filter_map(|m| Some((m.subject.as_deref()?, m.content.as_str())))
                .collect();

            let mut inputs = Vec::with_capacity(chunks.len());
            let mut embed_slot = Vec::with_capacity(chunks.len());
            for (chunk, part) in &chunks {
                let subject = chunk.subject(&item.path, Some(*part));
                let key = normalize_subject(&subject);
                let unchanged = existing
                    .get(key.as_str())
                    .is_some_and(|c| c.trim() == chunk.text.trim());
                embed_slot.push(if unchanged || self.embedding.is_none() {
                    None
                } else {
                    to_embed.push(chunk.text.clone());
                    Some(to_embed.len() - 1)
                });

                let mut meta = match item.metadata.clone() {
                    serde_json::Value::Object(o) => o,
                    _ => serde_json::Map::new(),
                };
                for (k, v) in [
                    ("title", item.facets.title.as_ref()),
                    ("url", item.facets.url.as_ref()),
                    ("author", item.facets.author.as_ref()),
                    ("mime", item.facets.mime.as_ref()),
                ] {
                    match v.filter(|s| !s.is_empty()) {
                        Some(s) => {
                            meta.insert(k.into(), s.clone().into());
                        }
                        None => {
                            meta.remove(k);
                        }
                    }
                }
                if item.facets.labels.is_empty() {
                    meta.remove("labels");
                } else {
                    meta.insert("labels".into(), item.facets.labels.clone().into());
                }
                meta.insert("doc_path".into(), item.path.clone().into());
                meta.entry("provenance").or_insert_with(
                    || serde_json::json!({"source": "document", "ref": item.path.clone()}),
                );
                meta.insert("heading_path".into(), chunk.heading_path.clone().into());
                meta.insert("ordinal".into(), chunk.ordinal.into());
                inputs.push(MemoryInput {
                    scope: scope.clone(),
                    subject: Some(subject),
                    content: chunk.text.clone(),
                    importance: None,
                    source_event_ids: vec![],
                    metadata: serde_json::Value::Object(meta),
                    mem_type: Some("chunk".into()),
                    valid_from,
                    project: (!project.is_empty()).then(|| project.to_string()),
                    acl: acl.clone(),
                    facets: facets.clone(),
                });
            }
            prepared.push(Prepared {
                item,
                inputs,
                previous,
                under_path,
                embed_slot,
            });
        }

        let mut vectors = self.embed_batch_best_effort(&to_embed).await;

        for p in prepared {
            let Prepared {
                item,
                inputs,
                previous,
                under_path,
                embed_slot,
            } = p;
            let produced: HashSet<String> = inputs
                .iter()
                .filter_map(|i| i.subject.as_deref())
                .map(normalize_subject)
                .collect();
            let mut result = DocumentIngestResult {
                path: item.path.clone(),
                chunks: inputs.len(),
                ..Default::default()
            };
            let mut rows: Vec<MemoryRow> = Vec::new();
            let mut failed: Option<String> = None;
            for (input, slot) in inputs.into_iter().zip(embed_slot) {
                let embedding = slot.and_then(|i| vectors.get_mut(i).and_then(Option::take));
                // The active rows of exactly this (scope, subject, project), as
                // `find_active_by_subject` would return them.
                let subject = input.subject.as_deref().map(normalize_subject);
                let known: Vec<Memory> = under_path
                    .iter()
                    .filter(|m| {
                        m.subject.as_deref() == subject.as_deref()
                            && m.project.as_deref() == input.project.as_deref()
                    })
                    .cloned()
                    .collect();
                match self.memory_plan_hinted(input, embedding, Some(known)).await {
                    Ok((add, planned)) => {
                        match add.outcome {
                            MemoryOutcome::Inserted | MemoryOutcome::Conflict => {
                                result.inserted += 1
                            }
                            MemoryOutcome::Superseded | MemoryOutcome::Merged => {
                                result.superseded += 1
                            }
                            MemoryOutcome::Confirmed => {
                                result.confirmed += 1;
                                if !planned.is_empty() {
                                    result.updated += 1;
                                }
                            }
                        }
                        rows.extend(planned);
                    }
                    Err(crate::Error::Validation(msg)) => {
                        failed = Some(msg);
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
            if let Some(msg) = failed {
                plan.errors.push(DocumentError {
                    path: item.path,
                    error: msg,
                });
                continue;
            }
            // Sweep: sections that vanished from the source.
            let now = Utc::now();
            for mut m in previous {
                if m.subject.as_deref().is_some_and(|s| !produced.contains(s)) {
                    m.state = MemoryState::Expired;
                    m.valid_to = Some(now);
                    m.updated_at = now;
                    result.removed += 1;
                    rows.push(MemoryRow {
                        memory: m,
                        embedding: None,
                    });
                }
            }
            plan.results.push(result);
            plan.groups.push(rows);
        }
        Ok(plan)
    }

    /// Write the rows of a plan to this node (single-node path; a cluster leader proposes them
    /// through Raft instead and every node applies them).
    pub async fn document_apply_rows(&self, rows: Vec<MemoryRow>) -> Result<u64> {
        self.memory_apply_rows_batch(rows).await
    }

    /// [`Self::document_plan_batch`] + apply, on this node.
    pub async fn document_ingest_batch(
        &self,
        scope: &MemoryScope,
        project: &str,
        target_chars: Option<usize>,
        docs: Vec<DocumentBatchItem>,
    ) -> Result<DocumentBatchOutcome> {
        let plan = self
            .document_plan_batch(scope, project, target_chars, docs)
            .await?;
        let DocumentBatchPlan {
            results,
            errors,
            groups,
        } = plan;
        self.memory_apply_rows_batch(groups.into_iter().flatten().collect())
            .await?;
        Ok(DocumentBatchOutcome { results, errors })
    }

    // ── Permissions ──────────────────────────────────────────────────────────

    /// Rows that give every active section of each path the new ACL. No text changes, no vector
    /// is carried (the apply path keeps the stored one). Returns the rows and, per request path,
    /// the number of sections it covers (`0` = unknown document).
    pub async fn document_set_acl_plan(
        &self,
        scope: &MemoryScope,
        project: &str,
        updates: &[(String, Option<Vec<String>>)],
    ) -> Result<(Vec<MemoryRow>, Vec<usize>)> {
        let now = Utc::now();
        let mut rows = Vec::new();
        let mut covered = Vec::with_capacity(updates.len());
        let mut done: HashSet<String> = HashSet::new();
        for (path, acl) in updates {
            let acl = acl.as_deref().map(normalize_principals);
            let sections = if path_problem(path).is_some() {
                Vec::new()
            } else {
                self.document_sections(scope, project, path).await?
            };
            covered.push(sections.len());
            // The same document twice in one request: the first wins, the rest cover nothing new.
            if !done.insert(normalize_subject(path)) {
                continue;
            }
            for mut m in sections {
                if m.acl != acl {
                    m.acl = acl.clone();
                    m.updated_at = now;
                    rows.push(MemoryRow {
                        memory: m,
                        embedding: None,
                    });
                }
            }
        }
        Ok((rows, covered))
    }

    /// Change the permissions of whole documents, in place, on this node.
    pub async fn document_set_acl(
        &self,
        scope: &MemoryScope,
        project: &str,
        updates: &[(String, Option<Vec<String>>)],
    ) -> Result<DocumentAclOutcome> {
        let (rows, covered) = self.document_set_acl_plan(scope, project, updates).await?;
        self.memory_apply_rows_batch(rows).await?;
        Ok(acl_outcome(updates, &covered))
    }

    // ── Expiry ───────────────────────────────────────────────────────────────

    /// Rows that expire every active section of each path, and how many sections that is.
    pub async fn document_expire_plan(
        &self,
        scope: &MemoryScope,
        project: &str,
        paths: &[String],
    ) -> Result<(Vec<MemoryRow>, usize)> {
        let now = Utc::now();
        let mut rows = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for path in paths {
            if path_problem(path).is_some() || !seen.insert(normalize_subject(path)) {
                continue;
            }
            for mut m in self.document_sections(scope, project, path).await? {
                m.state = MemoryState::Expired;
                m.valid_to = Some(now);
                m.updated_at = now;
                rows.push(MemoryRow {
                    memory: m,
                    embedding: None,
                });
            }
        }
        let n = rows.len();
        Ok((rows, n))
    }

    /// Expire documents (their sections stay in history), on this node.
    pub async fn document_expire(
        &self,
        scope: &MemoryScope,
        project: &str,
        paths: &[String],
    ) -> Result<usize> {
        let (rows, n) = self.document_expire_plan(scope, project, paths).await?;
        self.memory_apply_rows_batch(rows).await?;
        Ok(n)
    }

    // ── Prune ────────────────────────────────────────────────────────────────

    /// Rows that expire the documents of `project` that are not in `keep_paths`, restricted to
    /// those under `path_prefix` when one is given. Returns the rows (one per section).
    ///
    /// With a prefix the caller prunes one container at a time and the rest of the project is
    /// never a candidate. Without one the whole project is — the caller must say so (the gateway
    /// refuses a request that names neither).
    pub async fn document_prune_plan(
        &self,
        scope: &MemoryScope,
        project: &str,
        keep_paths: &[String],
        path_prefix: Option<&str>,
    ) -> Result<Vec<MemoryRow>> {
        let keep: HashSet<String> = keep_paths.iter().map(|p| normalize_subject(p)).collect();
        let prefix = path_prefix.filter(|p| !p.is_empty()).map(normalize_subject);
        let now = Utc::now();
        Ok(self
            .memory_store
            .list_project_chunks(scope, project)
            .await?
            .into_iter()
            .filter(|m| {
                m.subject
                    .as_deref()
                    .map(|s| s.split_once('#').map_or(s, |(p, _)| p))
                    .is_some_and(|path| {
                        !keep.contains(path)
                            && prefix.as_deref().is_none_or(|pre| path.starts_with(pre))
                    })
            })
            .map(|mut m| {
                m.state = MemoryState::Expired;
                m.valid_to = Some(now);
                m.updated_at = now;
                MemoryRow {
                    memory: m,
                    embedding: None,
                }
            })
            .collect())
    }

    /// [`Self::document_prune_plan`] + apply; returns the sections expired.
    pub async fn document_prune_scoped(
        &self,
        scope: &MemoryScope,
        project: &str,
        keep_paths: &[String],
        path_prefix: Option<&str>,
    ) -> Result<usize> {
        let rows = self
            .document_prune_plan(scope, project, keep_paths, path_prefix)
            .await?;
        let n = rows.len();
        self.memory_apply_rows_batch(rows).await?;
        Ok(n)
    }

    // ── Search ───────────────────────────────────────────────────────────────

    /// Hybrid retrieval over the document sections of `project` the caller may see.
    ///
    /// The ACL, project, facets and path prefix are filtered **inside** the retriever (before
    /// candidates). Two predicates are not: that a hit is a document section at all (a project
    /// can also hold ordinary memories) and `labels`, which live in metadata. Those are applied
    /// to the retriever's answer, and the window is **widened** (×4, up to a cap) until `k`
    /// survivors are found or the retriever has nothing left — so a rare label cannot silently
    /// turn a request for 5 hits into 2.
    ///
    /// A query that matches nothing returns no hits (the memory API's importance/recency fallback
    /// is not an answer to a document question).
    pub async fn document_search(
        &self,
        scope: &MemoryScope,
        project: &str,
        query: &str,
        k: usize,
        view: &AclView,
        filters: &DocumentFilters,
    ) -> Result<DocumentSearch> {
        let k = k.clamp(1, MAX_DOCUMENT_HITS);
        let filter = filters.to_search_filter(project);
        let mode = if self.embedding.is_some() && !self.memory_index.is_empty() {
            "hybrid"
        } else {
            "lexical"
        };
        if query.trim().is_empty() {
            return Ok(DocumentSearch { mode, hits: vec![] });
        }
        let mut window = (k * 4).max(40);
        let hits = loop {
            let (found, matched) = self
                .memory_search_inner(query, scope, window, &filter, None, view)
                .await?;
            if !matched {
                break Vec::new();
            }
            let exhausted = found.len() < window;
            let kept: Vec<MemoryHit> = found
                .into_iter()
                .filter(|h| is_section(&h.memory, project))
                .filter(|h| {
                    filters.labels.is_empty()
                        || labels_of(&h.memory)
                            .iter()
                            .any(|l| filters.labels.contains(l))
                })
                .collect();
            if kept.len() >= k || exhausted || window >= SEARCH_WIDEN_CAP {
                break kept.into_iter().take(k).collect();
            }
            window = (window * 4).min(SEARCH_WIDEN_CAP);
        };
        Ok(DocumentSearch {
            mode,
            hits: hits
                .into_iter()
                .map(|h| {
                    let m = &h.memory;
                    DocumentHit {
                        path: doc_path_of(m),
                        section: section_of(m),
                        ordinal: ordinal_of(m),
                        excerpt: truncate_chars(body_of(m), EXCERPT_CHARS),
                        score: h.score,
                        title: meta_str(m, "title"),
                        url: meta_str(m, "url"),
                        source: m.facets.source.clone(),
                        container: m.facets.container.clone(),
                        modified_at: m.facets.modified_at.map(rfc3339),
                    }
                })
                .collect(),
        })
    }

    // ── Read ─────────────────────────────────────────────────────────────────

    /// One document (or one of its sections) as Markdown; `None` when it does not exist, when the
    /// view may not see it, or when it does not match `filters` (sources, containers, languages,
    /// dates, labels, path prefix: the same predicates as a search) — the three are the same
    /// answer, so a caller scoped by filters cannot read by path what it could not have found.
    ///
    /// The sections are re-assembled in ordinal order with each heading written once (a section
    /// that was split for size is several rows under one heading). Heading levels are the depth
    /// of the trail: a `###` that followed a `#` directly is read back as `##`.
    pub async fn document_read(
        &self,
        scope: &MemoryScope,
        project: &str,
        path: &str,
        section: Option<&str>,
        view: &AclView,
        filters: &DocumentFilters,
    ) -> Result<Option<DocumentRead>> {
        if path_problem(path).is_some() {
            return Ok(None);
        }
        let filter = filters.to_search_filter(project);
        let all: Vec<Memory> = self
            .document_sections(scope, project, path)
            .await?
            .into_iter()
            .filter(|m| view.permits_acl(m.acl.as_deref()))
            .filter(|m| {
                filter.matches_facets(m.project.as_deref(), &m.facets, m.subject.as_deref())
            })
            .filter(|m| {
                filters.labels.is_empty() || labels_of(m).iter().any(|l| filters.labels.contains(l))
            })
            .collect();
        if all.is_empty() {
            return Ok(None);
        }
        let mut sections: Vec<String> = Vec::new();
        for m in &all {
            let s = section_of(m);
            if sections.last() != Some(&s) {
                sections.push(s);
            }
        }
        let selected: Vec<&Memory> = match section.map(str::trim).filter(|s| !s.is_empty()) {
            None => all.iter().collect(),
            Some(wanted) => {
                let wanted_n = normalize_subject(wanted);
                let hit: Vec<&Memory> = all
                    .iter()
                    .filter(|m| normalize_subject(&section_of(m)) == wanted_n)
                    .collect();
                if hit.is_empty() {
                    return Ok(None);
                }
                hit
            }
        };
        let mut markdown = String::new();
        let mut last: Option<String> = None;
        for m in selected {
            let trail = section_of(m);
            if last.as_deref() != Some(trail.as_str()) {
                if !markdown.is_empty() {
                    markdown.push_str("\n\n");
                }
                if !trail.is_empty() {
                    let depth = trail.matches(" > ").count() + 1;
                    let title = trail.rsplit(" > ").next().unwrap_or(&trail);
                    markdown.push_str(&format!("{} {title}\n\n", "#".repeat(depth.min(6))));
                }
                last = Some(trail);
            } else {
                markdown.push_str("\n\n");
            }
            markdown.push_str(body_of(m).trim());
        }
        markdown.push('\n');
        let first = &all[0];
        Ok(Some(DocumentRead {
            path: doc_path_of(first),
            title: meta_str(first, "title"),
            url: meta_str(first, "url"),
            markdown,
            sections,
        }))
    }

    // ── Stats ────────────────────────────────────────────────────────────────

    /// Counts over the active documents of `project` that `view` may see (see [`DocumentStats`]).
    pub async fn document_stats(
        &self,
        scope: &MemoryScope,
        project: &str,
        view: &AclView,
    ) -> Result<DocumentStats> {
        self.memory_store.document_stats(scope, project, view).await
    }
}

/// Fold the per-path section counts of a set-ACL plan into the API outcome.
pub fn acl_outcome(
    updates: &[(String, Option<Vec<String>>)],
    covered: &[usize],
) -> DocumentAclOutcome {
    let mut out = DocumentAclOutcome::default();
    let mut seen: HashSet<String> = HashSet::new();
    for ((path, _), n) in updates.iter().zip(covered) {
        if *n == 0 {
            out.unknown_paths.push(path.clone());
        } else if seen.insert(normalize_subject(path)) {
            out.updated += n;
        }
    }
    out
}
