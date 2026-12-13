//! The saved memory vector index and the lexical clean marker, end to end: what boot trusts,
//! what it refuses, and that a refusal costs a rebuild and nothing else.
//!
//! Every test reopens a real file-backed engine in a temporary directory.

use super::*;
use crate::config::{CoreConfig, VectorScalar};
use crate::memory::acl::{AclView, SearchFilter};
use crate::memory::semantic::EntryAttrs;
use std::collections::HashSet;
use std::path::PathBuf;

const T: &str = "acme";
const DIM: usize = 8;

/// A deterministic bag-of-words embedder: texts sharing words land close together.
struct WordEmbedding;

#[async_trait::async_trait]
impl crate::embedding::EmbeddingProvider for WordEmbedding {
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| embed_words(t)).collect())
    }
    fn dimension(&self) -> usize {
        DIM
    }
    fn model_name(&self) -> &str {
        "words-test"
    }
}

fn embed_words(text: &str) -> Vec<f32> {
    let mut v = vec![0.05_f32; DIM];
    for w in text.split_whitespace() {
        // The first letter picks the axis: distinct initials are distinct directions.
        let h = w.bytes().next().unwrap_or(0) as usize;
        v[h % DIM] += 1.0;
    }
    v
}

fn cfg(dir: &std::path::Path) -> CoreConfig {
    let p = |f: &str| dir.join(f).to_string_lossy().to_string();
    let mut c = CoreConfig::in_memory();
    c.memory.episodic.db_path = p("episodic.duckdb");
    c.memory.state.db_path = p("state.db");
    c.memory.cognition.db_path = p("mem.duckdb");
    c.runtime.db_path = p("runtime.db");
    c.memory.semantic.index_dir = p("vectors");
    c.embedding.dimension = DIM;
    // Rows here are written milliseconds before the save: no margin, or all of them would be
    // re-read (that behaviour has its own test).
    c.memory.vector.replay_margin_secs = 0;
    c
}

async fn open(c: CoreConfig) -> EcphoriaEngine {
    let mut e = EcphoriaEngine::new(c).await.unwrap();
    e.set_embedding_for_test(Arc::new(WordEmbedding));
    e
}

fn scope() -> MemoryScope {
    MemoryScope::tenant(T)
}

fn principals(p: &[&str]) -> Vec<String> {
    p.iter().map(|s| s.to_string()).collect()
}

async fn add(e: &EcphoriaEngine, subject: &str, text: &str, acl: Option<&[&str]>) -> uuid::Uuid {
    let mut input = MemoryInput::new(scope(), text).with_subject(subject);
    if let Some(a) = acl {
        input = input.with_acl(principals(a));
    }
    e.memory_add(input).await.unwrap().memory.id
}

/// Ids the vector arm returns for `q` under a caller holding `held` (empty = anonymous).
async fn vector_hits(e: &EcphoriaEngine, q: &str, held: &[&str]) -> HashSet<uuid::Uuid> {
    let view = e.acl_view(T, &principals(held));
    e.memory_index_search(
        &embed_words(q),
        &scope(),
        20,
        &SearchFilter::default(),
        &view,
    )
    .await
    .unwrap()
    .into_iter()
    .map(|h| h.memory.id)
    .collect()
}

fn vectors_dir(dir: &std::path::Path) -> PathBuf {
    dir.join("mem.vectors")
}

fn rebuilt_because(e: &EcphoriaEngine) -> String {
    match e.vector_boot() {
        VectorBoot::Rebuilt { reason, .. } => reason.clone(),
        other => panic!("expected a rebuild, got {other:?}"),
    }
}

fn loaded_report(e: &EcphoriaEngine) -> ReconcileReport {
    match e.vector_boot() {
        VectorBoot::Loaded(r) => r.clone(),
        other => panic!("expected the saved index to load, got {other:?}"),
    }
}

/// A store with an open row and a restricted one, saved, and the ids.
async fn saved(dir: &std::path::Path) -> (uuid::Uuid, uuid::Uuid) {
    let e = open(cfg(dir)).await;
    let open_id = add(&e, "kb/open", "quorum lease handoff open", None).await;
    let secret = add(
        &e,
        "kb/secret",
        "quorum lease handoff secret",
        Some(&["group:hr"]),
    )
    .await;
    assert!(e.persist_memory_index().await.unwrap().is_some());
    (open_id, secret)
}

#[tokio::test]
async fn a_saved_index_round_trips_with_the_same_hits_and_the_same_acl_filtering() {
    let tmp = tempfile::tempdir().unwrap();
    let (open_id, secret) = saved(tmp.path()).await;

    let e = open(cfg(tmp.path())).await;
    let r = loaded_report(&e);
    assert_eq!((r.inserted, r.removed, r.scanned), (0, 0, 2), "{r:?}");
    assert_eq!(e.memory_index.len(), 2);
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &[]).await,
        HashSet::from([open_id]),
        "anonymous: unrestricted rows only"
    );
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &["group:hr"]).await,
        HashSet::from([open_id, secret])
    );
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &["group:other"]).await,
        HashSet::from([open_id])
    );
}

#[tokio::test]
async fn a_loaded_entry_has_no_attributes_until_the_reconcile_gives_it_some() {
    // The file carries ids and vectors only; attributes come from the rows, so a filtered search
    // on a freshly loaded index (before any reconcile) must show nothing restricted or unknown.
    let tmp = tempfile::tempdir().unwrap();
    saved(tmp.path()).await;
    let (loaded, _) =
        ScopedVectorIndex::load_verified(&vectors_dir(tmp.path()), DIM, VectorScalar::F32).unwrap();
    assert_eq!(loaded.len(), 2);
    let view = AclView::unrestricted_only();
    let f = SearchFilter::default();
    let vf = crate::memory::semantic::VectorFilter::new(&view, &f);
    let key = crate::memory::cognition::scope_partition_key(&scope());
    let hits = loaded
        .search_with_filter(&key, &embed_words("quorum lease handoff"), 10, &vf)
        .await
        .unwrap();
    assert!(hits.is_empty(), "unknown attributes fail closed");
}

#[tokio::test]
async fn a_truncated_file_a_bad_header_or_another_version_means_a_rebuild() {
    // Each case damages a fresh save differently; each must boot, rebuild, and answer the same.
    type Damage = Box<dyn Fn(&std::path::Path)>;
    let cases: Vec<(&str, Damage)> = vec![
        (
            "truncated graph",
            Box::new(|d| {
                let f = d.join("p0.usearch");
                let len = std::fs::metadata(&f).unwrap().len();
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&f)
                    .unwrap()
                    .set_len(len / 2)
                    .unwrap();
            }),
        ),
        (
            "truncated key map",
            Box::new(|d| {
                let f = d.join("p0.keys");
                let len = std::fs::metadata(&f).unwrap().len();
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&f)
                    .unwrap()
                    .set_len(len - 5)
                    .unwrap();
            }),
        ),
        (
            "missing partition file",
            Box::new(|d| std::fs::remove_file(d.join("p0.usearch")).unwrap()),
        ),
        (
            "garbage header",
            Box::new(|d| std::fs::write(d.join("header.json"), b"{not json").unwrap()),
        ),
        (
            "empty header",
            Box::new(|d| std::fs::write(d.join("header.json"), b"").unwrap()),
        ),
        (
            "another format version",
            Box::new(|d| {
                let raw = std::fs::read_to_string(d.join("header.json")).unwrap();
                let edited = raw.replace("\"format_version\":1", "\"format_version\":99");
                assert_ne!(raw, edited);
                std::fs::write(d.join("header.json"), edited).unwrap();
            }),
        ),
        (
            "a partition name that leaves the directory",
            Box::new(|d| {
                let raw = std::fs::read_to_string(d.join("header.json")).unwrap();
                let edited = raw.replace("\"p0.usearch\"", "\"../mem.duckdb\"");
                assert_ne!(raw, edited);
                std::fs::write(d.join("header.json"), edited).unwrap();
            }),
        ),
    ];
    for (name, damage) in cases {
        let tmp = tempfile::tempdir().unwrap();
        let (open_id, secret) = saved(tmp.path()).await;
        damage(&vectors_dir(tmp.path()));

        let e = open(cfg(tmp.path())).await;
        let reason = rebuilt_because(&e);
        assert!(!reason.is_empty(), "{name}: a reason is logged");
        assert_eq!(e.memory_index.len(), 2, "{name}: rebuilt from the rows");
        assert_eq!(
            vector_hits(&e, "quorum lease handoff", &[]).await,
            HashSet::from([open_id]),
            "{name}"
        );
        assert_eq!(
            vector_hits(&e, "quorum lease handoff", &["group:hr"]).await,
            HashSet::from([open_id, secret]),
            "{name}"
        );
    }
}

#[tokio::test]
async fn rows_written_after_the_save_are_found_after_a_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let (open_id, _) = saved(tmp.path()).await;
    let later = {
        let e = open(cfg(tmp.path())).await;
        // Written after the save, never saved: the process "crashes" here.
        add(&e, "kb/later", "quorum lease handoff later", None).await
    };
    let e = open(cfg(tmp.path())).await;
    let r = loaded_report(&e);
    assert_eq!(
        r.inserted, 1,
        "only the row written after the save is replayed: {r:?}"
    );
    assert_eq!(r.removed, 0);
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &[]).await,
        HashSet::from([open_id, later])
    );
}

#[tokio::test]
async fn rows_expired_after_the_save_are_not_served_after_a_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let (open_id, secret) = saved(tmp.path()).await;
    {
        let e = open(cfg(tmp.path())).await;
        e.memory_expire(&[open_id]).await.unwrap();
    }
    let e = open(cfg(tmp.path())).await;
    let r = loaded_report(&e);
    assert_eq!(r.removed, 1, "{r:?}");
    assert!(!e.memory_index.contains(open_id));
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &["group:hr"]).await,
        HashSet::from([secret])
    );
}

#[tokio::test]
async fn a_permission_changed_after_the_save_is_effective_after_a_restart() {
    // The new ACL travels without its vector (an in-place update), and the saved file carries no
    // attributes: boot must re-derive them from the row, or it would serve the old audience.
    let tmp = tempfile::tempdir().unwrap();
    let (open_id, secret) = saved(tmp.path()).await;
    {
        let e = open(cfg(tmp.path())).await;
        // Widen the secret to everyone, and restrict the open one.
        let plan_widen = e
            .memory_store
            .get(secret)
            .await
            .unwrap()
            .map(|mut m| {
                m.acl = None;
                m
            })
            .unwrap();
        let plan_narrow = e
            .memory_store
            .get(open_id)
            .await
            .unwrap()
            .map(|mut m| {
                m.acl = Some(principals(&["group:legal"]));
                m
            })
            .unwrap();
        let embeddings = e
            .memory_store
            .embeddings_by_ids(&[open_id, secret])
            .await
            .unwrap();
        for m in [plan_widen, plan_narrow] {
            let emb = embeddings[&m.id].clone();
            e.memory_store.upsert_raw(&m, Some(&emb)).await.unwrap();
        }
    }
    let e = open(cfg(tmp.path())).await;
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &[]).await,
        HashSet::from([secret]),
        "anonymous now sees only what is unrestricted today"
    );
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &["group:legal"]).await,
        HashSet::from([open_id, secret])
    );
}

#[tokio::test]
async fn rows_stamped_just_before_the_save_are_read_again_within_the_margin() {
    let tmp = tempfile::tempdir().unwrap();
    let mut c = cfg(tmp.path());
    c.memory.vector.replay_margin_secs = 3600;
    {
        let e = open(c.clone()).await;
        add(&e, "kb/a", "alpha one", None).await;
        add(&e, "kb/b", "beta two", None).await;
        e.persist_memory_index().await.unwrap().unwrap();
    }
    let e = open(c).await;
    assert_eq!(loaded_report(&e).inserted, 2, "both are inside the margin");
    assert_eq!(
        e.memory_index.len(),
        2,
        "re-reading a row replaces it, it does not duplicate it"
    );
}

/// Same words, different directions: what a model change does to every vector.
struct OtherModel;

#[async_trait::async_trait]
impl crate::embedding::EmbeddingProvider for OtherModel {
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(texts
            .iter()
            .map(|t| {
                let mut v = embed_words(t);
                v.reverse();
                v
            })
            .collect())
    }
    fn dimension(&self) -> usize {
        DIM
    }
    fn model_name(&self) -> &str {
        "other-test"
    }
}

#[tokio::test]
async fn a_reembedding_after_the_save_invalidates_it_so_a_crash_cannot_serve_old_vectors() {
    // A re-embedding keeps `updated_at`, so no row says its vector moved: the saved file must be
    // thrown away the moment a vector is replaced, not detected later.
    let tmp = tempfile::tempdir().unwrap();
    let (open_id, _) = saved(tmp.path()).await;
    assert!(vectors_dir(tmp.path()).join("header.json").exists());
    {
        let mut e = EcphoriaEngine::new(cfg(tmp.path())).await.unwrap();
        e.set_embedding_for_test(Arc::new(OtherModel));
        assert_eq!(e.memory_reembed(100).await.unwrap(), 2);
        assert!(
            !vectors_dir(tmp.path()).join("header.json").exists(),
            "the commit record is gone as soon as a vector changed"
        );
        // ... and the process dies here, without a save.
    }
    let mut e = EcphoriaEngine::new(cfg(tmp.path())).await.unwrap();
    assert!(matches!(e.vector_boot(), VectorBoot::Rebuilt { .. }));
    e.set_embedding_for_test(Arc::new(OtherModel));
    // The rebuilt index holds the new vectors: a query in the new model's space finds the row.
    let mut q = embed_words("quorum lease handoff open");
    q.reverse();
    let view = e.acl_view(T, &[]);
    let hits = e
        .memory_index_search(&q, &scope(), 1, &SearchFilter::default(), &view)
        .await
        .unwrap();
    assert_eq!(hits[0].memory.id, open_id);
    assert!(hits[0].score > 0.99, "{}", hits[0].score);
}

#[tokio::test]
async fn a_reembedding_that_changes_nothing_keeps_the_saved_file() {
    let tmp = tempfile::tempdir().unwrap();
    saved(tmp.path()).await;
    let e = open(cfg(tmp.path())).await;
    assert_eq!(e.memory_reembed(100).await.unwrap(), 2);
    assert!(vectors_dir(tmp.path()).join("header.json").exists());
}

#[tokio::test]
async fn a_scalar_kind_or_dimension_change_rebuilds() {
    let tmp = tempfile::tempdir().unwrap();
    let (open_id, _) = saved(tmp.path()).await;

    let mut c = cfg(tmp.path());
    c.memory.vector.scalar = VectorScalar::F16;
    let e = open(c.clone()).await;
    assert!(
        rebuilt_because(&e).contains("scalar"),
        "{:?}",
        e.vector_boot()
    );
    assert_eq!(e.memory_index.scalar(), VectorScalar::F16);
    assert!(vector_hits(&e, "quorum lease handoff", &[])
        .await
        .contains(&open_id));
    // The new kind is what the next save carries, and it is trusted by the next boot.
    e.persist_memory_index().await.unwrap().unwrap();
    drop(e);
    let e = open(c).await;
    assert!(
        matches!(e.vector_boot(), VectorBoot::Loaded(_)),
        "{:?}",
        e.vector_boot()
    );

    // Dimension: an index of another width is refused (the rows keep their old width, so they
    // are skipped rather than corrupting the graph).
    let tmp = tempfile::tempdir().unwrap();
    saved(tmp.path()).await;
    let mut c = cfg(tmp.path());
    c.embedding.dimension = DIM * 2;
    let e = EcphoriaEngine::new(c).await.unwrap();
    assert!(
        rebuilt_because(&e).contains("dimension"),
        "{:?}",
        e.vector_boot()
    );
}

#[tokio::test]
async fn the_save_is_skipped_when_nothing_changed_and_redone_when_something_did() {
    let tmp = tempfile::tempdir().unwrap();
    let e = open(cfg(tmp.path())).await;
    add(&e, "kb/a", "alpha beta", None).await;
    assert!(e.persist_memory_index().await.unwrap().is_some());
    assert!(
        e.persist_memory_index().await.unwrap().is_none(),
        "nothing changed"
    );
    add(&e, "kb/b", "gamma delta", None).await;
    let r = e.persist_memory_index().await.unwrap().unwrap();
    assert_eq!(r.entries, 2);
}

#[tokio::test]
async fn the_periodic_save_is_driven_by_writes_or_time() {
    let tmp = tempfile::tempdir().unwrap();
    let mut c = cfg(tmp.path());
    c.memory.vector.save_after_writes = 3;
    c.memory.vector.save_interval_secs = 0;
    let e = open(c).await;
    add(&e, "kb/a", "alpha", None).await;
    assert!(e.persist_memory_index_if_due().await.unwrap().is_none());
    add(&e, "kb/b", "beta", None).await;
    add(&e, "kb/c", "gamma", None).await;
    assert!(e.persist_memory_index_if_due().await.unwrap().is_some());
    assert!(!vectors_dir(tmp.path())
        .join("header.json")
        .metadata()
        .is_err());
}

#[tokio::test]
async fn persistence_off_never_writes_and_never_loads() {
    let tmp = tempfile::tempdir().unwrap();
    let mut c = cfg(tmp.path());
    c.memory.vector.persist = false;
    let e = open(c).await;
    add(&e, "kb/a", "alpha", None).await;
    assert!(e.persist_memory_index().await.unwrap().is_none());
    assert!(!vectors_dir(tmp.path()).exists());
}

// ── The lexical index ────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_lexical_index_is_kept_after_a_clean_shutdown_and_rebuilt_otherwise() {
    let tmp = tempfile::tempdir().unwrap();
    {
        let e = open(cfg(tmp.path())).await;
        add(&e, "kb/a", "quorum lease handoff", None).await;
        add(&e, "kb/b", "snapshot install restore", None).await;
        e.persist_for_shutdown().await.unwrap();
    }
    // Clean shutdown, nothing moved: kept.
    {
        let e = open(cfg(tmp.path())).await;
        assert_eq!(e.lexical_boot(), &LexicalBoot::Current);
        assert_eq!(e.lexical_index.len(), 2);
        // The marker was consumed at boot: this run ends without a clean shutdown...
        add(&e, "kb/c", "late arrival token", None).await;
    }
    // ...so the next boot cannot trust the file and refills it, and finds the late row.
    {
        let e = open(cfg(tmp.path())).await;
        match e.lexical_boot() {
            LexicalBoot::Rebuilt { reason, rows } => {
                assert!(reason.contains("marker"), "{reason}");
                assert_eq!(*rows, 3);
            }
            other => panic!("expected a rebuild after an unclean stop, got {other:?}"),
        }
        e.persist_for_shutdown().await.unwrap();
    }
    // The watermark moved while the process was down: rebuilt even though the marker exists.
    {
        let e = open(cfg(tmp.path())).await;
        assert_eq!(e.lexical_boot(), &LexicalBoot::Current);
        e.persist_for_shutdown().await.unwrap();
    }
    {
        // Another process (or a restore) changed the table behind the index's back.
        let store = MemoryStore::open(&tmp.path().join("mem.duckdb"), 1).unwrap();
        let mut m = store
            .all_active(10)
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        m.content = "rewritten behind the index".into();
        m.version += 1;
        m.updated_at += chrono::Duration::seconds(5);
        store.upsert_raw(&m, None).await.unwrap();
    }
    let e = open(cfg(tmp.path())).await;
    match e.lexical_boot() {
        LexicalBoot::Rebuilt { reason, .. } => assert!(reason.contains("changed"), "{reason}"),
        other => panic!("expected a rebuild, got {other:?}"),
    }
}

#[tokio::test]
async fn a_changed_lexical_profile_rebuilds_even_after_a_clean_shutdown() {
    let tmp = tempfile::tempdir().unwrap();
    {
        let e = open(cfg(tmp.path())).await;
        add(&e, "kb/a", "facture reçue", None).await;
        e.persist_for_shutdown().await.unwrap();
    }
    let mut c = cfg(tmp.path());
    c.memory.lexical.profile = crate::memory::lexical_ml::LexicalProfile::Multilingual;
    let e = open(c).await;
    match e.lexical_boot() {
        LexicalBoot::Rebuilt { reason, .. } => assert!(reason.contains("profile"), "{reason}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(e.lexical_index.len(), 1);
}

#[tokio::test]
async fn the_keyset_rebuild_covers_more_than_one_page_without_skips_or_repeats() {
    let tmp = tempfile::tempdir().unwrap();
    let e = open(cfg(tmp.path())).await;
    let n = 40;
    let mut ids = HashSet::new();
    for i in 0..n {
        ids.insert(
            add(
                &e,
                &format!("kb/doc{i}"),
                &format!("token{i} common words"),
                None,
            )
            .await,
        );
    }
    // Walk it in pages of 7 like the rebuild does, and check the union is exact.
    let mut after: Option<String> = None;
    let mut seen = Vec::new();
    loop {
        let (page, last) = e
            .memory_store
            .lexical_page_after(after.as_deref(), 7)
            .await
            .unwrap();
        let Some(last) = last else { break };
        seen.extend(page.into_iter().map(|p| p.id));
        after = Some(last);
    }
    assert_eq!(seen.len(), n);
    assert_eq!(seen.iter().copied().collect::<HashSet<_>>(), ids);
    assert_eq!(e.lexical_reindex().await.unwrap(), n);
}

// ── The index's own behaviour ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn an_index_entry_carries_neither_the_text_nor_a_metadata_blob() {
    let e = EcphoriaEngine::new(crate::engine::tests::inmem_config())
        .await
        .unwrap();
    let m = crate::memory::cognition::Memory::new(scope(), "x".repeat(10_000));
    let entry = m.to_semantic_entry(vec![0.0; 4]);
    assert!(entry.content.is_empty());
    assert!(entry.metadata.is_null());
    drop(e);
}

#[tokio::test]
async fn the_batched_candidate_read_keeps_the_vector_ranking_and_drops_stale_ids() {
    let tmp = tempfile::tempdir().unwrap();
    let e = open(cfg(tmp.path())).await;
    let a = add(&e, "kb/a", "alpha alpha alpha", None).await;
    let b = add(&e, "kb/b", "alpha alpha beta", None).await;
    let c = add(&e, "kb/c", "beta gamma delta", None).await;
    let view = e.acl_view(T, &[]);
    let hits = e
        .memory_index_search(
            &embed_words("alpha alpha alpha"),
            &scope(),
            3,
            &SearchFilter::default(),
            &view,
        )
        .await
        .unwrap();
    let order: Vec<_> = hits.iter().map(|h| h.memory.id).collect();
    assert_eq!(order[0], a);
    assert_eq!(order.len(), 3);
    assert!(hits.windows(2).all(|w| w[0].score >= w[1].score));
    // The row is expired in the store behind the index's back: the index still proposes it, the
    // store disposes.
    e.memory_store.expire(b).await.unwrap();
    let hits = e
        .memory_index_search(
            &embed_words("alpha alpha alpha"),
            &scope(),
            3,
            &SearchFilter::default(),
            &view,
        )
        .await
        .unwrap();
    let got: HashSet<_> = hits.iter().map(|h| h.memory.id).collect();
    assert_eq!(got, HashSet::from([a, c]));
}

#[tokio::test]
async fn every_scalar_kind_keeps_the_nearest_neighbours() {
    // A clustered synthetic set: the exact top-5 against a brute-force scan, per kind.
    fn lcg(s: &mut u64) -> f32 {
        *s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((*s >> 33) as f32 / (1u64 << 31) as f32) - 0.5
    }
    let dim = 32;
    let mut seed = 42u64;
    let centres: Vec<Vec<f32>> = (0..8)
        .map(|_| (0..dim).map(|_| lcg(&mut seed) * 4.0).collect())
        .collect();
    let points: Vec<Vec<f32>> = (0..1500)
        .map(|i| {
            centres[i % 8]
                .iter()
                .map(|c| c + lcg(&mut seed) * 0.5)
                .collect()
        })
        .collect();
    let cos = |a: &[f32], b: &[f32]| {
        let d: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
        let na: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
        let nb: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
        d / (na * nb)
    };
    for (scalar, floor) in [
        (VectorScalar::F32, 0.95),
        (VectorScalar::F16, 0.9),
        (VectorScalar::I8, 0.6),
    ] {
        let index = ScopedVectorIndex::with_options(dim, scalar);
        let mut ids = Vec::new();
        for p in &points {
            let id = uuid::Uuid::new_v4();
            ids.push(id);
            index
                .upsert_with_attrs(
                    "s",
                    &SemanticEntry {
                        id,
                        content: String::new(),
                        embedding: p.clone(),
                        metadata: serde_json::Value::Null,
                    },
                    EntryAttrs::default(),
                )
                .await
                .unwrap();
        }
        let (mut hit, mut total) = (0, 0);
        for q in points.iter().step_by(50) {
            let mut exact: Vec<(f32, usize)> = points
                .iter()
                .enumerate()
                .map(|(i, p)| (cos(q, p), i))
                .collect();
            exact.sort_by(|a, b| b.0.total_cmp(&a.0));
            let want: HashSet<_> = exact.iter().take(5).map(|(_, i)| ids[*i]).collect();
            let got: HashSet<_> = index
                .search("s", q, 5)
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.entry.id)
                .collect();
            hit += want.intersection(&got).count();
            total += 5;
        }
        let recall = hit as f32 / total as f32;
        assert!(recall >= floor, "{scalar:?}: recall@5 {recall} < {floor}");
    }
}

#[tokio::test]
async fn the_batched_document_lookup_groups_sections_by_path_like_the_single_one() {
    let tmp = tempfile::tempdir().unwrap();
    let e = open(cfg(tmp.path())).await;
    let doc = |path: &str, n: usize| DocumentBatchItem {
        path: path.into(),
        content: (0..n).map(|i| format!("## s{i}\n\ntext {i}\n\n")).collect(),
        ..Default::default()
    };
    e.document_ingest_batch(
        &scope(),
        "kb",
        None,
        vec![doc("a_b/1", 3), doc("axb/1", 2), doc("a/b%/2", 4)],
    )
    .await
    .unwrap();
    let paths = vec![
        "a_b/1".to_string(),
        "axb/1".to_string(),
        "a/b%/2".to_string(),
        "nope".to_string(),
    ];
    let batched = e
        .memory_store
        .find_active_by_documents(&scope(), &paths)
        .await
        .unwrap();
    for (p, n) in [("a_b/1", 3), ("axb/1", 2), ("a/b%/2", 4)] {
        let single = e
            .memory_store
            .find_active_by_document(&scope(), p)
            .await
            .unwrap();
        let key = crate::memory::cognition::normalize_subject(p);
        assert_eq!(single.len(), n, "{p}");
        let mut a: Vec<_> = single.iter().map(|m| m.id).collect();
        let mut b: Vec<_> = batched[&key].iter().map(|m| m.id).collect();
        a.sort();
        b.sort();
        assert_eq!(a, b, "{p}");
    }
    assert!(!batched.contains_key("nope"));
}

#[tokio::test]
async fn a_restore_invalidates_the_saved_index_so_a_crash_after_it_rebuilds() {
    // A backup of a store that holds one row.
    let src_dir = tempfile::tempdir().unwrap();
    let backup_dir = tempfile::tempdir().unwrap();
    {
        let src = open(cfg(src_dir.path())).await;
        add(&src, "kb/restored", "quorum lease handoff restored", None).await;
        src.backup(backup_dir.path()).await.unwrap();
    }

    // Another store, saved, then replaced by the backup. No save follows: the process "crashes".
    let dir = tempfile::tempdir().unwrap();
    saved(dir.path()).await;
    assert!(vectors_dir(dir.path()).join("header.json").exists());
    {
        let e = open(cfg(dir.path())).await;
        e.restore_from_backup(backup_dir.path()).await.unwrap();
        assert!(
            !vectors_dir(dir.path()).join("header.json").exists(),
            "the saved index describes the table the restore replaced"
        );
    }

    // The next start does not trust what was saved before the restore.
    let e = open(cfg(dir.path())).await;
    assert!(matches!(e.vector_boot(), VectorBoot::Rebuilt { .. }));
    assert_eq!(vector_hits(&e, "quorum lease handoff", &[]).await.len(), 1);
}

#[tokio::test]
async fn a_store_that_cannot_be_opened_stops_the_start_and_leaves_the_indexes_alone() {
    let dir = tempfile::tempdir().unwrap();
    saved(dir.path()).await;
    let header = vectors_dir(dir.path()).join("header.json");
    let before = std::fs::read(&header).unwrap();

    // The table's file is no longer one DuckDB can open (what a lock held by another process, a
    // bad volume or a failed migration all come down to).
    let db = dir.path().join("mem.duckdb");
    let _ = std::fs::remove_file(dir.path().join("mem.duckdb.wal"));
    std::fs::write(&db, b"this is not a database").unwrap();

    let started = EcphoriaEngine::new(cfg(dir.path())).await;
    assert!(
        started.is_err(),
        "an unreadable store must not become an empty one in memory"
    );
    // Nothing was reconciled against an empty table: the saved index is as it was.
    assert_eq!(std::fs::read(&header).unwrap(), before);
}

/// Start-up must fail when `file` is garbage, and must not touch the saved vector index.
async fn garbage_store_stops_the_start(file: &str) {
    let dir = tempfile::tempdir().unwrap();
    saved(dir.path()).await;
    let header = vectors_dir(dir.path()).join("header.json");
    let before = std::fs::read(&header).unwrap();

    let path = dir.path().join(file);
    let _ = std::fs::remove_file(dir.path().join(format!("{file}.wal")));
    let _ = std::fs::remove_file(dir.path().join(format!("{file}-wal")));
    let _ = std::fs::remove_file(dir.path().join(format!("{file}-shm")));
    std::fs::write(&path, b"this is not a database").unwrap();

    let started = EcphoriaEngine::new(cfg(dir.path())).await;
    assert!(
        started.is_err(),
        "an unreadable {file} must not become an empty store in memory"
    );
    assert_eq!(std::fs::read(&header).unwrap(), before);
}

#[tokio::test]
async fn an_episodic_store_that_cannot_be_opened_stops_the_start() {
    garbage_store_stops_the_start("episodic.duckdb").await;
}

#[tokio::test]
async fn a_state_store_that_cannot_be_opened_stops_the_start() {
    garbage_store_stops_the_start("state.db").await;
}

#[cfg(feature = "agentic")]
#[tokio::test]
async fn a_run_store_that_cannot_be_opened_stops_the_start() {
    garbage_store_stops_the_start("runtime.db").await;
}

#[tokio::test]
async fn the_membership_lists_are_right_after_a_save_a_reload_and_a_reconcile() {
    use crate::memory::acl::DocFacets;
    use crate::memory::semantic::VectorFilter;

    let tmp = tempfile::tempdir().unwrap();
    // Saved: one open row and one restricted row.
    let (open_id, secret) = saved(tmp.path()).await;
    // After the save (never persisted: the process "crashes"): a restricted row in a container.
    let late = {
        let e = open(cfg(tmp.path())).await;
        let input = MemoryInput::new(scope(), "quorum lease handoff late")
            .with_subject("kb/late")
            .with_acl(principals(&["group:hr"]))
            .with_facets(DocFacets {
                container: Some("ENG".into()),
                ..Default::default()
            });
        e.memory_add(input).await.unwrap().memory.id
    };

    // The next start loads the saved graph (attributes are never in it) and reconciles it.
    let e = open(cfg(tmp.path())).await;
    assert!(matches!(e.vector_boot(), VectorBoot::Loaded(_)));
    let index = &e.memory_index;
    index.membership_consistent().unwrap();

    let key = crate::memory::cognition::scope_partition_key(&scope());
    let none = SearchFilter::default();
    let bound = |held: &[&str], filter: &SearchFilter| {
        let view = e.acl_view(T, &principals(held));
        index.visible_bound(&key, &VectorFilter::new(&view, filter))
    };
    // Anonymous: only the open row. group:hr: all three.
    assert_eq!(bound(&[], &none), Some(1));
    assert_eq!(bound(&["group:hr"], &none), Some(3));
    let eng = SearchFilter {
        containers: vec!["ENG".into()],
        ..Default::default()
    };
    assert_eq!(
        index.visible_bound(&key, &VectorFilter::new(&AclView::Bypass, &eng)),
        Some(1)
    );
    // An upper bound, not a count: min(1 unrestricted row, 1 row in ENG).
    assert_eq!(bound(&[], &eng), Some(1));

    // And the lists drive real searches (the exact path, under the default threshold).
    let before = index.exact_searches();
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &[]).await,
        HashSet::from([open_id])
    );
    assert_eq!(
        vector_hits(&e, "quorum lease handoff", &["group:hr"]).await,
        HashSet::from([open_id, secret, late])
    );
    assert_eq!(index.exact_searches(), before + 2);
}

#[tokio::test]
async fn a_zero_threshold_from_the_config_keeps_the_engine_on_the_graph() {
    let tmp = tempfile::tempdir().unwrap();
    let mut c = cfg(tmp.path());
    c.memory.vector.exact_scan_below = 0;
    let e = open(c).await;
    add(&e, "kb/open", "quorum lease handoff open", None).await;
    add(
        &e,
        "kb/secret",
        "quorum lease handoff secret",
        Some(&["group:hr"]),
    )
    .await;
    assert_eq!(vector_hits(&e, "quorum lease handoff", &[]).await.len(), 1);
    assert_eq!(e.vector_search_counts(), (0, 1));
}
