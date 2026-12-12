//! The documents API of the engine: batch ingest, in-place updates, permissions, expiry, prune,
//! search, read, stats — and the leak matrix for the two reads.

use super::*;
use crate::engine::tests::{inmem_config, ConstEmbedding};

const T: &str = "acme";
const P: &str = "kb";

fn acl(p: &[&str]) -> Option<Vec<String>> {
    Some(p.iter().map(|s| s.to_string()).collect())
}

fn item(path: &str, content: &str, acl: Option<Vec<String>>) -> DocumentBatchItem {
    DocumentBatchItem {
        path: path.into(),
        content: content.into(),
        valid_from: None,
        acl,
        facets: DocumentFacetsIn {
            source: Some("confluence".into()),
            container: Some("ENG".into()),
            title: Some(format!("Title of {path}")),
            url: Some(format!("https://wiki.example/{path}")),
            lang: Some("en".into()),
            ..Default::default()
        },
        metadata: serde_json::json!({}),
    }
}

async fn engine(vectors: bool) -> EcphoriaEngine {
    let mut cfg = inmem_config();
    cfg.embedding.dimension = 8;
    let mut e = EcphoriaEngine::new(cfg).await.unwrap();
    if vectors {
        e.set_embedding_for_test(Arc::new(ConstEmbedding { dim: 8 }));
    }
    e
}

fn scope() -> MemoryScope {
    MemoryScope::tenant(T)
}

fn anon() -> AclView {
    AclView::unrestricted_only()
}

fn view(e: &EcphoriaEngine, p: &[&str]) -> AclView {
    e.acl_view(T, &p.iter().map(|s| s.to_string()).collect::<Vec<String>>())
}

async fn ingest(e: &EcphoriaEngine, docs: Vec<DocumentBatchItem>) -> DocumentBatchOutcome {
    e.document_ingest_batch(&scope(), P, None, docs)
        .await
        .unwrap()
}

async fn search(e: &EcphoriaEngine, q: &str, v: &AclView, f: &DocumentFilters) -> Vec<DocumentHit> {
    e.document_search(&scope(), P, q, 10, v, f)
        .await
        .unwrap()
        .hits
}

fn paths(hits: &[DocumentHit]) -> Vec<String> {
    let mut p: Vec<String> = hits.iter().map(|h| h.path.clone()).collect();
    p.sort();
    p.dedup();
    p
}

const MD: &str = "# Runbook\n\nIntro about the quorum lease.\n\n## Failover\n\nPromote the standby quickly.\n\n## Backup\n\nNightly snapshot to object storage.\n";

#[tokio::test]
async fn a_batch_inserts_sections_with_facets_acl_and_metadata() {
    let e = engine(false).await;
    let out = ingest(&e, vec![item("c/1", MD, acl(&["user:a@x.fr"]))]).await;
    assert!(out.errors.is_empty(), "{:?}", out.errors);
    let r = &out.results[0];
    assert_eq!((r.path.as_str(), r.chunks, r.inserted), ("c/1", 3, 3));
    assert_eq!(
        (r.superseded, r.confirmed, r.removed, r.updated),
        (0, 0, 0, 0)
    );
    let rows = e
        .memory_store
        .list_project_chunks(&scope(), P)
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    for m in &rows {
        assert_eq!(m.acl, acl(&["user:a@x.fr"]));
        assert_eq!(m.facets.source.as_deref(), Some("confluence"));
        assert_eq!(m.facets.container.as_deref(), Some("ENG"));
        assert_eq!(m.facets.lang.as_deref(), Some("en"));
        assert_eq!(m.metadata["title"], "Title of c/1");
        assert_eq!(m.metadata["url"], "https://wiki.example/c/1");
        assert_eq!(m.metadata["doc_path"], "c/1");
    }
}

#[tokio::test]
async fn the_same_batch_twice_confirms_everything_and_writes_nothing() {
    let e = engine(true).await;
    let docs = || {
        vec![
            item("c/1", MD, acl(&["user:a@x.fr"])),
            item("c/2", MD, None),
        ]
    };
    ingest(&e, docs()).await;
    let before = e
        .memory_store
        .list_project_chunks(&scope(), P)
        .await
        .unwrap();

    let plan = e
        .document_plan_batch(&scope(), P, None, docs())
        .await
        .unwrap();
    assert_eq!(
        plan.rows().count(),
        0,
        "an unchanged reload must write no row"
    );
    let out = ingest(&e, docs()).await;
    for r in &out.results {
        assert_eq!(
            (r.inserted, r.superseded, r.confirmed, r.removed, r.updated),
            (0, 0, 3, 0, 0)
        );
    }
    let after = e
        .memory_store
        .list_project_chunks(&scope(), P)
        .await
        .unwrap();
    let key = |v: &[Memory]| {
        let mut k: Vec<(uuid::Uuid, u64)> = v.iter().map(|m| (m.id, m.version)).collect();
        k.sort();
        k
    };
    assert_eq!(key(&before), key(&after), "same rows, same versions");
}

#[tokio::test]
async fn an_acl_change_without_a_content_change_updates_in_place_and_is_seen_at_once() {
    let e = engine(true).await;
    ingest(&e, vec![item("c/1", MD, acl(&["user:a@x.fr"]))]).await;
    let ids: Vec<uuid::Uuid> = {
        let mut v: Vec<_> = e
            .memory_store
            .list_project_chunks(&scope(), P)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect();
        v.sort();
        v
    };
    let f = DocumentFilters::default();
    assert!(search(&e, "quorum lease", &view(&e, &["user:b@x.fr"]), &f)
        .await
        .is_empty());
    assert!(!search(&e, "quorum lease", &view(&e, &["user:a@x.fr"]), &f)
        .await
        .is_empty());

    // Grant b, revoke a — by re-sending the document with the same text.
    let out = ingest(&e, vec![item("c/1", MD, acl(&["user:b@x.fr"]))]).await;
    let r = &out.results[0];
    assert_eq!(
        (r.inserted, r.superseded, r.confirmed, r.updated),
        (0, 0, 3, 3)
    );

    let mut now: Vec<uuid::Uuid> = e
        .memory_store
        .list_project_chunks(&scope(), P)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    now.sort();
    assert_eq!(ids, now, "same rows: no new version, no supersession");
    assert!(!search(&e, "quorum lease", &view(&e, &["user:b@x.fr"]), &f)
        .await
        .is_empty());
    assert!(search(&e, "quorum lease", &view(&e, &["user:a@x.fr"]), &f)
        .await
        .is_empty());

    // The vector arm too (const embedding: every section is the nearest neighbour of every query).
    let qv = e.embed_text("anything").await.unwrap();
    let vec_hits = |v: AclView| {
        let e = &e;
        let qv = qv.clone();
        async move {
            e.memory_index_search(&qv, &scope(), 10, &SearchFilter::default(), &v)
                .await
                .unwrap()
        }
    };
    assert_eq!(vec_hits(view(&e, &["user:b@x.fr"])).await.len(), 3);
    assert!(vec_hits(view(&e, &["user:a@x.fr"])).await.is_empty());
    for id in ids {
        assert!(
            e.memory_store.get_embedding(id).await.unwrap().is_some(),
            "the stored embedding survives an in-place update"
        );
    }
}

#[tokio::test]
async fn facet_only_change_is_confirmed_and_updated() {
    let e = engine(false).await;
    ingest(&e, vec![item("c/1", MD, None)]).await;
    let mut moved = item("c/1", MD, None);
    moved.facets.container = Some("OPS".into());
    moved.facets.labels = vec!["runbook".into()];
    let out = ingest(&e, vec![moved]).await;
    assert_eq!((out.results[0].confirmed, out.results[0].updated), (3, 3));
    let f = DocumentFilters {
        containers: vec!["OPS".into()],
        labels: vec!["runbook".into()],
        ..Default::default()
    };
    assert_eq!(
        paths(&search(&e, "standby", &anon(), &f).await),
        vec!["c/1"]
    );
    let f = DocumentFilters {
        containers: vec!["ENG".into()],
        ..Default::default()
    };
    assert!(search(&e, "standby", &anon(), &f).await.is_empty());
}

#[tokio::test]
async fn a_text_change_supersedes_and_the_new_version_takes_the_new_acl() {
    let e = engine(false).await;
    ingest(&e, vec![item("c/1", MD, None)]).await;
    let edited = MD.replace("Promote the standby quickly.", "Demote the standby first.");
    let out = ingest(&e, vec![item("c/1", &edited, acl(&["user:a@x.fr"]))]).await;
    let r = &out.results[0];
    assert_eq!((r.superseded, r.confirmed, r.updated), (1, 2, 2));
    // The new version is restricted; it did not inherit the wider (unrestricted) audience.
    assert!(search(&e, "demote", &anon(), &DocumentFilters::default())
        .await
        .is_empty());
    assert!(!search(
        &e,
        "demote",
        &view(&e, &["user:a@x.fr"]),
        &DocumentFilters::default()
    )
    .await
    .is_empty());
    // And the old text is still history.
    let hist = e
        .memory_store
        .find_active_by_subject(&scope(), "c/1#runbook > failover", Some(P))
        .await
        .unwrap();
    assert_eq!(hist.len(), 1);
    assert!(hist[0].content.contains("Demote"));
}

#[tokio::test]
async fn a_vanished_section_is_removed() {
    let e = engine(false).await;
    ingest(&e, vec![item("c/1", MD, None)]).await;
    let shorter = "# Runbook\n\nIntro about the quorum lease.\n\n## Failover\n\nPromote the standby quickly.\n";
    let out = ingest(&e, vec![item("c/1", shorter, None)]).await;
    assert_eq!((out.results[0].removed, out.results[0].confirmed), (1, 2));
    assert!(search(&e, "snapshot", &anon(), &DocumentFilters::default())
        .await
        .is_empty());
}

#[tokio::test]
async fn set_acl_changes_every_section_in_place_and_reports_unknown_paths() {
    let e = engine(true).await;
    ingest(&e, vec![item("c/1", MD, acl(&["user:a@x.fr"]))]).await;
    let f = DocumentFilters::default();
    let out = e
        .document_set_acl(
            &scope(),
            P,
            &[
                ("c/1".into(), acl(&["user:b@x.fr"])),
                ("c/ghost".into(), None),
            ],
        )
        .await
        .unwrap();
    assert_eq!(out.updated, 3);
    assert_eq!(out.unknown_paths, vec!["c/ghost".to_string()]);
    assert!(search(&e, "quorum", &view(&e, &["user:a@x.fr"]), &f)
        .await
        .is_empty());
    assert!(!search(&e, "quorum", &view(&e, &["user:b@x.fr"]), &f)
        .await
        .is_empty());
    // Back to unrestricted: anonymous sees it.
    e.document_set_acl(&scope(), P, &[("c/1".into(), None)])
        .await
        .unwrap();
    assert!(!search(&e, "quorum", &anon(), &f).await.is_empty());
    // `[]` is nobody, not everybody.
    e.document_set_acl(&scope(), P, &[("c/1".into(), Some(vec![]))])
        .await
        .unwrap();
    assert!(search(&e, "quorum", &anon(), &f).await.is_empty());
    assert!(
        search(&e, "quorum", &view(&e, &["org:all", "user:b@x.fr"]), &f)
            .await
            .is_empty()
    );
    // Embeddings were never touched.
    for m in e
        .memory_store
        .list_project_chunks(&scope(), P)
        .await
        .unwrap()
    {
        assert!(e.memory_store.get_embedding(m.id).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn expire_removes_every_active_section() {
    let e = engine(false).await;
    ingest(&e, vec![item("c/1", MD, None), item("c/2", MD, None)]).await;
    let n = e
        .document_expire(&scope(), P, &["c/1".into(), "nope".into()])
        .await
        .unwrap();
    assert_eq!(n, 3);
    let hits = search(&e, "quorum", &anon(), &DocumentFilters::default()).await;
    assert_eq!(paths(&hits), vec!["c/2"]);
    assert!(e
        .document_read(
            &scope(),
            P,
            "c/1",
            None,
            &anon(),
            &DocumentFilters::default()
        )
        .await
        .unwrap()
        .is_none());
    // Expiring again is a no-op.
    assert_eq!(
        e.document_expire(&scope(), P, &["c/1".into()])
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn prune_with_a_prefix_only_touches_that_prefix() {
    let e = engine(false).await;
    ingest(
        &e,
        vec![
            item("confluence/h/ENG/1", MD, None),
            item("confluence/h/ENG/2", MD, None),
            item("confluence/h/OPS/1", MD, None),
        ],
    )
    .await;
    let n = e
        .document_prune_scoped(
            &scope(),
            P,
            &["confluence/h/ENG/1".into()],
            Some("confluence/h/ENG/"),
        )
        .await
        .unwrap();
    assert_eq!(n, 3, "only ENG/2 (three sections)");
    let hits = search(&e, "quorum", &anon(), &DocumentFilters::default()).await;
    assert_eq!(
        paths(&hits),
        vec!["confluence/h/ENG/1", "confluence/h/OPS/1"]
    );
    // Prefix matching is case-insensitive like the store's paths.
    let n = e
        .document_prune_scoped(&scope(), P, &["x".into()], Some("CONFLUENCE/h/OPS/"))
        .await
        .unwrap();
    assert_eq!(n, 3);
}

#[tokio::test]
async fn like_metacharacters_in_a_path_do_not_match_neighbours() {
    let e = engine(false).await;
    ingest(
        &e,
        vec![
            item("a_b/1", "# T\n\nunderscore doc body\n", None),
            item("axb/1", "# T\n\nneighbour doc body\n", None),
            item("p%/1", "# T\n\npercent doc body\n", None),
            item("pq/1", "# T\n\nother percent doc body\n", None),
        ],
    )
    .await;
    // Re-ingesting a_b/1 with a vanished section must not expire axb/1's, and a re-ingest of the
    // neighbour must not be seen as `previous` of a_b/1.
    let out = ingest(
        &e,
        vec![item("a_b/1", "# T\n\nunderscore doc body\n", None)],
    )
    .await;
    assert_eq!((out.results[0].confirmed, out.results[0].removed), (1, 0));
    e.document_expire(&scope(), P, &["a_b/1".into(), "p%/1".into()])
        .await
        .unwrap();
    let f = DocumentFilters::default();
    assert_eq!(
        paths(&search(&e, "body", &anon(), &f).await),
        vec!["axb/1", "pq/1"]
    );
    let found = e
        .memory_store
        .find_active_by_document(&scope(), "a_b/1")
        .await
        .unwrap();
    assert!(found.is_empty());
    let found = e
        .memory_store
        .find_active_by_document(&scope(), "axb/1")
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
}

#[tokio::test]
async fn bad_documents_are_reported_and_do_not_fail_the_batch() {
    let e = engine(false).await;
    let out = ingest(
        &e,
        vec![
            item("ok/1", MD, None),
            item("bad#path", MD, None),
            item("", MD, None),
            item("empty/1", "   \n", None),
            item("ok/1", MD, None),
            item("OK/1", MD, None),
            item("acl/1", MD, acl(&[" "])),
        ],
    )
    .await;
    assert_eq!(out.results.len(), 1);
    assert_eq!(out.results[0].path, "ok/1");
    let bad: Vec<&str> = out.errors.iter().map(|x| x.path.as_str()).collect();
    assert_eq!(
        bad,
        vec!["bad#path", "", "empty/1", "ok/1", "OK/1", "acl/1"]
    );
}

#[tokio::test]
async fn a_document_of_only_headings_is_still_a_document() {
    let e = engine(false).await;
    let out = ingest(
        &e,
        vec![item("h/1", "# Only A Title\n\n## Another\n", None)],
    )
    .await;
    assert_eq!(out.results[0].chunks, 1);
    let st = e
        .document_stats(&scope(), P, &AclView::Bypass)
        .await
        .unwrap();
    assert_eq!((st.documents, st.sections), (1, 1));
}

#[tokio::test]
async fn read_reassembles_headings_once_and_applies_view_and_filters() {
    let e = engine(false).await;
    ingest(&e, vec![item("c/1", MD, acl(&["user:a@x.fr"]))]).await;
    let f = DocumentFilters::default();
    let a = view(&e, &["user:a@x.fr"]);
    let doc = e
        .document_read(&scope(), P, "c/1", None, &a, &f)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(doc.path, "c/1");
    assert_eq!(doc.title.as_deref(), Some("Title of c/1"));
    assert_eq!(doc.url.as_deref(), Some("https://wiki.example/c/1"));
    assert_eq!(
        doc.sections,
        vec!["Runbook", "Runbook > Failover", "Runbook > Backup"]
    );
    assert_eq!(
        doc.markdown.matches("# Runbook").count(),
        1,
        "{}",
        doc.markdown
    );
    assert_eq!(doc.markdown.matches("## Failover").count(), 1);
    assert!(doc.markdown.contains("Promote the standby quickly."));
    assert!(doc.markdown.find("Failover").unwrap() < doc.markdown.find("Backup").unwrap());

    let one = e
        .document_read(&scope(), P, "c/1", Some("Runbook > Backup"), &a, &f)
        .await
        .unwrap()
        .unwrap();
    assert!(one.markdown.contains("Nightly snapshot"));
    assert!(!one.markdown.contains("standby"));
    assert!(e
        .document_read(&scope(), P, "c/1", Some("Nope"), &a, &f)
        .await
        .unwrap()
        .is_none());

    // Not visible = not found: anonymous, another principal, `[]`.
    for v in [anon(), view(&e, &["user:b@x.fr"]), view(&e, &[])] {
        assert!(e
            .document_read(&scope(), P, "c/1", None, &v, &f)
            .await
            .unwrap()
            .is_none());
    }
    // Bypass sees it.
    assert!(e
        .document_read(&scope(), P, "c/1", None, &AclView::Bypass, &f)
        .await
        .unwrap()
        .is_some());
    // Filters: another container / source / prefix = not found.
    for bad in [
        DocumentFilters {
            containers: vec!["OPS".into()],
            ..Default::default()
        },
        DocumentFilters {
            sources: vec!["sharepoint".into()],
            ..Default::default()
        },
        DocumentFilters {
            path_prefix: Some("z/".into()),
            ..Default::default()
        },
        // A label the document does not carry: a read is scoped exactly like a search.
        DocumentFilters {
            labels: vec!["finance".into()],
            ..Default::default()
        },
        DocumentFilters {
            langs: vec!["fr".into()],
            ..Default::default()
        },
    ] {
        assert!(e
            .document_read(&scope(), P, "c/1", None, &a, &bad)
            .await
            .unwrap()
            .is_none());
    }
    let good = DocumentFilters {
        containers: vec!["ENG".into()],
        path_prefix: Some("C/".into()),
        ..Default::default()
    };
    assert!(e
        .document_read(&scope(), P, "c/1", None, &a, &good)
        .await
        .unwrap()
        .is_some());
    // Another project does not see it.
    assert!(e
        .document_read(&scope(), "other", "c/1", None, &a, &f)
        .await
        .unwrap()
        .is_none());
}

/// The leak matrix: unrestricted / allowed / denied / `[]` / no principals, on search and read.
#[tokio::test]
async fn the_leak_matrix_for_search_and_read() {
    for vectors in [false, true] {
        let e = engine(vectors).await;
        ingest(
            &e,
            vec![
                item("open", "# T\n\nzebra open body\n", None),
                item("mine", "# T\n\nzebra mine body\n", acl(&["user:a@x.fr"])),
                item("nobody", "# T\n\nzebra nobody body\n", Some(vec![])),
            ],
        )
        .await;
        let f = DocumentFilters::default();
        let cases: Vec<(&str, AclView, Vec<&str>)> = vec![
            ("anonymous", anon(), vec!["open"]),
            ("a", view(&e, &["user:a@x.fr"]), vec!["mine", "open"]),
            ("b", view(&e, &["user:b@x.fr"]), vec!["open"]),
            ("asserts nobody", view(&e, &[]), vec!["open"]),
            ("org:all", view(&e, &["org:all"]), vec!["open"]),
            ("bypass", AclView::Bypass, vec!["mine", "nobody", "open"]),
        ];
        for (who, v, want) in cases {
            assert_eq!(
                paths(&search(&e, "zebra", &v, &f).await),
                want,
                "search {who} vectors={vectors}"
            );
            for p in ["open", "mine", "nobody"] {
                let got = e
                    .document_read(&scope(), P, p, None, &v, &f)
                    .await
                    .unwrap()
                    .is_some();
                assert_eq!(
                    got,
                    want.contains(&p),
                    "read {p} as {who} vectors={vectors}"
                );
            }
        }
    }
}

#[tokio::test]
async fn search_returns_k_even_when_a_label_filter_rejects_most_candidates() {
    let e = engine(false).await;
    let mut docs = Vec::new();
    for i in 0..60 {
        let mut d = item(&format!("d/{i:02}"), "# T\n\nmarmot burrow notes\n", None);
        if i >= 55 {
            d.facets.labels = vec!["rare".into()];
        }
        docs.push(d);
    }
    ingest(&e, docs).await;
    let f = DocumentFilters {
        labels: vec!["rare".into()],
        ..Default::default()
    };
    let hits = e
        .document_search(&scope(), P, "marmot burrow", 5, &anon(), &f)
        .await
        .unwrap()
        .hits;
    assert_eq!(
        hits.len(),
        5,
        "widened until k label-matching hits were found"
    );
    assert!(hits.iter().all(|h| h.path.as_str() >= "d/55"));
}

#[tokio::test]
async fn search_is_restricted_to_document_sections_of_the_project() {
    let e = engine(false).await;
    ingest(&e, vec![item("c/1", "# T\n\nokapi facts\n", None)]).await;
    // An ordinary memory in the same project, and a document in another project.
    e.memory_add(MemoryInput::new(scope(), "okapi memory that is not a document").with_project(P))
        .await
        .unwrap();
    e.document_ingest_batch(
        &scope(),
        "other",
        None,
        vec![item("c/9", "# T\n\nokapi elsewhere\n", None)],
    )
    .await
    .unwrap();
    let hits = search(&e, "okapi", &anon(), &DocumentFilters::default()).await;
    assert_eq!(paths(&hits), vec!["c/1"]);
    // Nothing matches => no hits (no importance/recency fallback).
    assert!(
        search(&e, "zzzunmatched", &anon(), &DocumentFilters::default())
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn hits_carry_the_facets_and_a_bounded_excerpt_and_accents_survive() {
    let e = engine(false).await;
    let long = format!(
        "# Été\n\nLa réplication à chaud est décrite ici. {}\n",
        "é".repeat(900)
    );
    let mut d = item("fr/1", &long, None);
    d.facets.lang = Some("fr".into());
    d.facets.modified_at = Some("2026-11-30T10:00:00Z".parse().unwrap());
    ingest(&e, vec![d]).await;
    let hits = search(
        &e,
        "réplication à chaud",
        &anon(),
        &DocumentFilters::default(),
    )
    .await;
    assert_eq!(hits.len(), 1);
    let h = &hits[0];
    assert_eq!(h.section, "Été");
    assert!(h.excerpt.starts_with("La réplication à chaud"));
    assert_eq!(h.excerpt.chars().count(), EXCERPT_CHARS);
    assert_eq!(h.title.as_deref(), Some("Title of fr/1"));
    assert_eq!(h.url.as_deref(), Some("https://wiki.example/fr/1"));
    assert_eq!(
        (h.source.as_deref(), h.container.as_deref()),
        (Some("confluence"), Some("ENG"))
    );
    assert_eq!(h.modified_at.as_deref(), Some("2026-11-30T10:00:00Z"));
    let doc = e
        .document_read(
            &scope(),
            P,
            "fr/1",
            None,
            &anon(),
            &DocumentFilters::default(),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(doc.markdown.contains("# Été") && doc.markdown.contains("réplication à chaud"));
    let f = DocumentFilters {
        langs: vec!["fr".into()],
        modified_after: Some("2026-11-01T00:00:00Z".parse().unwrap()),
        modified_before: Some("2026-12-01T00:00:00Z".parse().unwrap()),
        ..Default::default()
    };
    assert_eq!(search(&e, "réplication", &anon(), &f).await.len(), 1);
    let f = DocumentFilters {
        langs: vec!["en".into()],
        ..Default::default()
    };
    assert!(search(&e, "réplication", &anon(), &f).await.is_empty());
}

#[tokio::test]
async fn stats_count_documents_sections_restricted_and_facets() {
    let e = engine(false).await;
    let mut ops = item("c/3", MD, None);
    ops.facets.container = Some("OPS".into());
    ops.facets.source = Some("sharepoint".into());
    ingest(
        &e,
        vec![
            item("c/1", MD, acl(&["user:a@x.fr"])),
            item("c/2", MD, Some(vec![])),
            ops,
        ],
    )
    .await;
    let st = e
        .document_stats(&scope(), P, &AclView::Bypass)
        .await
        .unwrap();
    assert_eq!((st.documents, st.sections, st.restricted), (3, 9, 2));
    assert_eq!(
        st.by_source,
        vec![("confluence".into(), 2), ("sharepoint".into(), 1)]
    );
    assert_eq!(st.by_container, vec![("ENG".into(), 2), ("OPS".into(), 1)]);
    assert!(st.last_ingest_at.is_some());
    e.document_expire(&scope(), P, &["c/1".into()])
        .await
        .unwrap();
    assert_eq!(
        e.document_stats(&scope(), P, &AclView::Bypass)
            .await
            .unwrap()
            .documents,
        2
    );
    let empty = e
        .document_stats(&scope(), "none", &AclView::Bypass)
        .await
        .unwrap();
    assert_eq!(
        (empty.documents, empty.sections, empty.last_ingest_at),
        (0, 0, None)
    );
}

#[tokio::test]
async fn stats_under_a_restricted_view_do_not_count_what_it_may_not_see() {
    let e = engine(false).await;
    // One open document in ENG/confluence, one restricted document alone in OPS/sharepoint.
    let mut secret = item("c/2", MD, acl(&["user:a@x.fr"]));
    secret.facets.container = Some("OPS".into());
    secret.facets.source = Some("sharepoint".into());
    let mut later = item("c/3", MD, Some(vec![]));
    later.facets.container = Some("OPS".into());
    later.facets.source = Some("sharepoint".into());
    ingest(&e, vec![item("c/1", MD, None), secret, later]).await;

    let all = e
        .document_stats(&scope(), P, &AclView::Bypass)
        .await
        .unwrap();
    assert_eq!((all.documents, all.restricted), (3, 2));
    assert_eq!(all.by_container.len(), 2);

    let seen = e.document_stats(&scope(), P, &anon()).await.unwrap();
    assert_eq!((seen.documents, seen.sections, seen.restricted), (1, 3, 0));
    assert_eq!(seen.by_source, vec![("confluence".into(), 1)]);
    assert_eq!(seen.by_container, vec![("ENG".into(), 1)]);
    assert!(seen.last_ingest_at.is_some());

    // A caller holding the principal sees that document's counts too (the view is the same type
    // the searches use).
    let held = e
        .document_stats(&scope(), P, &view(&e, &["user:a@x.fr"]))
        .await
        .unwrap();
    assert_eq!(held.documents, 2);
    assert!(held.by_container.iter().any(|(c, _)| c == "OPS"));
}

/// Open item 3 of E2: a memory-API write on a document section's subject must not silently turn a
/// restricted section into an open one.
#[tokio::test]
async fn a_memory_api_write_on_a_restricted_section_keeps_its_audience() {
    let e = engine(false).await;
    ingest(
        &e,
        vec![item("c/1", "# T\n\nsecret plan\n", acl(&["user:a@x.fr"]))],
    )
    .await;
    let subject = "c/1#t";
    // Different text, no ACL supplied.
    let added = e
        .memory_add(
            MemoryInput::new(scope(), "T\n\nrevised plan")
                .with_subject(subject)
                .with_project(P),
        )
        .await
        .unwrap();
    assert_eq!(added.outcome, MemoryOutcome::Superseded);
    assert_eq!(
        added.memory.acl,
        acl(&["user:a@x.fr"]),
        "the new version inherits, never widens"
    );
    // Same text, no ACL supplied: confirmed, audience untouched.
    let again = e
        .memory_add(
            MemoryInput::new(scope(), "T\n\nrevised plan")
                .with_subject(subject)
                .with_project(P),
        )
        .await
        .unwrap();
    assert_eq!(again.outcome, MemoryOutcome::Confirmed);
    assert_eq!(again.memory.acl, acl(&["user:a@x.fr"]));
    // A writer that *states* an audience changes it.
    let widened = e
        .memory_add(
            MemoryInput::new(scope(), "T\n\nrevised plan")
                .with_subject(subject)
                .with_project(P)
                .with_acl(vec!["org:all".into()]),
        )
        .await
        .unwrap();
    assert_eq!(widened.memory.acl, acl(&["org:all"]));
}

/// A memory (not a document section) confirmed by an identical write keeps the metadata it
/// has: the second writer's metadata does not erase the first's provenance.
#[tokio::test]
async fn a_confirmed_memory_keeps_its_metadata() {
    let e = engine(false).await;
    let mut first =
        MemoryInput::new(scope(), "deploys go out on Tuesdays").with_subject("deploy.day");
    first.metadata = serde_json::json!({"provenance": {"source": "runbook"}, "team": "ops"});
    e.memory_add(first).await.unwrap();
    let mut second =
        MemoryInput::new(scope(), "deploys go out on Tuesdays").with_subject("deploy.day");
    second.metadata = serde_json::json!({"provenance": {"source": "chat"}});
    let again = e.memory_add(second).await.unwrap();
    assert_eq!(again.outcome, MemoryOutcome::Confirmed);
    assert_eq!(again.memory.metadata["provenance"]["source"], "runbook");
    assert_eq!(again.memory.metadata["team"], "ops");
}

#[tokio::test]
async fn the_conflict_path_keeps_the_project() {
    let mut cfg = inmem_config();
    cfg.memory.cognition.contradiction_review = true;
    let e = EcphoriaEngine::new(cfg).await.unwrap();
    e.memory_add(
        MemoryInput::new(scope(), "one")
            .with_subject("s")
            .with_project(P),
    )
    .await
    .unwrap();
    let c = e
        .memory_add(
            MemoryInput::new(scope(), "two")
                .with_subject("s")
                .with_project(P),
        )
        .await
        .unwrap();
    assert_eq!(c.outcome, MemoryOutcome::Conflict);
    assert_eq!(c.memory.project.as_deref(), Some(P));
}

/// What a Raft follower does with a leader's plan: apply the same rows through
/// `memory_apply_rows` (not the leader's batch path). After an in-place permission change the
/// follower must end with the same ACL, the same facets, the same stored vector — and its vector
/// and lexical indexes must agree at once.
#[tokio::test]
async fn a_follower_applying_the_leaders_rows_converges_on_acl_and_facets() {
    let leader = engine(true).await;
    let follower = engine(true).await;
    let apply = |rows: Vec<MemoryRow>| {
        let follower = &follower;
        async move { follower.memory_apply_rows(rows).await.unwrap() }
    };
    let ship = |plan: DocumentBatchPlan| plan.groups.into_iter().flatten().collect::<Vec<_>>();

    // 1. A new document: the leader plans, writes locally (as the single-node path would), and
    //    ships the same rows.
    let plan = leader
        .document_plan_batch(
            &scope(),
            P,
            None,
            vec![item("c/1", MD, acl(&["user:a@x.fr"]))],
        )
        .await
        .unwrap();
    let rows = ship(plan);
    leader.memory_apply_rows(rows.clone()).await.unwrap();
    apply(rows).await;

    let state = |e: &EcphoriaEngine| {
        let e = e.memory_store.clone();
        async move {
            let mut v: Vec<_> = e
                .list_project_chunks(&scope(), P)
                .await
                .unwrap()
                .into_iter()
                .map(|m| {
                    (
                        m.id,
                        m.acl,
                        m.facets,
                        m.metadata["container"].clone(),
                        m.version,
                    )
                })
                .collect();
            v.sort_by_key(|x| x.0);
            v
        }
    };
    assert_eq!(state(&leader).await, state(&follower).await);

    // 2. The same text, another audience and another container: an in-place update.
    let mut moved = item("c/1", MD, acl(&["user:b@x.fr"]));
    moved.facets.container = Some("OPS".into());
    let plan = leader
        .document_plan_batch(&scope(), P, None, vec![moved])
        .await
        .unwrap();
    assert_eq!(plan.results[0].updated, 3);
    let rows = ship(plan);
    assert!(
        rows.iter().all(|r| r.embedding.is_none()),
        "no vector travels for a permissions change"
    );
    leader.memory_apply_rows(rows.clone()).await.unwrap();
    apply(rows).await;
    assert_eq!(state(&leader).await, state(&follower).await);

    // 3. And a permissions-only update (`/documents/acl`).
    let (rows, _) = leader
        .document_set_acl_plan(&scope(), P, &[("c/1".into(), acl(&["user:c@x.fr"]))])
        .await
        .unwrap();
    leader.memory_apply_rows(rows.clone()).await.unwrap();
    apply(rows).await;
    assert_eq!(state(&leader).await, state(&follower).await);

    // The follower's three views agree: lexical, vector, and the stored embedding.
    let f = DocumentFilters::default();
    for (who, e) in [("leader", &leader), ("follower", &follower)] {
        assert!(
            search(e, "quorum", &view(e, &["user:c@x.fr"]), &f)
                .await
                .len()
                == 3
                || !search(e, "quorum", &view(e, &["user:c@x.fr"]), &f)
                    .await
                    .is_empty(),
            "{who}"
        );
        for gone in ["user:a@x.fr", "user:b@x.fr"] {
            assert!(
                search(e, "quorum", &view(e, &[gone]), &f).await.is_empty(),
                "{who} still serves {gone}"
            );
        }
        let qv = e.embed_text("anything").await.unwrap();
        let vector = |p: &'static str| {
            let qv = qv.clone();
            let v = view(e, &[p]);
            async move {
                e.memory_index_search(&qv, &scope(), 10, &SearchFilter::default(), &v)
                    .await
                    .unwrap()
                    .len()
            }
        };
        assert_eq!(
            vector("user:c@x.fr").await,
            3,
            "{who}: vector arm sees the new audience"
        );
        assert_eq!(
            vector("user:a@x.fr").await,
            0,
            "{who}: vector arm forgot the old one"
        );
        for m in e
            .memory_store
            .list_project_chunks(&scope(), P)
            .await
            .unwrap()
        {
            assert!(
                e.memory_store.get_embedding(m.id).await.unwrap().is_some(),
                "{who}: embedding kept"
            );
            assert_eq!(m.facets.container.as_deref(), Some("OPS"));
        }
    }
}

/// An expire and a prune ship as rows and expire the same sections on a follower.
#[tokio::test]
async fn a_follower_applying_expiry_rows_drops_the_sections() {
    let leader = engine(false).await;
    let follower = engine(false).await;
    let plan = leader
        .document_plan_batch(
            &scope(),
            P,
            None,
            vec![item("c/1", MD, None), item("c/2", MD, None)],
        )
        .await
        .unwrap();
    let rows: Vec<MemoryRow> = plan.groups.into_iter().flatten().collect();
    leader.memory_apply_rows(rows.clone()).await.unwrap();
    follower.memory_apply_rows(rows).await.unwrap();
    let (rows, n) = leader
        .document_expire_plan(&scope(), P, &["c/1".into()])
        .await
        .unwrap();
    assert_eq!(n, 3);
    leader.memory_apply_rows(rows.clone()).await.unwrap();
    follower.memory_apply_rows(rows).await.unwrap();
    for e in [&leader, &follower] {
        assert_eq!(
            paths(&search(e, "quorum", &anon(), &DocumentFilters::default()).await),
            vec!["c/2"]
        );
        assert_eq!(
            e.document_stats(&scope(), P, &AclView::Bypass)
                .await
                .unwrap()
                .documents,
            1
        );
    }
}
