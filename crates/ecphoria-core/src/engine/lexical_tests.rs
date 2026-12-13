//! The lexical arm end to end: edge punctuation (both profiles) and the multilingual profile.
//!
//! Everything goes through `document_search` / `memory_search_inner` with no embedding provider
//! (or a constant one), so the lexical arm alone decides what is found.

use super::*;
use crate::config::CoreConfig;
use crate::engine::tests::{inmem_config, ConstEmbedding};
use crate::memory::lexical_ml::LexicalProfile;

const T: &str = "acme";
const P: &str = "kb";

fn cfg(profile: LexicalProfile) -> CoreConfig {
    let mut c = inmem_config();
    c.embedding.dimension = 8;
    c.memory.lexical.profile = profile;
    c
}

async fn engine(profile: LexicalProfile) -> EcphoriaEngine {
    EcphoriaEngine::new(cfg(profile)).await.unwrap()
}

fn scope() -> MemoryScope {
    MemoryScope::tenant(T)
}

fn doc(path: &str, content: &str, lang: Option<&str>) -> DocumentBatchItem {
    DocumentBatchItem {
        path: path.into(),
        content: content.into(),
        facets: DocumentFacetsIn {
            lang: lang.map(str::to_string),
            ..Default::default()
        },
        metadata: serde_json::json!({}),
        ..Default::default()
    }
}

async fn load(e: &EcphoriaEngine, docs: Vec<DocumentBatchItem>) {
    let out = e
        .document_ingest_batch(&scope(), P, None, docs)
        .await
        .unwrap();
    assert!(out.errors.is_empty(), "{:?}", out.errors);
}

/// Distinct document paths found for `q`, sorted.
async fn found(e: &EcphoriaEngine, q: &str) -> Vec<String> {
    let hits = e
        .document_search(
            &scope(),
            P,
            q,
            10,
            &AclView::unrestricted_only(),
            &DocumentFilters::default(),
        )
        .await
        .unwrap()
        .hits;
    let mut p: Vec<String> = hits.into_iter().map(|h| h.path).collect();
    p.sort();
    p.dedup();
    p
}

const BOTH: [LexicalProfile; 2] = [LexicalProfile::Default, LexicalProfile::Multilingual];

// ── Edge punctuation: both profiles ──────────────────────────────────────────────────────────

#[tokio::test]
async fn a_word_followed_or_preceded_by_punctuation_is_found() {
    for profile in BOTH {
        let e = engine(profile).await;
        // One invented word per punctuation mark, so each document is found only by its own word.
        let trailing = [
            ".", ",", ";", ":", "!", "?", ")", "»", "...", "\u{2026}", "-", "_",
        ];
        let leading = ["(", "«", "-", "_", "\"", "[", "'"];
        let mut docs = Vec::new();
        let mut wanted = Vec::new();
        for (i, p) in trailing.iter().enumerate() {
            let w = [
                "zorbal", "quixot", "plimva", "tronek", "wafled", "gribon", "sklenp", "dravik",
                "mojtel", "hukran", "belsor", "yimpad",
            ][i]
                .to_string();
            docs.push(doc(
                &format!("t/{i}"),
                &format!("intro {w}{p} suite du texte"),
                None,
            ));
            wanted.push((w, format!("t/{i}"), format!("after {p:?}")));
        }
        for (i, p) in leading.iter().enumerate() {
            let w = [
                "krebin", "olvast", "pindur", "zaglet", "fomrik", "ludven", "sarkop",
            ][i]
                .to_string();
            docs.push(doc(
                &format!("l/{i}"),
                &format!("intro {p}{w} suite du texte"),
                None,
            ));
            wanted.push((w, format!("l/{i}"), format!("before {p:?}")));
        }
        load(&e, docs).await;
        for (word, path, what) in wanted {
            assert_eq!(
                found(&e, &word).await,
                vec![path.clone()],
                "{profile:?}: {word} {what}"
            );
        }
    }
}

#[tokio::test]
async fn the_cases_of_the_field_report_are_found() {
    for profile in BOTH {
        let e = engine(profile).await;
        load(
            &e,
            vec![
                doc(
                    "p/1",
                    "Contrat. alpha beta gamma delta fin de phrase importante.",
                    None,
                ),
                doc(
                    "p/2",
                    "Le contrat est signé par les deux parties, voir la facture.",
                    None,
                ),
            ],
        )
        .await;
        assert_eq!(
            found(&e, "Contrat").await,
            vec!["p/1", "p/2"],
            "{profile:?}"
        );
        assert_eq!(
            found(&e, "contrat").await,
            vec!["p/1", "p/2"],
            "{profile:?}"
        );
        assert_eq!(found(&e, "importante").await, vec!["p/1"], "{profile:?}");
        assert_eq!(found(&e, "facture").await, vec!["p/2"], "{profile:?}");
        assert_eq!(found(&e, "fin de phrase").await, vec!["p/1"], "{profile:?}");
        assert_eq!(found(&e, "signé").await, vec!["p/2"], "{profile:?}");
        // A query that itself ends with a full stop.
        assert_eq!(found(&e, "facture.").await, vec!["p/2"], "{profile:?}");
        assert_eq!(found(&e, "(importante).").await, vec!["p/1"], "{profile:?}");
        // The accent-less spelling is a `multilingual` feature.
        let signe = found(&e, "signe").await;
        match profile {
            LexicalProfile::Multilingual => assert_eq!(signe, vec!["p/2"]),
            LexicalProfile::Default => assert!(signe.is_empty(), "{signe:?}"),
        }
    }
}

#[tokio::test]
async fn identifiers_with_inner_punctuation_stay_exact() {
    for profile in BOTH {
        let e = engine(profile).await;
        load(
            &e,
            vec![
                doc("i/1", "Voir PROJ-1234. pour le détail.", None),
                doc("i/2", "Voir PROJ-9999, autre ticket.", None),
                doc("i/3", "Le fichier config.toml; à éditer.", None),
                doc("i/4", "Version v2.3.1) déployée.", None),
                doc(
                    "i/5",
                    "Variable ECPHORIA_STORAGE__DATA_DIR: répertoire.",
                    None,
                ),
                doc("i/6", "Variable ECPHORIA_STORAGE__ENGINE: moteur.", None),
            ],
        )
        .await;
        for (q, want) in [
            ("PROJ-1234", "i/1"),
            ("proj-1234.", "i/1"),
            ("PROJ-9999", "i/2"),
            ("config.toml", "i/3"),
            ("v2.3.1", "i/4"),
            ("ECPHORIA_STORAGE__DATA_DIR", "i/5"),
            ("ECPHORIA_STORAGE__ENGINE", "i/6"),
        ] {
            assert_eq!(found(&e, q).await, vec![want], "{profile:?}: {q}");
        }
    }
}

#[tokio::test]
async fn memory_search_finds_a_sentence_final_word() {
    for profile in BOTH {
        let e = engine(profile).await;
        let s = MemoryScope::user("alice");
        for c in [
            "Le paiement a été validé par la facture.",
            "Rendez-vous demain matin.",
            "Une phrase sans rapport sur la météo",
        ] {
            e.memory_add(MemoryInput::new(s.clone(), c)).await.unwrap();
        }
        for q in ["facture", "facture.", "matin", "Rendez-vous"] {
            let (hits, matched) = e
                .memory_search_inner(q, &s, 3, &SearchFilter::default(), None, &AclView::Bypass)
                .await
                .unwrap();
            assert!(matched, "{profile:?}: {q} matched nothing");
            assert!(
                hits[0]
                    .memory
                    .content
                    .to_lowercase()
                    .contains(&q.trim_end_matches('.').to_lowercase()),
                "{profile:?}: {q} -> {}",
                hits[0].memory.content
            );
        }
    }
}

// ── The multilingual profile ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn french_morphology_is_found_under_multilingual() {
    let e = engine(LexicalProfile::Multilingual).await;
    load(
        &e,
        vec![
            doc("f/facture", "La facture de mars est payée.", Some("fr")),
            doc("f/reseau", "Le réseau est coupé depuis hier.", Some("fr")),
            doc("f/ecole", "ÉCOLE maternelle du quartier.", Some("fr")),
            doc("f/garcon", "Un garçon est arrivé.", Some("fr")),
            doc(
                "f/etudiant",
                "Une étudiante inscrite en master.",
                Some("fr"),
            ),
            doc(
                "f/signer",
                "Les parties vont signer le contrat.",
                Some("fr"),
            ),
            doc("f/elision", "L'accès au serveur est restreint.", Some("fr")),
            doc("f/un", "Le résultat d'un calcul.", Some("fr")),
        ],
    )
    .await;
    for (q, want) in [
        ("factures", "f/facture"),
        ("Factures", "f/facture"),
        ("FACTURES", "f/facture"),
        ("réseaux", "f/reseau"),
        ("reseaux", "f/reseau"),
        ("école", "f/ecole"),
        ("ecole", "f/ecole"),
        ("ECOLES", "f/ecole"),
        ("garcon", "f/garcon"),
        ("garçons", "f/garcon"),
        ("étudiant", "f/etudiant"),
        ("étudiants", "f/etudiant"),
        ("signé", "f/signer"),
        ("signera", "f/signer"),
        ("accès", "f/elision"),
        ("l'accès", "f/elision"),
        ("acces", "f/elision"),
    ] {
        assert_eq!(found(&e, q).await, vec![want], "query {q:?}");
    }
    // `d'un` is not a term: a query made of it matches nothing.
    assert!(found(&e, "d'un").await.is_empty());
    assert!(found(&e, "d").await.is_empty());
}

#[tokio::test]
async fn unlabelled_rows_are_read_in_every_configured_language() {
    let e = engine(LexicalProfile::Multilingual).await;
    load(
        &e,
        vec![
            doc("u/fr", "Les factures du trimestre.", None),
            doc("u/en", "The invoices of the quarter.", None),
        ],
    )
    .await;
    assert_eq!(found(&e, "facture").await, vec!["u/fr"]);
    assert_eq!(found(&e, "invoice").await, vec!["u/en"]);
    assert_eq!(found(&e, "invoices").await, vec!["u/en"]);
}

#[tokio::test]
async fn default_language_knob_controls_rows_without_a_language() {
    let docs = || vec![doc("k/1", "La facture.", None)];
    // `none`: exact terms only, so the plural does not find the singular.
    let mut c = cfg(LexicalProfile::Multilingual);
    c.memory.lexical.default_language = "none".into();
    let e = EcphoriaEngine::new(c).await.unwrap();
    load(&e, docs()).await;
    assert!(found(&e, "factures").await.is_empty());
    assert_eq!(found(&e, "facture").await, vec!["k/1"]);
    // A language: that language's stemmer.
    let mut c = cfg(LexicalProfile::Multilingual);
    c.memory.lexical.default_language = "fr".into();
    let e = EcphoriaEngine::new(c).await.unwrap();
    load(&e, docs()).await;
    assert_eq!(found(&e, "factures").await, vec!["k/1"]);
}

#[tokio::test]
async fn english_is_still_found_under_multilingual() {
    let e = engine(LexicalProfile::Multilingual).await;
    load(
        &e,
        vec![
            doc("e/1", "The query planner rewrites every query.", Some("en")),
            doc("e/2", "Running the deployment scripts nightly.", Some("en")),
            doc("e/3", "An unrelated paragraph about weather.", Some("en")),
        ],
    )
    .await;
    assert_eq!(found(&e, "queries").await, vec!["e/1"]);
    assert_eq!(found(&e, "run deployments").await, vec!["e/2"]);
    assert_eq!(found(&e, "scripts").await, vec!["e/2"]);
}

#[tokio::test]
async fn a_mixed_corpus_does_not_cross_languages() {
    let e = engine(LexicalProfile::Multilingual).await;
    load(
        &e,
        vec![
            doc("m/fr", "Le contrat est signé.", Some("fr")),
            doc("m/en", "The contract is signed.", Some("en")),
        ],
    )
    .await;
    assert_eq!(found(&e, "contrats").await, vec!["m/fr"]);
    assert_eq!(found(&e, "contracts").await, vec!["m/en"]);
    // A true cognate (`signé`/`signed` both fold-and-stem to `sign`) may bridge the languages, but
    // each document is only ever read in its own language, so the document that spells the
    // word as the query does always ranks first.
    for (q, first) in [("signé", "m/fr"), ("signed", "m/en")] {
        let hits = e
            .document_search(
                &scope(),
                P,
                q,
                5,
                &AclView::unrestricted_only(),
                &DocumentFilters::default(),
            )
            .await
            .unwrap()
            .hits;
        assert_eq!(hits[0].path, first, "{q}: {hits:?}");
    }
}

#[tokio::test]
async fn hybrid_search_with_a_constant_embedding_is_decided_by_the_lexical_arm() {
    let mut e = engine(LexicalProfile::Multilingual).await;
    e.set_embedding_for_test(Arc::new(ConstEmbedding { dim: 8 }));
    load(
        &e,
        vec![
            doc("h/1", "Notes de réunion sur le planning.", Some("fr")),
            doc("h/2", "Les factures impayées de février.", Some("fr")),
            doc("h/3", "Compte rendu du comité de pilotage.", Some("fr")),
        ],
    )
    .await;
    let res = e
        .document_search(
            &scope(),
            P,
            "facture impayée",
            3,
            &AclView::unrestricted_only(),
            &DocumentFilters::default(),
        )
        .await
        .unwrap();
    assert_eq!(res.mode, "hybrid");
    assert_eq!(res.hits[0].path, "h/2", "{:?}", res.hits);
}

#[tokio::test]
async fn the_default_profile_ranks_an_english_fixture_as_before() {
    let e = engine(LexicalProfile::Default).await;
    let s = MemoryScope::user("alice");
    let contents = [
        "alice loves hiking in the mountains",
        "alice works as a software engineer",
        "the weather is sunny today",
        "software engineering is a job for engineers",
    ];
    for c in contents {
        e.memory_add(MemoryInput::new(s.clone(), c)).await.unwrap();
    }
    let hits = e
        .memory_search("software engineering job", &s, 4)
        .await
        .unwrap();
    // The ranking is `lexical_rank` over the index's candidates, untouched by the new profile.
    let mems = e.memory_all(&s, 100).await.unwrap();
    let expected = crate::memory::cognition::lexical_rank("software engineering job", &mems);
    let want: Vec<&str> = expected
        .iter()
        .map(|(i, _)| mems[*i].content.as_str())
        .collect();
    let got: Vec<&str> = hits.iter().map(|h| h.memory.content.as_str()).collect();
    assert_eq!(
        &got[..want.len().min(got.len())],
        &want[..want.len().min(got.len())]
    );
    assert_eq!(got[0], "software engineering is a job for engineers");
}

// ── Profile change on disk ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn changing_the_profile_rebuilds_the_index_and_french_plurals_then_match() {
    let dir = tempfile::tempdir().unwrap();
    let mk = |profile: LexicalProfile| {
        let mut c = cfg(profile);
        c.memory.cognition.db_path = dir.path().join("memories.duckdb").display().to_string();
        c.memory.episodic.db_path = dir.path().join("ep.duckdb").display().to_string();
        c.memory.state.db_path = dir.path().join("state.sqlite").display().to_string();
        c.storage.data_dir = dir.path().display().to_string();
        c
    };
    {
        let e = EcphoriaEngine::new(mk(LexicalProfile::Default))
            .await
            .unwrap();
        load(&e, vec![doc("d/1", "Le réseau principal.", Some("fr"))]).await;
        assert!(
            found(&e, "réseaux").await.is_empty(),
            "default does not fold plurals here"
        );
    }
    let e = EcphoriaEngine::new(mk(LexicalProfile::Multilingual))
        .await
        .unwrap();
    assert_eq!(e.lexical_index.profile(), LexicalProfile::Multilingual);
    assert_eq!(e.lexical_index.len(), 1, "rebuilt from the store");
    assert_eq!(found(&e, "réseaux").await, vec!["d/1"]);
    // And back: the multilingual index is not served under `default`.
    drop(e);
    let e = EcphoriaEngine::new(mk(LexicalProfile::Default))
        .await
        .unwrap();
    assert_eq!(e.lexical_index.profile(), LexicalProfile::Default);
    assert!(found(&e, "réseaux").await.is_empty());
}

// ── Candidate counts (measured, printed with --nocapture) ────────────────────────────────────

#[tokio::test]
async fn query_expansion_candidate_counts() {
    use crate::config::LexicalConfig;
    use crate::memory::lexical::{LexicalEntry, LexicalIndex};
    use crate::memory::lexical_ml::lexical_rank_ml;

    // A deterministic French/English corpus of 2 000 short rows.
    let nouns = [
        ("facture", "factures"),
        ("réseau", "réseaux"),
        ("contrat", "contrats"),
        ("serveur", "serveurs"),
        ("client", "clients"),
        ("dossier", "dossiers"),
        ("invoice", "invoices"),
        ("network", "networks"),
        ("factory", "factories"),
        ("facteur", "facteurs"),
        ("factuel", "factuels"),
        ("contrôle", "contrôles"),
        ("clientèle", "clientèles"),
    ];
    let verbs = [
        "signer",
        "valider",
        "envoyer",
        "archiver",
        "to review",
        "to close",
    ];
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    let mut next = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    let mk_index = |languages: Vec<String>| {
        LexicalIndex::open_with(
            std::path::Path::new(":memory:"),
            &LexicalConfig {
                profile: LexicalProfile::Multilingual,
                languages,
                default_language: String::new(),
            },
        )
        .unwrap()
    };
    let exact = mk_index(vec![]);
    let expanded = mk_index(vec!["fr".into(), "en".into()]);
    let mut memories = Vec::new();
    for i in 0..2_000 {
        let (s, p) = nouns[next(nouns.len())];
        let noun = if next(2) == 0 { s } else { p };
        let text = format!(
            "Row {i}: {} {noun} {} dans le dossier {}.",
            verbs[next(verbs.len())],
            nouns[next(nouns.len())].0,
            i % 37
        );
        let mut m = Memory::new(scope(), &text);
        m.id = uuid::Uuid::new_v4();
        let entry = LexicalEntry::from_memory(&m);
        exact.upsert(&entry).unwrap();
        expanded.upsert(&entry).unwrap();
        memories.push(m);
    }
    let key = crate::memory::cognition::scope_partition_key(&scope());
    let ml = crate::memory::lexical_ml::MlConfig::default();
    println!("query | exact-only candidates | expanded candidates | kept by stage two");
    for q in [
        "factures", "réseaux", "contrat", "invoices", "factory", "clients",
    ] {
        let n_exact = exact.search(&key, None, q, usize::MAX).unwrap().len();
        let hits = expanded.search(&key, None, q, usize::MAX).unwrap();
        let n_exp = hits.len();
        let ids: std::collections::HashSet<_> = hits.iter().map(|h| h.0).collect();
        let cands: Vec<Memory> = memories
            .iter()
            .filter(|m| ids.contains(&m.id))
            .cloned()
            .collect();
        let kept = lexical_rank_ml(q, &cands, &ml).len();
        println!("{q:10} | {n_exact:5} | {n_exp:5} | {kept:5}");
        assert!(n_exp >= n_exact, "{q}");
        assert!(kept <= n_exp, "{q}");
    }
}

// ── Before / after the edge-punctuation fix (printed with --nocapture) ───────────────────────

/// "Before" is the stage-one behaviour of commit 93a8abe reproduced on a bare SQLite FTS5 table:
/// the old tokenizer on the raw text, the old query builder. (A sentence-final word that never
/// reaches the candidates cannot be rescued by stage two.)
#[tokio::test]
async fn before_and_after_on_the_field_report() {
    let docs = [
        (
            "p/1",
            "Contrat. alpha beta gamma delta fin de phrase importante.",
        ),
        (
            "p/2",
            "Le contrat est signé par les deux parties, voir la facture.",
        ),
    ];
    let queries = [
        "Contrat",
        "contrat",
        "importante",
        "facture",
        "fin de phrase",
        "signé",
        "signe",
    ];

    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE old USING fts5(content, tokenize = \"porter unicode61 tokenchars '-_.'\");",
    )
    .unwrap();
    for (path, text) in docs {
        conn.execute(
            "INSERT INTO old(rowid, content) VALUES(?1, ?2)",
            (path.as_bytes()[2] - b'0', text),
        )
        .unwrap();
    }
    let before = |q: &str| -> Vec<String> {
        let Some(expr) = crate::memory::lexical::build_match_expr(q) else {
            return vec![];
        };
        let mut st = conn
            .prepare("SELECT rowid FROM old WHERE old MATCH ?1 ORDER BY rowid")
            .unwrap();
        let rows: Vec<i64> = st
            .query_map([expr], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        rows.into_iter().map(|n| format!("p/{n}")).collect()
    };

    let default = engine(LexicalProfile::Default).await;
    let multi = engine(LexicalProfile::Multilingual).await;
    for e in [&default, &multi] {
        load(e, docs.iter().map(|(p, t)| doc(p, t, None)).collect()).await;
    }
    println!(
        "{:<14} | {:<12} | {:<12} | {:<12}",
        "query", "before", "default", "multilingual"
    );
    for q in queries {
        let (b, d, m) = (before(q), found(&default, q).await, found(&multi, q).await);
        println!(
            "{q:<14} | {:<12} | {:<12} | {:<12}",
            b.join(","),
            d.join(","),
            m.join(",")
        );
    }
}
