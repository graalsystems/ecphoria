//! Read-path leak tests for per-memory ACLs (core side).
//!
//! Every test seeds a tenant with one unrestricted memory, one restricted to `user:a@x.fr` and one
//! restricted to `[]` (visible to nobody), then asks what each kind of caller gets:
//!
//! - **anonymous**: no principals, `AclView::unrestricted_only()`
//! - **a**: holds `user:a@x.fr`
//! - **bypass**: internal / admin

use super::*;
use crate::engine::tests::{inmem_config, ConstEmbedding};
use crate::memory::acl::DocFacets;
use std::collections::HashSet;

const T: &str = "acme";

struct Seeded {
    engine: EcphoriaEngine,
    scope: MemoryScope,
    open: uuid::Uuid,
    mine: uuid::Uuid,
    nobody: uuid::Uuid,
}

fn principals(p: &[&str]) -> Vec<String> {
    p.iter().map(|s| s.to_string()).collect()
}

async fn seed_with(mut cfg: CoreConfig, vectors: bool) -> Seeded {
    cfg.embedding.dimension = 8;
    let mut engine = EcphoriaEngine::new(cfg).await.unwrap();
    if vectors {
        engine.set_embedding_for_test(Arc::new(ConstEmbedding { dim: 8 }));
    }
    let scope = MemoryScope::tenant(T);
    let add = |subject: &'static str, text: &'static str, acl: Option<Vec<String>>| {
        let mut input = MemoryInput::new(scope.clone(), text)
            .with_subject(subject)
            .with_project("kb")
            .with_facets(DocFacets {
                source: Some("confluence".into()),
                container: Some("ENG".into()),
                lang: None,
                modified_at: None,
            });
        if let Some(a) = acl {
            input = input.with_acl(a);
        }
        input
    };
    let id = |added: MemoryAdd| added.memory.id;
    let open = id(engine
        .memory_add(add(
            "doc/open",
            "quorum lease handoff is documented here",
            None,
        ))
        .await
        .unwrap());
    let mine = id(engine
        .memory_add(add(
            "doc/mine",
            "quorum lease handoff secret for a",
            Some(principals(&["user:a@x.fr"])),
        ))
        .await
        .unwrap());
    let nobody = id(engine
        .memory_add(add(
            "doc/nobody",
            "quorum lease handoff sealed for nobody",
            Some(vec![]),
        ))
        .await
        .unwrap());
    Seeded {
        engine,
        scope,
        open,
        mine,
        nobody,
    }
}

async fn seed(vectors: bool) -> Seeded {
    seed_with(inmem_config(), vectors).await
}

impl Seeded {
    fn anonymous(&self) -> AclView {
        self.engine.acl_view(T, &[])
    }
    fn a(&self) -> AclView {
        self.engine.acl_view(T, &principals(&["user:a@x.fr"]))
    }
    fn other(&self) -> AclView {
        self.engine
            .acl_view(T, &principals(&["user:b@x.fr", "org:all"]))
    }

    /// `(anonymous, a, bypass)` ids visible through `f`.
    async fn matrix<F, Fut>(&self, f: F) -> [HashSet<uuid::Uuid>; 3]
    where
        F: Fn(AclView) -> Fut,
        Fut: std::future::Future<Output = HashSet<uuid::Uuid>>,
    {
        [
            f(self.anonymous()).await,
            f(self.a()).await,
            f(AclView::Bypass).await,
        ]
    }

    fn expect(&self, got: &[HashSet<uuid::Uuid>; 3], what: &str) {
        let set = |ids: &[uuid::Uuid]| ids.iter().copied().collect::<HashSet<_>>();
        assert_eq!(got[0], set(&[self.open]), "{what}: anonymous");
        assert_eq!(got[1], set(&[self.open, self.mine]), "{what}: user a");
        assert_eq!(
            got[2],
            set(&[self.open, self.mine, self.nobody]),
            "{what}: bypass"
        );
    }
}

fn ids(hits: Vec<MemoryHit>) -> HashSet<uuid::Uuid> {
    hits.into_iter().map(|h| h.memory.id).collect()
}

fn mem_ids(mems: Vec<Memory>) -> HashSet<uuid::Uuid> {
    mems.into_iter().map(|m| m.id).collect()
}

#[tokio::test]
async fn search_lexical_arm_honours_the_view() {
    let s = seed(false).await;
    let s = &s;
    let got = s
        .matrix(|v| async move {
            ids(s
                .engine
                .memory_search_with_view(
                    "quorum lease handoff",
                    &s.scope,
                    10,
                    &SearchFilter::default(),
                    None,
                    &v,
                )
                .await
                .unwrap())
        })
        .await;
    s.expect(&got, "lexical search");
}

#[tokio::test]
async fn search_vector_arm_honours_the_view() {
    // A query with no lexical match: only the vector arm (every const vector is identical) can
    // return anything, so this isolates the filtered k-NN.
    let s = seed(true).await;
    let s = &s;
    let got = s
        .matrix(|v| async move {
            ids(s
                .engine
                .memory_search_with_view(
                    "zzzz unrelated",
                    &s.scope,
                    10,
                    &SearchFilter::default(),
                    None,
                    &v,
                )
                .await
                .unwrap())
        })
        .await;
    s.expect(&got, "vector search");
}

#[tokio::test]
async fn search_fallback_and_empty_query_honour_the_view() {
    // No provider and no lexical match -> the importance/recency fallback; empty query -> recency.
    let s = seed(false).await;
    let s = &s;
    for query in ["zzzz unrelated", ""] {
        let got = s
            .matrix(|v| async move {
                ids(s
                    .engine
                    .memory_search_with_view(
                        query,
                        &s.scope,
                        10,
                        &SearchFilter::default(),
                        None,
                        &v,
                    )
                    .await
                    .unwrap())
            })
            .await;
        s.expect(&got, &format!("fallback for {query:?}"));
    }
}

#[tokio::test]
async fn search_facet_filters_apply_inside_both_arms() {
    let s = seed(true).await;
    let s = &s;
    let f = |container: &str| SearchFilter {
        project: Some("kb".into()),
        containers: vec![container.into()],
        ..Default::default()
    };
    for query in ["quorum lease handoff", "zzzz unrelated"] {
        let hit = |filter: SearchFilter, v: AclView| {
            let engine = &s.engine;
            let scope = &s.scope;
            async move {
                ids(engine
                    .memory_search_with_view(query, scope, 10, &filter, None, &v)
                    .await
                    .unwrap())
            }
        };
        assert_eq!(hit(f("ENG"), AclView::Bypass).await.len(), 3, "{query}");
        assert!(hit(f("OPS"), AclView::Bypass).await.is_empty(), "{query}");
        assert_eq!(
            hit(f("ENG"), s.anonymous()).await,
            HashSet::from([s.open]),
            "{query}"
        );
    }
}

#[tokio::test]
async fn search_survives_a_selective_view_over_a_large_corpus() {
    // 300 restricted memories rank better than the one open memory; with k = 5 a post-filter over
    // the top-k finds nothing. Both arms must still return it.
    let s = seed(true).await;
    let s = &s;
    for i in 0..300 {
        s.engine
            .memory_add(
                MemoryInput::new(s.scope.clone(), format!("quorum quorum quorum lease {i}"))
                    .with_subject(format!("doc/secret-{i}"))
                    .with_acl(principals(&["group:hr"])),
            )
            .await
            .unwrap();
    }
    for query in ["quorum lease handoff", "zzzz unrelated"] {
        let hits = s
            .engine
            .memory_search_with_view(
                query,
                &s.scope,
                5,
                &SearchFilter::default(),
                None,
                &s.anonymous(),
            )
            .await
            .unwrap();
        assert_eq!(ids(hits), HashSet::from([s.open]), "{query}");
    }
}

#[tokio::test]
async fn a_stale_index_entry_cannot_leak_a_row() {
    // Both derived indexes are advisory: make them lie (say "unrestricted") about a restricted row
    // and check that the DuckDB re-check still hides it.
    let s = seed(true).await;
    let s = &s;
    assert!(s.engine.lexical_index.set_acl(s.mine, None).unwrap());
    assert!(s
        .engine
        .memory_index
        .update_attrs(s.mine, EntryAttrs::default()));
    assert!(s.engine.lexical_index.set_acl(s.nobody, None).unwrap());
    assert!(s
        .engine
        .memory_index
        .update_attrs(s.nobody, EntryAttrs::default()));
    for query in ["quorum lease handoff", "zzzz unrelated"] {
        let hits = s
            .engine
            .memory_search_with_view(
                query,
                &s.scope,
                10,
                &SearchFilter::default(),
                None,
                &s.anonymous(),
            )
            .await
            .unwrap();
        assert_eq!(
            ids(hits),
            HashSet::from([s.open]),
            "stale entry leaked for {query}"
        );
    }
}

#[tokio::test]
async fn other_callers_see_only_what_their_principals_intersect() {
    let s = seed(true).await;
    let s = &s;
    // b / org:all holds none of the restricted principals.
    let hits = s
        .engine
        .memory_search_with_view(
            "quorum lease handoff",
            &s.scope,
            10,
            &SearchFilter::default(),
            None,
            &s.other(),
        )
        .await
        .unwrap();
    assert_eq!(ids(hits), HashSet::from([s.open]));
}

#[tokio::test]
async fn shared_search_filters_grantor_scopes_with_the_same_view() {
    let engine = EcphoriaEngine::new(inmem_config()).await.unwrap();
    let alice = MemoryScope {
        tenant_id: T.into(),
        user_id: Some("alice".into()),
        agent_id: None,
        session_id: None,
    };
    let bob = MemoryScope {
        user_id: Some("bob".into()),
        ..alice.clone()
    };
    let shared_open = engine
        .memory_add(MemoryInput::new(bob.clone(), "sushi night is friday").with_subject("bob/open"))
        .await
        .unwrap()
        .memory
        .id;
    engine
        .memory_add(
            MemoryInput::new(bob.clone(), "sushi budget is confidential")
                .with_subject("bob/secret")
                .with_acl(principals(&["group:finance"])),
        )
        .await
        .unwrap();
    engine.grant_share(T, "alice", "bob").await.unwrap();
    let anon = engine.acl_view(T, &[]);
    let hits = engine
        .memory_search_shared_with_view("sushi", &alice, 10, &SearchFilter::default(), &anon)
        .await
        .unwrap();
    assert_eq!(ids(hits), HashSet::from([shared_open]));
    // Legacy (internal) form still sees both.
    assert_eq!(
        engine
            .memory_search_shared("sushi", &alice, 10)
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn get_list_all_pending_history_as_of_provenance_honour_the_view() {
    let s = seed(false).await;
    let s = &s;
    let e = &s.engine;

    // GET by id: 404-shaped (None) for a row the view does not permit, with or without tenant.
    for tenant in [Some(T), None] {
        let got = s
            .matrix(|v| async move {
                let mut out = HashSet::new();
                for id in [s.open, s.mine, s.nobody] {
                    if let Some(m) = e.memory_get_with_view(id, tenant, &v).await.unwrap() {
                        out.insert(m.id);
                    }
                }
                out
            })
            .await;
        s.expect(&got, "get by id");
    }
    // A foreign tenant never sees the row, whatever the view.
    assert!(e
        .memory_get_with_view(s.open, Some("other"), &AclView::Bypass)
        .await
        .unwrap()
        .is_none());

    let got = s
        .matrix(|v| async move { mem_ids(e.memory_all_with_view(&s.scope, 10, &v).await.unwrap()) })
        .await;
    s.expect(&got, "memory_all");

    let got = s
        .matrix(|v| async move {
            mem_ids(
                e.memory_list_with_view(&s.scope, 10, 0, &Default::default(), &v)
                    .await
                    .unwrap(),
            )
        })
        .await;
    s.expect(&got, "memory_list");

    // Pagination stays full: page size 1 over the anonymous view walks exactly the open row.
    let page = e
        .memory_list_with_view(&s.scope, 1, 0, &Default::default(), &s.anonymous())
        .await
        .unwrap();
    assert_eq!(mem_ids(page), HashSet::from([s.open]));

    let got = s
        .matrix(|v| async move {
            let mut out = HashSet::new();
            for subject in ["doc/open", "doc/mine", "doc/nobody"] {
                out.extend(mem_ids(
                    e.memory_history_with_view(&s.scope, subject, &v)
                        .await
                        .unwrap(),
                ));
                if let Some(m) = e
                    .memory_as_of_with_view(&s.scope, subject, chrono::Utc::now(), &v)
                    .await
                    .unwrap()
                {
                    out.insert(m.id);
                }
            }
            out
        })
        .await;
    s.expect(&got, "history + as_of");

    let got = s
        .matrix(|v| async move {
            let mut out = HashSet::new();
            for id in [s.open, s.mine, s.nobody] {
                if let Some(p) = e
                    .memory_provenance_with_view(id, Some(T), &v)
                    .await
                    .unwrap()
                {
                    out.insert(p.memory.id);
                    assert!(p.history.iter().all(|h| v.permits_acl(h.acl.as_deref())));
                }
            }
            out
        })
        .await;
    s.expect(&got, "provenance");

    // Pending proposals: same rule.
    let mut ids3 = Vec::new();
    for (subject, acl) in [
        ("p/open", None),
        ("p/mine", Some(principals(&["user:a@x.fr"]))),
        ("p/nobody", Some(vec![])),
    ] {
        let mut input = MemoryInput::new(s.scope.clone(), "proposal text").with_subject(subject);
        if let Some(a) = acl {
            input = input.with_acl(a);
        }
        ids3.push(e.memory_propose(input).await.unwrap().id);
    }
    let pend = |v: AclView| async move {
        mem_ids(e.memory_pending_with_view(&s.scope, 10, &v).await.unwrap())
    };
    assert_eq!(pend(s.anonymous()).await, HashSet::from([ids3[0]]));
    assert_eq!(pend(s.a()).await, HashSet::from([ids3[0], ids3[1]]));
    assert_eq!(pend(AclView::Bypass).await.len(), 3);
}

#[tokio::test]
async fn contradiction_queue_does_not_reveal_restricted_members() {
    let mut cfg = inmem_config();
    cfg.memory.cognition.contradiction_review = true;
    let engine = EcphoriaEngine::new(cfg).await.unwrap();
    let scope = MemoryScope::tenant(T);
    for (text, acl) in [
        ("deploy target is blue", None),
        ("deploy target is green", Some(principals(&["group:ops"]))),
    ] {
        let mut input = MemoryInput::new(scope.clone(), text).with_subject("deploy.target");
        if let Some(a) = acl {
            input = input.with_acl(a);
        }
        engine.memory_add(input).await.unwrap();
    }
    let anon = engine.acl_view(T, &[]);
    assert!(
        engine
            .memory_contradictions_with_view(&scope, &anon)
            .await
            .unwrap()
            .is_empty(),
        "one permitted member is not a contradiction, and must not hint at the other"
    );
    let ops = engine.acl_view(T, &principals(&["group:ops"]));
    assert_eq!(
        engine
            .memory_contradictions_with_view(&scope, &ops)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(engine.memory_contradictions(&scope).await.unwrap().len(), 1);
}

#[tokio::test]
async fn graph_reads_and_expansion_drop_edges_of_restricted_memories() {
    let mut cfg = inmem_config();
    cfg.memory.cognition.graph_expansion = true;
    let s = seed_with(cfg, false).await;
    let s = &s;
    let e = &s.engine;
    // An edge extracted from the restricted memory, one from the open memory, one linked by hand.
    e.memory_link(T, "zeta", "owns", "omega", Some(s.mine))
        .await
        .unwrap();
    e.memory_link(T, "zeta", "reports", "sigma", Some(s.nobody))
        .await
        .unwrap();
    e.memory_link(T, "zeta", "knows", "kappa", Some(s.open))
        .await
        .unwrap();
    e.memory_link(T, "zeta", "likes", "tau", None)
        .await
        .unwrap();
    // An edge whose source memory row is gone: hidden (its ACL cannot be known).
    e.memory_link(T, "zeta", "orphaned", "ghost", Some(uuid::Uuid::new_v4()))
        .await
        .unwrap();

    let dsts = |edges: Vec<crate::memory::cognition::Edge>| -> HashSet<String> {
        edges.into_iter().map(|e| e.dst).collect()
    };
    let want_anon: HashSet<String> = ["kappa", "tau"].iter().map(|s| s.to_string()).collect();
    let mut want_a = want_anon.clone();
    want_a.insert("omega".into());
    let want_all: HashSet<String> = ["kappa", "tau", "omega", "sigma", "ghost"]
        .iter()
        .map(|s| s.to_string())
        .collect();

    for (view, want) in [
        (s.anonymous(), &want_anon),
        (s.a(), &want_a),
        (AclView::Bypass, &want_all),
    ] {
        assert_eq!(
            &dsts(
                e.memory_neighbors_with_view(T, "zeta", 50, &view)
                    .await
                    .unwrap()
            ),
            want,
            "neighbors"
        );
        assert_eq!(
            &dsts(
                e.memory_neighbors_as_of_with_view(T, "zeta", chrono::Utc::now(), 50, &view)
                    .await
                    .unwrap()
            ),
            want,
            "neighbors as of"
        );
        assert_eq!(
            &dsts(e.memory_edges_with_view(T, 50, &view).await.unwrap()),
            want,
            "edges"
        );
        assert_eq!(
            &dsts(
                e.memory_subgraph_with_view(T, "zeta", 2, 50, &view)
                    .await
                    .unwrap()
            ),
            want,
            "subgraph"
        );
    }
    // Analytics are computed over the permitted graph only.
    let nodes = |c: Vec<crate::memory::graph_analytics::NodeCentrality>| -> HashSet<String> {
        c.into_iter().map(|n| n.node).collect()
    };
    let anon = s.anonymous();
    assert!(!nodes(e.graph_centrality_with_view(T, None, &anon).await.unwrap()).contains("omega"));
    assert!(e
        .graph_path_with_view(T, "zeta", "omega", None, &anon)
        .await
        .unwrap()
        .is_none());
    assert!(e
        .graph_path_with_view(T, "zeta", "omega", None, &s.a())
        .await
        .unwrap()
        .is_some());
    assert!(e
        .graph_communities_with_view(T, None, &anon)
        .await
        .unwrap()
        .iter()
        .flatten()
        .all(|n| n != "omega" && n != "sigma"));

    // Graph expansion: the query names an entity whose edge points at the restricted memory. The
    // restricted memory must not be pulled in "by association".
    for (view, expect_mine) in [(s.anonymous(), false), (s.a(), true)] {
        let hits = e
            .memory_search_with_view("zeta", &s.scope, 10, &SearchFilter::default(), None, &view)
            .await
            .unwrap();
        let got = ids(hits);
        assert_eq!(got.contains(&s.mine), expect_mine, "graph arm for {view:?}");
        assert!(!got.contains(&s.nobody));
    }
}

#[tokio::test]
async fn sql_over_memories_exposes_only_unrestricted_rows_to_non_bypass_callers() {
    let s = seed(false).await;
    let s = &s;
    let e = &s.engine;
    e.memory_link(T, "zeta", "owns", "omega", Some(s.mine))
        .await
        .unwrap();
    e.memory_link(T, "zeta", "knows", "kappa", Some(s.open))
        .await
        .unwrap();
    e.memory_link(T, "zeta", "likes", "tau", None)
        .await
        .unwrap();
    let blob = |m: Option<uuid::Uuid>| {
        e.attachment_put(T, m, "text/plain", None, bytes::Bytes::from_static(b"x"))
    };
    let att_open = blob(Some(s.open)).await.unwrap().id;
    let att_mine = blob(Some(s.mine)).await.unwrap().id;
    let att_free = blob(None).await.unwrap().id;

    let col = |rows: Vec<serde_json::Value>, k: &str| -> HashSet<String> {
        rows.iter()
            .map(|r| r[k].as_str().unwrap_or_default().to_string())
            .collect()
    };
    let set = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<HashSet<_>>();
    let anon = s.anonymous();
    let a = s.a();

    // memories — tenant-bound and global (tenant None) paths.
    let sql = "SELECT subject FROM memories ORDER BY subject";
    for view in [&anon, &a] {
        let rows = e
            .query_sql_for_tenant_with_view(sql, T, view)
            .await
            .unwrap();
        assert_eq!(col(rows, "subject"), set(&["doc/open"]), "{view:?} tenant");
        let rows = e.query_sql_with_view(sql, view).await.unwrap();
        assert_eq!(col(rows, "subject"), set(&["doc/open"]), "{view:?} global");
    }
    let rows = e
        .query_sql_for_tenant_with_view(sql, T, &AclView::Bypass)
        .await
        .unwrap();
    assert_eq!(
        col(rows, "subject"),
        set(&["doc/open", "doc/mine", "doc/nobody"])
    );
    // The legacy entry point is the unfiltered one.
    assert_eq!(e.query_sql_for_tenant(sql, T).await.unwrap().len(), 3);

    // Aggregates and joins must not see restricted rows either.
    let rows = e
        .query_sql_for_tenant_with_view("SELECT count(*)::VARCHAR AS n FROM memories", T, &anon)
        .await
        .unwrap();
    assert_eq!(rows[0]["n"], "1");
    let rows = e
        .query_sql_for_tenant_with_view(
            "SELECT m.subject FROM memories m JOIN memory_edges g ON g.source_memory_id = m.id",
            T,
            &anon,
        )
        .await
        .unwrap();
    assert_eq!(col(rows, "subject"), set(&["doc/open"]));

    // memory_edges: the edge extracted from the restricted memory is gone; hand-made stays.
    let rows = e
        .query_sql_for_tenant_with_view("SELECT dst FROM memory_edges", T, &anon)
        .await
        .unwrap();
    assert_eq!(col(rows, "dst"), set(&["kappa", "tau"]));
    let rows = e
        .query_sql_for_tenant_with_view("SELECT dst FROM memory_edges", T, &AclView::Bypass)
        .await
        .unwrap();
    assert_eq!(col(rows, "dst"), set(&["kappa", "tau", "omega"]));
    let rows = e
        .query_sql_with_view("SELECT dst FROM memory_edges", &anon)
        .await
        .unwrap();
    assert_eq!(col(rows, "dst"), set(&["kappa", "tau"]));

    // memory_attachments.
    let rows = e
        .query_sql_for_tenant_with_view("SELECT id FROM memory_attachments", T, &anon)
        .await
        .unwrap();
    assert_eq!(
        col(rows, "id"),
        set(&[&att_open.to_string(), &att_free.to_string()])
    );
    assert!(!col(
        e.query_sql_with_view("SELECT id FROM memory_attachments", &anon)
            .await
            .unwrap(),
        "id"
    )
    .contains(&att_mine.to_string()));

    // memory_grants: users, not rows — still tenant-scoped, still queryable.
    e.grant_share(T, "alice", "bob").await.unwrap();
    let rows = e
        .query_sql_for_tenant_with_view("SELECT grantee_user_id FROM memory_grants", T, &anon)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);

    // The ACL registry is unqueryable for everybody, however it is spelled or joined.
    for sql in [
        "SELECT * FROM memory_acl_sets",
        "SELECT * FROM main.memory_acl_sets",
        "SELECT m.id FROM memories m JOIN memory_acl_sets s ON s.set_id = m.acl_set",
        "SELECT * FROM memories WHERE acl_set IN (SELECT set_id FROM memory_acl_sets)",
    ] {
        for view in [&anon, &a, &AclView::Bypass] {
            assert!(
                e.query_sql_for_tenant_with_view(sql, T, view)
                    .await
                    .is_err(),
                "{sql} must be refused ({view:?}, tenant)"
            );
            assert!(
                e.query_sql_with_view(sql, view).await.is_err(),
                "{sql} must be refused ({view:?}, global)"
            );
        }
    }
    // Internal per-tenant views are not addressable by name, restricted ones included.
    let view_name = EpisodicStore::tenant_scoped_view_name("memories", T);
    for name in [
        view_name.clone(),
        format!("{view_name}_open"),
        "memories__t_open_all".into(),
    ] {
        assert!(
            e.query_sql_for_tenant_with_view(&format!("SELECT * FROM {name}"), T, &anon)
                .await
                .is_err(),
            "{name} must not be addressable"
        );
    }
}

#[tokio::test]
async fn attachments_follow_the_memory_they_belong_to() {
    let s = seed(false).await;
    let s = &s;
    let e = &s.engine;
    let put = |m: Option<uuid::Uuid>| {
        e.attachment_put(
            T,
            m,
            "text/plain",
            Some("f.txt".into()),
            bytes::Bytes::from_static(b"payload"),
        )
    };
    let open = put(Some(s.open)).await.unwrap().id;
    let mine = put(Some(s.mine)).await.unwrap().id;
    let free = put(None).await.unwrap().id;
    let ghost = put(Some(uuid::Uuid::new_v4())).await.unwrap().id;

    let listed = |v: AclView| async move {
        e.attachment_list_with_view(T, None, 50, &v)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect::<HashSet<_>>()
    };
    assert_eq!(listed(s.anonymous()).await, HashSet::from([open, free]));
    assert_eq!(listed(s.a()).await, HashSet::from([open, mine, free]));
    assert_eq!(listed(AclView::Bypass).await.len(), 4);
    assert!(listed(AclView::Bypass).await.contains(&ghost));
    // Filtering by memory id cannot be used to probe a restricted memory either.
    assert!(e
        .attachment_list_with_view(T, Some(s.mine), 50, &s.anonymous())
        .await
        .unwrap()
        .is_empty());
    // Download.
    assert!(e
        .attachment_get_with_view(T, mine, &s.anonymous())
        .await
        .unwrap()
        .is_none());
    assert!(e
        .attachment_get_with_view(T, mine, &s.a())
        .await
        .unwrap()
        .is_some());
    assert!(e
        .attachment_get_with_view(T, open, &s.anonymous())
        .await
        .unwrap()
        .is_some());
    assert!(e
        .attachment_get_with_view(T, ghost, &s.anonymous())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn published_view_never_serves_a_restricted_memory() {
    let engine = EcphoriaEngine::new(inmem_config()).await.unwrap();
    let scope = MemoryScope::tenant(T);
    let mut open = MemoryInput::new(scope.clone(), "public note").with_subject("pub/open");
    open.metadata = serde_json::json!({"published": true});
    let mut secret = MemoryInput::new(scope.clone(), "published but restricted")
        .with_subject("pub/secret")
        .with_acl(principals(&["group:hr"]));
    secret.metadata = serde_json::json!({"published": true});
    engine.memory_add(open).await.unwrap();
    engine.memory_add(secret).await.unwrap();
    let got = engine.memory_published(T, 10).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].subject.as_deref(), Some("pub/open"));
}

#[tokio::test]
async fn reopening_rebuilds_both_indexes_with_acls_and_facets() {
    let tmp = tempfile::TempDir::new().unwrap();
    let p = |f: &str| tmp.path().join(f).to_string_lossy().to_string();
    let cfg = || {
        let mut c = CoreConfig::in_memory();
        c.memory.episodic.db_path = p("episodic.duckdb");
        c.memory.state.db_path = p("state.db");
        c.memory.cognition.db_path = p("mem.duckdb");
        c.runtime.db_path = p("runtime.db");
        c.memory.semantic.index_dir = p("vectors");
        c.embedding.dimension = 8;
        c
    };
    let scope = MemoryScope::tenant(T);
    let (open, secret) = {
        let mut engine = EcphoriaEngine::new(cfg()).await.unwrap();
        engine.set_embedding_for_test(Arc::new(ConstEmbedding { dim: 8 }));
        let open = engine
            .memory_add(
                MemoryInput::new(scope.clone(), "quorum lease handoff open").with_subject("d/open"),
            )
            .await
            .unwrap()
            .memory
            .id;
        let secret = engine
            .memory_add(
                MemoryInput::new(scope.clone(), "quorum lease handoff secret")
                    .with_subject("d/secret")
                    .with_acl(principals(&["group:hr"])),
            )
            .await
            .unwrap()
            .memory
            .id;
        engine.persist().await.unwrap();
        (open, secret)
    };

    // Replace the lexical file with one written by the previous layout (no ACL columns, and a
    // stale entry for the secret that claims nothing about permissions).
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", p("mem.fts.sqlite")));
    }
    {
        let conn = rusqlite::Connection::open(p("mem.fts.sqlite")).unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE mem_docs (rowid INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
                                    scope TEXT NOT NULL, project TEXT);
             CREATE VIRTUAL TABLE mem_fts USING fts5(subject, content,
                                    tokenize = \"porter unicode61 tokenchars '-_.'\");
             INSERT INTO mem_docs(id, scope, project) VALUES('{secret}', 'x', NULL);
             INSERT INTO mem_fts(rowid, subject, content) VALUES(1, 'd/secret', 'quorum lease handoff secret');"
        ))
        .unwrap();
    }

    let mut engine = EcphoriaEngine::new(cfg()).await.unwrap();
    engine.set_embedding_for_test(Arc::new(ConstEmbedding { dim: 8 }));
    assert!(!engine.lexical_index.was_migrated() || engine.lexical_index.len() == 2);
    assert_eq!(
        engine.lexical_index.len(),
        2,
        "boot refilled the migrated index"
    );
    for query in ["quorum lease handoff", "zzzz unrelated"] {
        let anon = engine.acl_view(T, &[]);
        let hits = engine
            .memory_search_with_view(query, &scope, 10, &SearchFilter::default(), None, &anon)
            .await
            .unwrap();
        assert_eq!(
            ids(hits),
            HashSet::from([open]),
            "{query}: anonymous after reopen"
        );
        let hr = engine.acl_view(T, &principals(&["group:hr"]));
        let hits = engine
            .memory_search_with_view(query, &scope, 10, &SearchFilter::default(), None, &hr)
            .await
            .unwrap();
        assert_eq!(
            ids(hits),
            HashSet::from([open, secret]),
            "{query}: hr after reopen"
        );
    }
}

#[tokio::test]
async fn an_unrestricted_corpus_does_no_acl_work_per_row() {
    // The hot path with no ACL anywhere: no registry entry for the tenant, the view resolves to an
    // empty allowed-set, and every row short-circuits on `acl_set IS NULL`.
    let engine = EcphoriaEngine::new(inmem_config()).await.unwrap();
    let scope = MemoryScope::tenant(T);
    engine
        .memory_add(MemoryInput::new(scope.clone(), "plain note about leases").with_subject("a"))
        .await
        .unwrap();
    assert!(engine.memory_store.acl_registry().is_empty(T));
    let view = engine.acl_view(T, &principals(&["user:a@x.fr"]));
    assert_eq!(view, AclView::unrestricted_only());
    // The SQL clause is the cheapest possible one, and permits_acl never hashes a `None`.
    assert_eq!(view.sql_clause("acl_set"), " AND acl_set IS NULL");
    let hits = engine
        .memory_search_with_view("leases", &scope, 5, &SearchFilter::default(), None, &view)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
}

/// Semantic dedup merges a near-duplicate into the old row (superseding it). Across audiences that
/// would either hide a new open fact inside a restricted row or publish a restricted one, so the
/// candidate must carry the same ACL as the input.
#[tokio::test]
async fn semantic_dedup_never_merges_across_audiences() {
    let mut cfg = inmem_config();
    cfg.embedding.dimension = 8;
    let mut engine = EcphoriaEngine::new(cfg).await.unwrap();
    engine.set_embedding_for_test(Arc::new(ConstEmbedding { dim: 8 }));
    let scope = MemoryScope::tenant(T);
    // Every vector is identical (similarity 1.0), so any neighbour is a dedup candidate.
    let sealed = engine
        .memory_add(
            MemoryInput::new(scope.clone(), "restricted board note")
                .with_acl(vec!["user:a@x.fr".to_string()]),
        )
        .await
        .unwrap();
    assert_eq!(sealed.outcome, MemoryOutcome::Inserted);

    let open = engine
        .memory_add(MemoryInput::new(scope.clone(), "an open announcement"))
        .await
        .unwrap();
    assert_eq!(
        open.outcome,
        MemoryOutcome::Inserted,
        "an unrestricted write must not merge into a restricted row"
    );
    let still = engine
        .memory_get_with_view(sealed.memory.id, Some(T), &AclView::Bypass)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        still.state,
        MemoryState::Active,
        "the restricted row is untouched"
    );

    // Same audience: merges.
    let again = engine
        .memory_add(
            MemoryInput::new(scope.clone(), "restricted board note, revised")
                .with_acl(vec!["user:a@x.fr".to_string()]),
        )
        .await
        .unwrap();
    assert_eq!(again.outcome, MemoryOutcome::Merged);
    // A different audience does not.
    let other = engine
        .memory_add(
            MemoryInput::new(scope.clone(), "another sealed note")
                .with_acl(vec!["user:b@x.fr".to_string()]),
        )
        .await
        .unwrap();
    assert_eq!(other.outcome, MemoryOutcome::Inserted);
}

/// Consolidation writes an unrestricted summary and expires its sources, so it may only touch
/// unrestricted rows: folding a restricted one would publish it.
#[tokio::test]
async fn consolidation_leaves_restricted_memories_alone() {
    let mut cfg = inmem_config();
    cfg.embedding.dimension = 8;
    let mut engine = EcphoriaEngine::new(cfg).await.unwrap();
    engine.set_embedding_for_test(Arc::new(ConstEmbedding { dim: 8 }));
    let scope = MemoryScope::tenant(T);
    for (subject, text, acl) in [
        ("a/1", "open fact one", None),
        ("a/2", "open fact two", None),
        ("a/3", "open fact three", None),
        (
            "s/1",
            "SEALED-CONTENT-ONE",
            Some(vec!["user:a@x.fr".to_string()]),
        ),
        ("s/2", "SEALED-CONTENT-TWO", Some(vec![])),
    ] {
        let mut input = MemoryInput::new(scope.clone(), text).with_subject(subject);
        if let Some(a) = acl {
            input = input.with_acl(a);
        }
        engine.memory_add(input).await.unwrap();
    }

    let (summary, expired) = engine
        .memory_consolidate_plan(&scope, 1)
        .await
        .unwrap()
        .expect("three open rows, keep one");
    assert!(!summary.content.contains("SEALED"), "{}", summary.content);
    assert_eq!(expired.len(), 2, "only open rows are folded");

    let plans = engine
        .memory_consolidate_similar_plan(&scope, 0.5)
        .await
        .unwrap();
    for (input, expired) in &plans {
        assert!(!input.content.contains("SEALED"), "{}", input.content);
        for id in expired {
            let m = engine
                .memory_get_with_view(*id, Some(T), &AclView::Bypass)
                .await
                .unwrap()
                .unwrap();
            assert!(
                m.acl.is_none(),
                "a restricted row was scheduled for folding"
            );
        }
    }
    assert_eq!(
        mem_ids(
            engine
                .memory_all_with_view(&scope, 100, &AclView::Bypass)
                .await
                .unwrap()
        )
        .len(),
        5
    );
}
