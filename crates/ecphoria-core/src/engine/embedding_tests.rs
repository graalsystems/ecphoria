//! Embedding plumbing: the asymmetric task prefixes reach the provider on the right path, and the
//! `/admin/memory/reembed` walk advances instead of replaying its first page.
//!
//! No model is run. The prefixes are checked against (a) a recording fake provider and (b) the real
//! Ollama and OpenAI-compatible HTTP providers talking to a throwaway local server that records the
//! request bodies, so what is asserted is the text that would have gone on the wire.

use super::*;
use crate::engine::tests::inmem_config;
use parking_lot::Mutex as PlMutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A local HTTP server that answers embedding requests with a fixed unit vector and records every
/// input text. Understands Ollama (`/api/embed`) and OpenAI-style (`/embeddings`) bodies.
struct FakeEmbeddingServer {
    url: String,
    seen: Arc<PlMutex<Vec<String>>>,
}

impl FakeEmbeddingServer {
    async fn start(dim: usize) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen: Arc<PlMutex<Vec<String>>> = Arc::default();
        let recorded = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let recorded = recorded.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let (head_end, len) = loop {
                        let Ok(n) = sock.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = String::from_utf8_lossy(&buf[..p]).to_lowercase();
                            let len = head
                                .lines()
                                .find_map(|l| l.strip_prefix("content-length:"))
                                .and_then(|v| v.trim().parse::<usize>().ok())
                                .unwrap_or(0);
                            break (p + 4, len);
                        }
                    };
                    while buf.len() < head_end + len {
                        let Ok(n) = sock.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let body: serde_json::Value =
                        serde_json::from_slice(&buf[head_end..head_end + len]).unwrap_or_default();
                    let inputs: Vec<String> = body["input"]
                        .as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(|v| v.as_str().map(str::to_string))
                                .collect()
                        })
                        .unwrap_or_default();
                    recorded.lock().extend(inputs.iter().cloned());
                    let mut v = vec![0.0f32; dim];
                    v[0] = 1.0;
                    let vectors: Vec<Vec<f32>> = inputs.iter().map(|_| v.clone()).collect();
                    let payload = if head.contains("/api/embed") {
                        serde_json::json!({ "embeddings": vectors })
                    } else {
                        let data: Vec<_> = vectors
                            .iter()
                            .map(|e| serde_json::json!({ "embedding": e }))
                            .collect();
                        serde_json::json!({ "data": data })
                    };
                    let payload = payload.to_string();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        Self { url, seen }
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.seen.lock())
    }
}

fn e5_config(provider: &str, url: &str) -> crate::config::CoreConfig {
    let mut c = inmem_config();
    c.embedding.provider = provider.into();
    c.embedding.model = "multilingual-e5-small".into();
    c.embedding.dimension = 8;
    c.embedding.openai_base_url = url.into();
    c.embedding.ollama_url = url.into();
    c.embedding.query_prefix = Some("query: ".into());
    c.embedding.document_prefix = Some("passage: ".into());
    c
}

async fn check_prefixes(cfg: crate::config::CoreConfig, server: &FakeEmbeddingServer) {
    let e = EcphoriaEngine::new(cfg).await.unwrap();
    let scope = MemoryScope::user("alice");
    e.memory_add(MemoryInput::new(scope.clone(), "La facture de mars"))
        .await
        .unwrap();
    assert_eq!(server.take(), vec!["passage: La facture de mars"]);

    e.memory_search("facture de mars", &scope, 3).await.unwrap();
    assert_eq!(server.take(), vec!["query: facture de mars"]);

    // Documents are indexed with the document prefix, one per section.
    e.document_ingest_batch(
        &MemoryScope::tenant("acme"),
        "kb",
        None,
        vec![DocumentBatchItem {
            path: "d/1".into(),
            content: "Contenu du réseau".into(),
            ..Default::default()
        }],
    )
    .await
    .unwrap();
    let seen = server.take();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].starts_with("passage: "), "{seen:?}");

    e.embed_text("réseau").await.unwrap();
    assert_eq!(server.take(), vec!["query: réseau"]);
}

#[tokio::test]
async fn the_openai_compatible_provider_sends_prefixed_text() {
    let server = FakeEmbeddingServer::start(8).await;
    check_prefixes(e5_config("openai_compatible", &server.url), &server).await;
}

#[tokio::test]
async fn the_ollama_provider_sends_prefixed_text() {
    let server = FakeEmbeddingServer::start(8).await;
    check_prefixes(e5_config("ollama", &server.url), &server).await;
}

#[tokio::test]
async fn an_e5_model_gets_its_prefixes_without_any_setting_and_an_empty_string_turns_them_off() {
    let server = FakeEmbeddingServer::start(8).await;
    let mut cfg = e5_config("openai_compatible", &server.url);
    cfg.embedding.query_prefix = None;
    cfg.embedding.document_prefix = None;
    let e = EcphoriaEngine::new(cfg.clone()).await.unwrap();
    e.embed_text("réseau").await.unwrap();
    e.embed_document_text("réseau").await.unwrap();
    assert_eq!(server.take(), vec!["query: réseau", "passage: réseau"]);

    cfg.embedding.query_prefix = Some(String::new());
    cfg.embedding.document_prefix = Some(String::new());
    let e = EcphoriaEngine::new(cfg).await.unwrap();
    e.embed_text("réseau").await.unwrap();
    e.embed_document_text("réseau").await.unwrap();
    assert_eq!(server.take(), vec!["réseau", "réseau"]);
}

#[tokio::test]
async fn prefixes_deserialize_from_the_config_file() {
    let cfg: crate::config::EmbeddingConfig = toml::from_str(
        "model = \"multilingual-e5-large\"\nquery_prefix = \"query: \"\ndocument_prefix = \"passage: \"\n",
    )
    .unwrap();
    assert_eq!(
        cfg.resolved_prefixes(),
        ("query: ".to_string(), "passage: ".to_string())
    );
}

// ── Re-embedding walks the corpus ────────────────────────────────────────────────────────────

#[tokio::test]
async fn reembed_pages_through_more_rows_than_a_page() {
    let server = FakeEmbeddingServer::start(8).await;
    // Memories are stored first with no provider, then a provider is configured and re-embedded.
    let plain = {
        let mut c = inmem_config();
        c.embedding.dimension = 8;
        c
    };
    let mut e = EcphoriaEngine::new(plain).await.unwrap();
    let scope = MemoryScope::user("alice");
    let mut ids = Vec::new();
    for i in 0..7 {
        let m = Memory::new(scope.clone(), format!("souvenir numéro {i}"));
        ids.push(m.id);
        e.memory_apply_rows(vec![MemoryRow {
            memory: m,
            embedding: None,
        }])
        .await
        .unwrap();
    }
    let provider = crate::embedding::openai::OpenAiProvider::new("k".into(), "m".into(), 8)
        .with_base_url(server.url.clone());
    e.set_embedding_for_test(Arc::new(provider));

    let mut cursor: Option<EventCursor> = None;
    let (mut pages, mut done) = (0, 0usize);
    let mut seen_ids = std::collections::HashSet::new();
    loop {
        let page = e.memory_reembed_page(cursor.as_ref(), 3).await.unwrap();
        pages += 1;
        done += page.rows.len();
        for r in &page.rows {
            assert!(seen_ids.insert(r.memory.id), "the same row came back twice");
        }
        e.memory_apply_rows(page.rows).await.unwrap();
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
        assert!(pages < 10, "the walk does not advance");
    }
    assert_eq!((pages, done), (3, 7));
    for id in ids {
        assert!(e.memory_store.get_embedding(id).await.unwrap().is_some());
    }
    // One embedding request per memory — not 3 pages' worth replayed.
    assert_eq!(server.take().len(), 7);
}
