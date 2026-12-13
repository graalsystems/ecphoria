//! The HTTP gateway over TLS: a real `GatewayServer` on port 0 with a certificate generated in the
//! test, called over https with that certificate as the only extra root.

#![cfg(test)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ecphoria_cluster::ClusterCoordinator;
use ecphoria_core::EcphoriaEngine;

use crate::server::{GatewayConfig, GatewayServer};
use crate::tls::GatewayTlsConfig;

/// The hop deadline the tests give the forwarding client.
const HOP: Duration = Duration::from_secs(30);

struct Pem {
    cert: String,
    key: String,
}

fn self_signed(names: &[&str], ca: bool) -> Pem {
    let mut params =
        rcgen::CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>())
            .unwrap();
    if ca {
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    }
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    Pem {
        cert: cert.pem(),
        key: key.serialize_pem(),
    }
}

fn write(dir: &Path, pem: &Pem) -> (PathBuf, PathBuf) {
    let (c, k) = (dir.join("tls.crt"), dir.join("tls.key"));
    std::fs::write(&c, &pem.cert).unwrap();
    std::fs::write(&k, &pem.key).unwrap();
    (c, k)
}

fn config(tls: Option<(&Path, &Path)>) -> GatewayConfig {
    GatewayConfig {
        listen: "127.0.0.1:0".into(),
        pg_listen: "127.0.0.1:0".into(),
        grpc_listen: "127.0.0.1:0".into(),
        tls: match tls {
            Some((c, k)) => GatewayTlsConfig {
                cert_path: Some(c.display().to_string()),
                key_path: Some(k.display().to_string()),
            },
            None => GatewayTlsConfig::default(),
        },
        ..Default::default()
    }
}

async fn start(config: GatewayConfig) -> crate::Result<GatewayServer> {
    let engine = Arc::new(
        EcphoriaEngine::new(ecphoria_core::CoreConfig {
            memory: ecphoria_core::config::MemoryConfig {
                episodic: ecphoria_core::config::EpisodicConfig {
                    db_path: ":memory:".into(),
                    ..Default::default()
                },
                state: ecphoria_core::config::StateConfig {
                    db_path: ":memory:".into(),
                },
                cognition: ecphoria_core::config::CognitionConfig {
                    db_path: ":memory:".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            runtime: ecphoria_core::config::RuntimeConfig {
                db_path: ":memory:".into(),
            },
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    GatewayServer::start(
        engine,
        config,
        None,
        None::<Arc<tokio::sync::RwLock<ClusterCoordinator>>>,
    )
    .await
}

fn client(trust: Option<&str>) -> reqwest::Client {
    let mut b = reqwest::Client::builder().timeout(Duration::from_secs(10));
    if let Some(pem) = trust {
        b = b.add_root_certificate(reqwest::Certificate::from_pem(pem.as_bytes()).unwrap());
    }
    b.build().unwrap()
}

/// `https://localhost:<port>` — the certificate names `localhost`.
fn url(server: &GatewayServer, path: &str) -> String {
    format!("https://localhost:{}{path}", server.http_addr().port())
}

fn resolving(trust: Option<&str>, server: &GatewayServer) -> reqwest::Client {
    let mut b = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .resolve("localhost", server.http_addr());
    if let Some(pem) = trust {
        b = b.add_root_certificate(reqwest::Certificate::from_pem(pem.as_bytes()).unwrap());
    }
    b.build().unwrap()
}

#[tokio::test]
async fn health_and_ready_answer_over_https_with_the_test_ca() {
    let dir = tempfile::tempdir().unwrap();
    let pem = self_signed(&["localhost"], false);
    let (c, k) = write(dir.path(), &pem);
    let server = start(config(Some((&c, &k)))).await.unwrap();
    assert!(server.http_tls());
    let http = resolving(Some(&pem.cert), &server);

    for path in ["/health", "/ready"] {
        let r = http.get(url(&server, path)).send().await.unwrap();
        assert!(r.status().is_success(), "{path}: {}", r.status());
    }
    // A POST with a body, through the whole middleware stack (body limit, request timeout, routes).
    let r = http
        .post(url(&server, "/api/v1/query"))
        .json(&serde_json::json!({"sql": "SELECT 1 AS one"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success(), "{}", r.status());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn plain_http_is_refused_and_an_untrusting_client_cannot_connect() {
    let dir = tempfile::tempdir().unwrap();
    let pem = self_signed(&["localhost"], false);
    let (c, k) = write(dir.path(), &pem);
    let server = start(config(Some((&c, &k)))).await.unwrap();
    let port = server.http_addr().port();

    // Clear text to the TLS port gets no HTTP answer.
    let plain = client(None)
        .get(format!("http://127.0.0.1:{port}/health"))
        .send()
        .await;
    assert!(plain.is_err(), "plain http was answered: {plain:?}");

    // https without the certificate as a root: the handshake fails.
    let untrusting = reqwest::Client::builder()
        .resolve("localhost", server.http_addr())
        .build()
        .unwrap();
    assert!(untrusting
        .get(url(&server, "/health"))
        .send()
        .await
        .is_err());

    // A certificate for another name does not verify either.
    let other = self_signed(&["somewhere-else.example"], false);
    let wrong = resolving(Some(&other.cert), &server);
    assert!(wrong.get(url(&server, "/health")).send().await.is_err());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn without_tls_configured_the_listener_stays_plain() {
    let server = start(config(None)).await.unwrap();
    assert!(!server.http_tls());
    let r = client(None)
        .get(format!("http://{}/health", server.http_addr()))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn half_configured_or_unreadable_tls_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let pem = self_signed(&["localhost"], false);
    let (c, k) = write(dir.path(), &pem);

    let mut only_cert = config(None);
    only_cert.tls.cert_path = Some(c.display().to_string());
    let e = start(only_cert)
        .await
        .err()
        .expect("must refuse")
        .to_string();
    assert!(e.contains("key_path") && e.contains("refusing"), "{e}");

    let mut only_key = config(None);
    only_key.tls.key_path = Some(k.display().to_string());
    let e = start(only_key)
        .await
        .err()
        .expect("must refuse")
        .to_string();
    assert!(e.contains("cert_path"), "{e}");

    // Both set, but the key file is missing / the pair does not match.
    let e = start(config(Some((&c, &dir.path().join("absent.key")))))
        .await
        .err()
        .expect("must refuse")
        .to_string();
    assert!(e.contains("reading key"), "{e}");
    let other = self_signed(&["localhost"], false);
    let (_, other_key) = {
        let d2 = tempfile::tempdir().unwrap();
        let p = write(d2.path(), &other);
        // keep the key file alive past `d2`
        let kept = dir.path().join("other.key");
        std::fs::copy(&p.1, &kept).unwrap();
        (p.0, kept)
    };
    let e = start(config(Some((&c, &other_key))))
        .await
        .err()
        .expect("must refuse")
        .to_string();
    assert!(e.contains("invalid cert/key pair"), "{e}");
}

#[tokio::test]
async fn a_rotated_certificate_is_served_to_new_connections() {
    use crate::tls::{serve, spawn_reload, SharedAcceptor, TlsPaths};

    let dir = tempfile::tempdir().unwrap();
    let first = self_signed(&["localhost"], false);
    let (c, k) = write(dir.path(), &first);
    let paths = TlsPaths { cert: c, key: k };
    let acceptor = SharedAcceptor::load(&paths).unwrap();
    let reload = spawn_reload(acceptor.clone(), paths.clone(), Duration::from_millis(100));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let app = axum::Router::new().route("/health", axum::routing::get(|| async { "ok" }));
    let task = tokio::spawn(serve(listener, app, acceptor, async {
        let _ = stop_rx.await;
    }));

    let get = |pem: &str| {
        let c = reqwest::Client::builder()
            .resolve("localhost", addr)
            .add_root_certificate(reqwest::Certificate::from_pem(pem.as_bytes()).unwrap())
            .build()
            .unwrap();
        async move {
            c.get(format!("https://localhost:{}/health", addr.port()))
                .send()
                .await
        }
    };
    assert!(get(&first.cert).await.is_ok());

    // Rotate: a new pair replaces the files. (A half-written pair is ignored and retried.)
    let second = self_signed(&["localhost"], false);
    std::fs::write(&paths.cert, &second.cert).unwrap();
    std::fs::write(&paths.key, &second.key).unwrap();
    let mut rotated = false;
    for _ in 0..50 {
        if get(&second.cert).await.is_ok() {
            rotated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(rotated, "the new certificate was never served");
    assert!(
        get(&first.cert).await.is_err(),
        "the old one is still served"
    );

    // A broken pair keeps the previous certificate in service.
    std::fs::write(&paths.key, "not a key").unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(get(&second.cert).await.is_ok());

    reload.abort();
    let _ = stop_tx.send(());
    tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .expect("graceful shutdown finishes")
        .unwrap();
}

/// A follower's write hop: the forwarding client the server builds trusts the gateway's own
/// self-signed certificate when no peer CA is set, so `https://` peer URLs need no other setting.
async fn forward_write(ca_flavour_is_ca: bool, explicit_ca: bool) -> Result<u16, String> {
    let dir = tempfile::tempdir().unwrap();
    let pem = self_signed(
        &["localhost", "*.ecphoria-headless.ns.svc"],
        ca_flavour_is_ca,
    );
    let (c, k) = write(dir.path(), &pem);
    // The "leader": a real gateway serving TLS with that certificate.
    let leader = start(config(Some((&c, &k)))).await.unwrap();
    let base = format!("https://localhost:{}", leader.http_addr().port());

    let paths = crate::tls::TlsPaths {
        cert: c.clone(),
        key: k,
    };
    let ca = explicit_ca.then(|| c.display().to_string());
    let client = crate::server::forwarding_client(ca.as_deref(), Some(&paths), HOP).unwrap();

    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/api/v1/documents/batch")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            serde_json::json!({"project": "kb", "documents": [
                {"path": "p/1", "content": "Le contrat est signé."}]})
            .to_string(),
        ))
        .unwrap();
    let resp = crate::cluster::shard_route::proxy(
        &client,
        &base,
        req,
        "x-ecphoria-leader-forwarded",
        None,
    )
    .await;
    let status = resp.status().as_u16();
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    leader.shutdown().await.unwrap();
    if status == 200 {
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["results"][0]["inserted"], 1, "{v}");
        Ok(status)
    } else {
        Err(format!("{status}: {}", String::from_utf8_lossy(&body)))
    }
}

#[tokio::test]
async fn a_follower_forwards_a_write_to_a_leader_over_https_trusting_the_gateway_certificate() {
    // The managed-deployment shape: one self-signed leaf, used as its own root, no CA setting.
    assert_eq!(forward_write(false, false).await, Ok(200));
}

#[tokio::test]
async fn an_explicit_peer_ca_is_used_when_set() {
    assert_eq!(forward_write(false, true).await, Ok(200));
}

/// A self-signed certificate carrying `CA:TRUE` is refused by webpki as an end-entity certificate;
/// the pin fallback accepts it as its own root (same bytes, valid name).
#[tokio::test]
async fn a_ca_flagged_self_signed_leaf_works_as_its_own_root_too() {
    assert_eq!(forward_write(true, false).await, Ok(200));
    assert_eq!(forward_write(true, true).await, Ok(200));
}

/// The pin is not a blanket pass: another CA-flagged certificate, or the right one for the wrong
/// name, is still refused.
#[tokio::test]
async fn the_pin_does_not_accept_another_certificate_or_another_name() {
    let dir = tempfile::tempdir().unwrap();
    let served = self_signed(&["localhost"], true);
    let (c, k) = write(dir.path(), &served);
    let leader = start(config(Some((&c, &k)))).await.unwrap();
    let port = leader.http_addr().port();

    let get = |trusted: &Pem, host: &str| {
        let cfg = crate::tls::client_config_trusting(trusted.cert.as_bytes()).unwrap();
        let client = reqwest::Client::builder()
            .use_preconfigured_tls(cfg)
            .resolve(host, leader.http_addr())
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let url = format!("https://{host}:{port}/health");
        async move { client.get(url).send().await }
    };
    // Control: the served certificate, by its name.
    assert!(get(&served, "localhost").await.is_ok());
    // A different CA-flagged certificate pinned instead.
    let stranger = self_signed(&["localhost"], true);
    assert!(get(&stranger, "localhost").await.is_err());
    // The right certificate, asked for under a name it does not cover.
    assert!(get(&served, "elsewhere.example").await.is_err());
    leader.shutdown().await.unwrap();
}

/// A bad CA file is a startup error, not a silent fallback to the system roots.
#[test]
fn an_unreadable_peer_ca_is_an_error() {
    let e = crate::server::forwarding_client(Some("/nonexistent/ca.pem"), None, HOP)
        .map(|_| ())
        .expect_err("error")
        .to_string();
    assert!(e.contains("reading the CA"), "{e}");
    let dir = tempfile::tempdir().unwrap();
    let bad = dir.path().join("ca.pem");
    std::fs::write(&bad, "not a pem").unwrap();
    let e = crate::server::forwarding_client(Some(&bad.display().to_string()), None, HOP)
        .map(|_| ())
        .expect_err("a file without a certificate is an error")
        .to_string();
    assert!(e.contains("no certificate"), "{e}");
}

/// A forwarded document batch is not cut at the short deadline: the hop waits as long as the
/// longest route deadline (300 s by default, where the hop used to be a fixed 30 s).
#[test]
fn the_hop_to_the_leader_waits_as_long_as_the_longest_deadline() {
    let mut cfg = config(None);
    let t = crate::rest::routes::RequestTimeouts::from_config(&cfg);
    assert_eq!(t.longest(), Duration::from_secs(300));
    cfg.request_timeout_secs = 900;
    cfg.documents_timeout_secs = 60;
    let t = crate::rest::routes::RequestTimeouts::from_config(&cfg);
    assert_eq!(t.longest(), Duration::from_secs(900));
}

// ── gRPC over the same certificate ───────────────────────────────────────────────────────────

mod grpc_tls {
    use super::*;
    use crate::grpc::proto::{ecphoria_client::EcphoriaClient, HealthRequest};
    use crate::tls::{SharedAcceptor, TlsPaths};
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

    /// A loopback port nobody holds right now.
    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    async fn engine() -> Arc<EcphoriaEngine> {
        let mut c = ecphoria_core::CoreConfig::in_memory();
        c.memory.episodic.db_path = ":memory:".into();
        c.memory.state.db_path = ":memory:".into();
        c.memory.cognition.db_path = ":memory:".into();
        c.runtime.db_path = ":memory:".into();
        Arc::new(EcphoriaEngine::new(c).await.unwrap())
    }

    /// `Ok(version)` of a Health call over TLS trusting only `ca` (name `localhost`).
    async fn health_tls(port: u16, ca: &str) -> Result<String, String> {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca))
            .domain_name("localhost");
        let channel = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .timeout(Duration::from_secs(5))
            .connect_timeout(Duration::from_secs(5))
            .connect()
            .await
            .map_err(|e| format!("connect: {e}"))?;
        let r = EcphoriaClient::new(channel)
            .health(HealthRequest {})
            .await
            .map_err(|e| format!("rpc: {e}"))?;
        Ok(r.into_inner().status)
    }

    async fn health_plain(port: u16) -> Result<String, String> {
        let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
            .unwrap()
            .timeout(Duration::from_secs(5))
            .connect_timeout(Duration::from_secs(5))
            .connect()
            .await
            .map_err(|e| format!("connect: {e}"))?;
        let r = EcphoriaClient::new(channel)
            .health(HealthRequest {})
            .await
            .map_err(|e| format!("rpc: {e}"))?;
        Ok(r.into_inner().status)
    }

    #[tokio::test]
    async fn the_grpc_port_serves_tls_and_refuses_clear_text() {
        let dir = tempfile::tempdir().unwrap();
        let pem = self_signed(&["localhost"], false);
        let (c, k) = write(dir.path(), &pem);
        let port = free_port();
        let mut cfg = config(Some((&c, &k)));
        cfg.grpc_listen = format!("127.0.0.1:{port}");
        // The whole gateway, so the wiring in `GatewayServer::start` is what is under test.
        let server = start(cfg).await.unwrap();

        let status = health_tls(port, &pem.cert).await.expect("TLS health");
        assert!(!status.is_empty());
        // A clear-text client gets nothing, with the same port.
        assert!(health_plain(port).await.is_err(), "clear text was served");
        // Another CA is not trusted.
        let stranger = self_signed(&["localhost"], false);
        assert!(health_tls(port, &stranger.cert).await.is_err());
        // A TLS client that cannot speak h2 is refused at the handshake.
        let mut cfg = crate::tls::client_config_trusting(pem.cert.as_bytes()).unwrap();
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let name = tokio_rustls::rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let h1 = tokio_rustls::TlsConnector::from(Arc::new(cfg))
            .connect(name, tcp)
            .await;
        assert!(h1.is_err(), "an http/1.1-only client completed a handshake");
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn without_gateway_tls_grpc_stays_plaintext() {
        let port = free_port();
        let mut cfg = config(None);
        cfg.grpc_listen = format!("127.0.0.1:{port}");
        let server = start(cfg).await.unwrap();
        // Plain gRPC binds inside its task, so give it a moment.
        let mut last = Err(String::new());
        for _ in 0..50 {
            last = health_plain(port).await;
            if last.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(last.is_ok(), "{last:?}");
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_rotated_certificate_is_served_on_the_grpc_port_too() {
        let dir = tempfile::tempdir().unwrap();
        let first = self_signed(&["localhost"], false);
        let (c, k) = write(dir.path(), &first);
        let paths = TlsPaths { cert: c, key: k };
        let acceptor = SharedAcceptor::load(&paths).unwrap();
        let port = free_port();
        let handle = crate::grpc::service::start_grpc(
            &format!("127.0.0.1:{port}"),
            engine().await,
            None,
            None,
            Some(acceptor.clone()),
        )
        .await
        .unwrap();
        assert!(health_tls(port, &first.cert).await.is_ok());

        // The HTTP side polls the files (`spawn_reload`, tested above) and calls `reload`; this
        // is that call, so the gRPC acceptor is proven to follow the same swap.
        let second = self_signed(&["localhost"], false);
        std::fs::write(&paths.cert, &second.cert).unwrap();
        std::fs::write(&paths.key, &second.key).unwrap();
        acceptor.reload(&paths).unwrap();
        assert!(health_tls(port, &second.cert).await.is_ok());
        assert!(
            health_tls(port, &first.cert).await.is_err(),
            "the old certificate is still served"
        );

        // A broken pair is refused and the previous certificate stays.
        std::fs::write(&paths.key, "not a key").unwrap();
        assert!(acceptor.reload(&paths).is_err());
        assert!(health_tls(port, &second.cert).await.is_ok());
        handle.shutdown();
    }

    #[tokio::test]
    async fn an_unusable_certificate_is_a_startup_error_not_a_clear_text_grpc() {
        let dir = tempfile::tempdir().unwrap();
        let (c, k) = (dir.path().join("a.crt"), dir.path().join("a.key"));
        std::fs::write(&c, "nope").unwrap();
        std::fs::write(&k, "nope").unwrap();
        let port = free_port();
        let mut cfg = config(Some((&c, &k)));
        cfg.grpc_listen = format!("127.0.0.1:{port}");
        assert!(start(cfg).await.is_err());
        assert!(health_plain(port).await.is_err());
    }
}
