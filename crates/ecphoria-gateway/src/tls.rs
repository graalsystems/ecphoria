//! TLS for the HTTP gateway (REST + MCP + metrics + probes, port 8432).
//!
//! One TLS stack for the whole binary: `rustls` with the `ring` provider, PEM read through
//! `rustls-pki-types` — the same code the PG-wire listener uses ([`load_server_config`]). Serving
//! HTTP over it needs only a per-connection accept loop (`tokio-rustls` for the handshake,
//! `hyper-util` — the crate `axum::serve` itself is built on — for the connection), so no second
//! TLS library and no extra server crate enters the tree.
//!
//! ## What the loop keeps from `axum::serve`
//!
//! * the same `Router`, so every layer — the request timeouts, the body limit, auth, CORS — applies
//!   unchanged;
//! * graceful shutdown: on the signal the listener stops accepting and in-flight connections are
//!   given [`DRAIN`] to finish (`hyper_util::server::graceful`);
//! * HTTP/1.1 and h2 (ALPN), and upgrades, so the WebSocket watch routes work over TLS.
//!
//! ## Rotation
//!
//! Managed deployments rotate certificates by replacing the mounted files. [`spawn_reload`] polls
//! the modification time of the cert and key every [`RELOAD_POLL`]; on a change the pair is parsed
//! and, if valid, swapped in for **new** connections (live ones keep what they negotiated). An
//! unreadable or mismatched pair is logged and the previous certificate stays in service.
//!
//! ## gRPC (9432)
//!
//! When `gateway.tls` is set the gRPC port serves TLS too, with the **same certificate and the
//! same reload**: [`SharedAcceptor`] keeps a second acceptor built from the same pair whose ALPN
//! list is `h2` only (gRPC needs HTTP/2; a client that does not offer `h2` fails the handshake),
//! and [`grpc_incoming`] feeds tonic with already-handshaken connections through
//! `serve_with_incoming_shutdown`. There is no clear-text fallback: a plaintext client is
//! refused (its bytes are not a TLS ClientHello), and a certificate that cannot be loaded is a
//! startup error (the acceptor is loaded before anything is bound). Without `gateway.tls`, gRPC
//! stays plaintext h2c, as before.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ConnBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use parking_lot::RwLock;
use tokio::net::TcpListener;
use tokio_rustls::rustls::pki_types::pem::{self, PemObject};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;

/// How long in-flight connections get to finish once shutdown is signalled.
pub const DRAIN: Duration = Duration::from_secs(10);
/// A client that connects and never completes the TLS handshake is dropped after this.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// How often the certificate files are checked for a change.
pub const RELOAD_POLL: Duration = Duration::from_secs(30);

/// `gateway.tls` — both paths or neither.
///
/// Both fields are optional so that the environment form works
/// (`ECPHORIA_GATEWAY__TLS__CERT_PATH`, `ECPHORIA_GATEWAY__TLS__KEY_PATH`); [`Self::resolve`]
/// turns them into "off", "on" or an error. An empty string counts as unset (a Helm value left
/// blank renders as one).
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(default)]
pub struct GatewayTlsConfig {
    pub cert_path: Option<String>,
    pub key_path: Option<String>,
}

/// The validated pair of paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsPaths {
    pub cert: PathBuf,
    pub key: PathBuf,
}

impl GatewayTlsConfig {
    /// `Ok(None)` = TLS off; `Ok(Some)` = both set; one without the other is an error, because
    /// serving clear text when TLS was half-configured is exactly the mistake to refuse.
    pub fn resolve(&self) -> crate::Result<Option<TlsPaths>> {
        let clean = |v: &Option<String>| {
            v.as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        };
        match (clean(&self.cert_path), clean(&self.key_path)) {
            (None, None) => Ok(None),
            (Some(cert), Some(key)) => Ok(Some(TlsPaths { cert, key })),
            (Some(_), None) => Err(crate::Error::Tls(
                "gateway.tls.cert_path is set but gateway.tls.key_path is not \
                 (ECPHORIA_GATEWAY__TLS__KEY_PATH): refusing to start rather than serve clear text"
                    .into(),
            )),
            (None, Some(_)) => Err(crate::Error::Tls(
                "gateway.tls.key_path is set but gateway.tls.cert_path is not \
                 (ECPHORIA_GATEWAY__TLS__CERT_PATH): refusing to start rather than serve clear text"
                    .into(),
            )),
        }
    }
}

/// Build a rustls server config from PEM files. `label` prefixes every error (`PG TLS`, `gateway
/// TLS`); `alpn` is the protocol list to advertise (empty = none).
pub fn load_server_config(
    cert_path: impl AsRef<std::path::Path>,
    key_path: impl AsRef<std::path::Path>,
    label: &str,
    alpn: &[&[u8]],
) -> Result<ServerConfig, Box<dyn std::error::Error>> {
    let (cert_path, key_path) = (cert_path.as_ref(), key_path.as_ref());
    let cert_bytes = std::fs::read(cert_path)
        .map_err(|e| format!("{label}: reading cert '{}': {e}", cert_path.display()))?;
    let key_bytes = std::fs::read(key_path)
        .map_err(|e| format!("{label}: reading key '{}': {e}", key_path.display()))?;

    // PEM parsing lives in rustls-pki-types (`PemObject`); the former `rustls-pemfile` crate was a
    // thin wrapper over the same code and is unmaintained (RUSTSEC-2025-0134).
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{label}: parsing cert PEM: {e}"))?;
    if certs.is_empty() {
        return Err(format!(
            "{label}: no certificates found in '{}'",
            cert_path.display()
        )
        .into());
    }
    let key: PrivateKeyDer<'static> = match PrivateKeyDer::from_pem_slice(&key_bytes) {
        Ok(key) => key,
        Err(pem::Error::NoItemsFound) => {
            return Err(format!("{label}: no private key found in '{}'", key_path.display()).into())
        }
        Err(e) => return Err(format!("{label}: parsing key PEM: {e}").into()),
    };

    // The ring provider is named explicitly rather than taken from the process default, so the
    // build is unambiguous whichever other rustls providers are linked in.
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("{label}: protocol setup: {e}"))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| format!("{label}: invalid cert/key pair: {e}"))?;
    config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    Ok(config)
}

// ── The client side of a pod-to-pod hop ──────────────────────────────────────────────────────

/// Trusts what [`webpki`](tokio_rustls::rustls) trusts, plus a pinned set of certificates.
///
/// A fleet that mounts **one self-signed certificate** on every pod and uses it as its own root
/// works with plain webpki *unless* that certificate carries `basicConstraints CA:TRUE` (the usual
/// way a self-signed certificate is made by `openssl` one-liners and cert-manager's `isCA`):
/// webpki refuses a CA certificate as an end-entity (`CaUsedAsEndEntity`). For exactly that error,
/// and only when the presented certificate is byte-for-byte one of the pinned ones and valid for
/// the requested name, the pin is accepted. Expiry, a wrong name and any other failure are still
/// refused, and the handshake signature is always verified by webpki.
#[derive(Debug)]
struct PinnedOrWebPki {
    inner: Arc<tokio_rustls::rustls::client::WebPkiServerVerifier>,
    pinned: Vec<CertificateDer<'static>>,
}

impl tokio_rustls::rustls::client::danger::ServerCertVerifier for PinnedOrWebPki {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &tokio_rustls::rustls::pki_types::ServerName<'_>,
        ocsp_response: &[u8],
        now: tokio_rustls::rustls::pki_types::UnixTime,
    ) -> Result<tokio_rustls::rustls::client::danger::ServerCertVerified, tokio_rustls::rustls::Error>
    {
        use tokio_rustls::rustls::client::danger::ServerCertVerified;
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(v) => Ok(v),
            Err(e)
                if format!("{e:?}").contains("CaUsedAsEndEntity")
                    && self
                        .pinned
                        .iter()
                        .any(|p| p.as_ref() == end_entity.as_ref()) =>
            {
                let parsed = tokio_rustls::rustls::server::ParsedCertificate::try_from(end_entity)?;
                tokio_rustls::rustls::client::verify_server_name(&parsed, server_name)?;
                Ok(ServerCertVerified::assertion())
            }
            Err(e) => Err(e),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &tokio_rustls::rustls::DigitallySignedStruct,
    ) -> Result<
        tokio_rustls::rustls::client::danger::HandshakeSignatureValid,
        tokio_rustls::rustls::Error,
    > {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &tokio_rustls::rustls::DigitallySignedStruct,
    ) -> Result<
        tokio_rustls::rustls::client::danger::HandshakeSignatureValid,
        tokio_rustls::rustls::Error,
    > {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<tokio_rustls::rustls::SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// A client TLS config that trusts the system roots plus every certificate in `pem` (as a root,
/// and — see [`PinnedOrWebPki`] — as a pin).
pub fn client_config_trusting(pem: &[u8]) -> Result<tokio_rustls::rustls::ClientConfig, String> {
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};

    let extra: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("parsing PEM: {e}"))?;
    if extra.is_empty() {
        return Err("no certificate found".into());
    }
    let mut roots = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        // A system root rustls cannot parse is skipped, as every TLS client does.
        let _ = roots.add(cert);
    }
    for cert in &extra {
        roots
            .add(cert.clone())
            .map_err(|e| format!("not usable as a root: {e}"))?;
    }
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let inner = tokio_rustls::rustls::client::WebPkiServerVerifier::builder_with_provider(
        Arc::new(roots),
        provider.clone(),
    )
    .build()
    .map_err(|e| format!("building the verifier: {e}"))?;
    let verifier = Arc::new(PinnedOrWebPki {
        inner,
        pinned: extra,
    });
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("protocol setup: {e}"))?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    Ok(config)
}

/// The gateway's acceptors, swappable while the server runs: the HTTP one (`h2` + `http/1.1`) and
/// the gRPC one (`h2` only), always built from the same certificate pair and replaced together.
#[derive(Clone)]
pub struct SharedAcceptor(Arc<RwLock<(TlsAcceptor, TlsAcceptor)>>);

fn acceptors(config: ServerConfig) -> (TlsAcceptor, TlsAcceptor) {
    let mut grpc = config.clone();
    grpc.alpn_protocols = vec![b"h2".to_vec()];
    (
        TlsAcceptor::from(Arc::new(config)),
        TlsAcceptor::from(Arc::new(grpc)),
    )
}

impl SharedAcceptor {
    /// Load the pair; an error here is a startup error.
    pub fn load(paths: &TlsPaths) -> crate::Result<Self> {
        let config = server_config(paths).map_err(|e| crate::Error::Tls(e.to_string()))?;
        Ok(Self(Arc::new(RwLock::new(acceptors(config)))))
    }

    fn current(&self) -> TlsAcceptor {
        self.0.read().0.clone()
    }

    fn current_grpc(&self) -> TlsAcceptor {
        self.0.read().1.clone()
    }

    fn replace(&self, config: ServerConfig) {
        *self.0.write() = acceptors(config);
    }

    /// Re-read the pair from `paths` and swap it in (what [`spawn_reload`] does on a change).
    pub fn reload(&self, paths: &TlsPaths) -> Result<(), Box<dyn std::error::Error>> {
        self.replace(server_config(paths)?);
        Ok(())
    }
}

/// An accepted, handshaken gRPC connection, as tonic wants it.
pub struct GrpcTlsStream(tokio_rustls::server::TlsStream<tokio::net::TcpStream>);

impl tokio::io::AsyncRead for GrpcTlsStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for GrpcTlsStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl tonic::transport::server::Connected for GrpcTlsStream {
    type ConnectInfo = tonic::transport::server::TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.0.get_ref().0.connect_info()
    }
}

/// Accept TCP on `listener`, do the TLS handshake with the shared gRPC acceptor (current
/// certificate at accept time, `h2` only) and yield the connections that completed it. A failed
/// or timed-out handshake — including a clear-text client — is dropped and logged at debug level.
/// The accept loop ends when the returned stream is dropped.
pub fn grpc_incoming(
    listener: TcpListener,
    acceptor: SharedAcceptor,
) -> impl futures::Stream<Item = Result<GrpcTlsStream, std::io::Error>> {
    let (tx, rx) = tokio::sync::mpsc::channel::<GrpcTlsStream>(64);
    tokio::spawn(async move {
        loop {
            let tcp = tokio::select! {
                _ = tx.closed() => break,
                accepted = listener.accept() => match accepted {
                    Ok((tcp, _)) => tcp,
                    Err(e) => {
                        tracing::warn!(error = %e, "gRPC TLS: accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                },
            };
            let acceptor = acceptor.current_grpc();
            let tx = tx.clone();
            tokio::spawn(async move {
                match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                    Ok(Ok(tls)) => {
                        let _ = tx.send(GrpcTlsStream(tls)).await;
                    }
                    Ok(Err(e)) => tracing::debug!(error = %e, "gRPC TLS: handshake failed"),
                    Err(_) => tracing::debug!("gRPC TLS: handshake timed out"),
                }
            });
        }
    });
    futures::stream::unfold(
        rx,
        |mut rx| async move { rx.recv().await.map(|c| (Ok(c), rx)) },
    )
}

fn server_config(paths: &TlsPaths) -> Result<ServerConfig, Box<dyn std::error::Error>> {
    load_server_config(
        &paths.cert,
        &paths.key,
        "gateway TLS",
        &[b"h2", b"http/1.1"],
    )
}

fn mtime(p: &std::path::Path) -> Option<SystemTime> {
    std::fs::metadata(p).and_then(|m| m.modified()).ok()
}

/// Watch the certificate files and swap in a new pair when either changes. Returns the task so the
/// server can stop it on shutdown.
pub fn spawn_reload(
    acceptor: SharedAcceptor,
    paths: TlsPaths,
    poll: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let stamp = |p: &TlsPaths| (mtime(&p.cert), mtime(&p.key));
        let mut last = stamp(&paths);
        loop {
            tokio::time::sleep(poll).await;
            let now = stamp(&paths);
            if now == last {
                continue;
            }
            // A rotation writes two files; a half-finished one fails the pair check below and is
            // retried on the next tick, because `last` is only advanced on success.
            match acceptor.reload(&paths) {
                Ok(()) => {
                    last = now;
                    metrics::counter!("ecphoria_gateway_tls_reloads_total", "outcome" => "ok")
                        .increment(1);
                    tracing::info!(cert = %paths.cert.display(), "gateway TLS certificate reloaded");
                }
                Err(e) => {
                    metrics::counter!("ecphoria_gateway_tls_reloads_total", "outcome" => "error")
                        .increment(1);
                    tracing::warn!(error = %e, "gateway TLS reload failed — keeping the previous certificate");
                }
            }
        }
    })
}

/// Serve `app` over TLS on `listener` until `shutdown` resolves.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    acceptor: SharedAcceptor,
    shutdown: impl std::future::Future<Output = ()>,
) {
    let builder = ConnBuilder::new(TokioExecutor::new());
    let graceful = GracefulShutdown::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let tcp = match accepted {
                    Ok((tcp, _)) => tcp,
                    Err(e) => {
                        // EMFILE and friends: back off instead of spinning.
                        tracing::warn!(error = %e, "gateway TLS: accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let acceptor = acceptor.current();
                let svc = TowerToHyperService::new(app.clone());
                let builder = builder.clone();
                let watcher = graceful.watcher();
                tokio::spawn(async move {
                    let tls = match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                        Ok(Ok(tls)) => tls,
                        Ok(Err(e)) => {
                            tracing::debug!(error = %e, "gateway TLS: handshake failed");
                            return;
                        }
                        Err(_) => {
                            tracing::debug!("gateway TLS: handshake timed out");
                            return;
                        }
                    };
                    let conn = builder.serve_connection_with_upgrades(TokioIo::new(tls), svc);
                    let _ = watcher.watch(conn.into_owned()).await;
                });
            }
            _ = &mut shutdown => break,
        }
    }
    drop(listener);
    if tokio::time::timeout(DRAIN, graceful.shutdown())
        .await
        .is_err()
    {
        tracing::warn!("gateway TLS: connections still open after the drain period");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_or_neither() {
        let cfg = |c: Option<&str>, k: Option<&str>| GatewayTlsConfig {
            cert_path: c.map(String::from),
            key_path: k.map(String::from),
        };
        assert_eq!(cfg(None, None).resolve().unwrap(), None);
        assert_eq!(cfg(Some(""), Some("  ")).resolve().unwrap(), None);
        let both = cfg(Some("/c.pem"), Some("/k.pem"))
            .resolve()
            .unwrap()
            .unwrap();
        assert_eq!(both.cert, PathBuf::from("/c.pem"));
        let e = cfg(Some("/c.pem"), None).resolve().unwrap_err().to_string();
        assert!(e.contains("key_path") && e.contains("refusing"), "{e}");
        let e = cfg(None, Some("/k.pem")).resolve().unwrap_err().to_string();
        assert!(e.contains("cert_path"), "{e}");
    }

    #[test]
    fn env_style_nested_keys_deserialize() {
        let c: GatewayTlsConfig =
            toml::from_str("cert_path = \"/tls/tls.crt\"\nkey_path = \"/tls/tls.key\"").unwrap();
        assert!(c.resolve().unwrap().is_some());
    }
}
