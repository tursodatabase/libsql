//! HTTPS connector for remote, replica and sync connections.
//!
//! Uses rustls 0.23 with the aws-lc-rs provider, so the TLS handshake offers the
//! hybrid post-quantum key exchange X25519MLKEM768 first and falls back to
//! classical groups for servers that do not support it.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use hyper::client::connect::{Connected, Connection};
use hyper::client::HttpConnector;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Connector for `http` and `https` URIs. `https` uses rustls with the
/// aws-lc-rs provider and prefers the post-quantum hybrid key exchange.
#[derive(Clone)]
pub struct HttpsConnector {
    http: HttpConnector,
    tls: TlsConnector,
}

impl std::fmt::Debug for HttpsConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpsConnector").finish_non_exhaustive()
    }
}

impl HttpsConnector {
    /// Trusts the platform's root certificates.
    ///
    /// Fails if the platform store holds no usable root certificate.
    pub fn with_native_roots() -> io::Result<Self> {
        let loaded = rustls_native_certs::load_native_certs();
        let mut roots = RootCertStore::empty();
        let (valid, invalid) = roots.add_parsable_certificates(loaded.certs);
        tracing::debug!(
            valid,
            invalid,
            load_errors = loaded.errors.len(),
            "loaded native root certificates"
        );
        if roots.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "no valid native root CA certificates found ({invalid} invalid, load errors: {:?})",
                    loaded.errors
                ),
            ));
        }
        Ok(Self::with_roots(roots))
    }

    /// Trusts Mozilla's root certificates, as bundled by `webpki-roots`.
    pub fn with_webpki_roots() -> Self {
        Self::with_roots(RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        })
    }

    // Crate-private so rustls types stay out of the public API.
    pub(crate) fn with_roots(roots: RootCertStore) -> Self {
        // An explicit provider, not the process default: when the dependency
        // graph also enables rustls' `ring` feature, `ClientConfig::builder()`
        // cannot pick one and panics, and ring has no post-quantum group.
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("aws-lc-rs default provider supports TLS 1.2 and 1.3")
            .with_root_certificates(roots)
            .with_no_client_auth();
        Self::with_config(Arc::new(config))
    }

    fn with_config(config: Arc<ClientConfig>) -> Self {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_nodelay(true);
        Self {
            http,
            tls: TlsConnector::from(config),
        }
    }
}

impl tower::Service<http::Uri> for HttpsConnector {
    type Response = MaybeTlsStream;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<MaybeTlsStream, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        tower::Service::<http::Uri>::poll_ready(&mut self.http, cx).map_err(Into::into)
    }

    fn call(&mut self, dst: http::Uri) -> Self::Future {
        let server_name = match dst.scheme_str() {
            Some("http") => None,
            Some("https") => match server_name(&dst) {
                Ok(name) => Some(name),
                Err(e) => return Box::pin(async move { Err(e.into()) }),
            },
            Some(other) => {
                let e = io::Error::other(format!("unsupported scheme {other}"));
                return Box::pin(async move { Err(e.into()) });
            }
            None => return Box::pin(async { Err(io::Error::other("missing scheme").into()) }),
        };

        let tcp = tower::Service::<http::Uri>::call(&mut self.http, dst);
        let tls = self.tls.clone();
        Box::pin(async move {
            let tcp = tcp.await?;
            match server_name {
                None => Ok(MaybeTlsStream(Stream::Plain(tcp))),
                Some(name) => Ok(MaybeTlsStream(Stream::Tls(Box::new(
                    tls.connect(name, tcp).await?,
                )))),
            }
        })
    }
}

fn server_name(dst: &http::Uri) -> io::Result<ServerName<'static>> {
    let host = dst.host().ok_or_else(|| io::Error::other("missing host"))?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    ServerName::try_from(host.to_owned())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
}

/// A connection made by [`HttpsConnector`].
pub struct MaybeTlsStream(Stream);

enum Stream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl Connection for MaybeTlsStream {
    fn connected(&self) -> Connected {
        match &self.0 {
            Stream::Plain(tcp) => tcp.connected(),
            // No ALPN is offered, so the connection always speaks HTTP/1.1.
            Stream::Tls(tls) => tls.get_ref().0.connected(),
        }
    }
}

impl AsyncRead for MaybeTlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.get_mut().0 {
            Stream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Stream::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for MaybeTlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.get_mut().0 {
            Stream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Stream::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match &mut self.get_mut().0 {
            Stream::Plain(s) => Pin::new(s).poll_write_vectored(cx, bufs),
            Stream::Tls(s) => Pin::new(s.as_mut()).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match &self.0 {
            Stream::Plain(s) => s.is_write_vectored(),
            Stream::Tls(s) => s.is_write_vectored(),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().0 {
            Stream::Plain(s) => Pin::new(s).poll_flush(cx),
            Stream::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().0 {
            Stream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Stream::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
    use rustls::crypto::SupportedKxGroup;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::{NamedGroup, RootCertStore, ServerConfig};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    use super::HttpsConnector;

    struct TestServer {
        url: String,
        roots: RootCertStore,
        // Key exchange group of the accepted TLS connection, `None` for plain HTTP.
        group: oneshot::Receiver<Option<NamedGroup>>,
    }

    /// Serves one HTTP/1.1 request on a fresh port. With `kx_groups`, the
    /// connection is TLS with a certificate for `localhost` and the server
    /// accepts only those key exchange groups.
    async fn serve_once(kx_groups: Option<Vec<&'static dyn SupportedKxGroup>>) -> TestServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(cert.cert.der().clone()).unwrap();

        let acceptor = kx_groups.as_ref().map(|groups| {
            let provider = rustls::crypto::CryptoProvider {
                kx_groups: groups.clone(),
                ..default_provider()
            };
            let config = ServerConfig::builder_with_provider(Arc::new(provider))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![CertificateDer::from(cert.cert.der().to_vec())],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der())),
                )
                .unwrap();
            tokio_rustls::TlsAcceptor::from(Arc::new(config))
        });
        let scheme = if acceptor.is_some() { "https" } else { "http" };

        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            match acceptor {
                None => {
                    let _ = tx.send(None);
                    respond(tcp).await;
                }
                Some(acceptor) => {
                    // A failed handshake drops `tx`, which the client side observes.
                    let Ok(tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let group = tls.get_ref().1.negotiated_key_exchange_group();
                    let _ = tx.send(group.map(|g| g.name()));
                    respond(tls).await;
                }
            }
        });

        TestServer {
            url: format!("{scheme}://localhost:{port}/"),
            roots,
            group: rx,
        }
    }

    #[tokio::test]
    async fn https_lists_post_quantum_hybrid_first() {
        // A server that supports the hybrid would still pick it after a
        // HelloRetryRequest if the client listed it last, so check the
        // ClientHello order itself: servers that take the client's first
        // key share (as the AWS load balancer may) only end up post-quantum
        // when the hybrid comes first.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor =
                tokio_rustls::LazyConfigAcceptor::new(rustls::server::Acceptor::default(), tcp);
            let start = acceptor.await.unwrap();
            start.client_hello().named_groups().unwrap().to_vec()
        });

        // The server hangs up after reading the ClientHello, so the request fails.
        let _ = get(
            HttpsConnector::with_roots(RootCertStore::empty()),
            &format!("https://localhost:{port}/"),
        )
        .await;

        let groups = server.await.unwrap();
        assert_eq!(
            groups.first(),
            Some(&NamedGroup::X25519MLKEM768),
            "{groups:?}"
        );
    }

    async fn respond<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(mut stream: S) {
        let mut buf = [0u8; 4096];
        let mut read = 0;
        while !buf[..read].windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut buf[read..]).await.unwrap();
            assert_ne!(n, 0, "client closed before sending a full request");
            read += n;
        }
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
    }

    async fn get(connector: HttpsConnector, url: &str) -> Result<String, hyper::Error> {
        let client = hyper::Client::builder().build::<_, hyper::Body>(connector);
        let response = client.get(url.parse().unwrap()).await?;
        let body = hyper::body::to_bytes(response.into_body()).await?;
        Ok(String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn https_negotiates_post_quantum_hybrid_with_a_capable_server() {
        let server = serve_once(Some(default_provider().kx_groups)).await;

        let body = get(HttpsConnector::with_roots(server.roots), &server.url)
            .await
            .unwrap();

        assert_eq!(body, "ok");
        assert_eq!(
            server.group.await.unwrap(),
            Some(NamedGroup::X25519MLKEM768)
        );
    }

    #[tokio::test]
    async fn https_falls_back_to_p256_for_a_classical_server() {
        // Today's AWS database endpoints negotiate only P-256.
        let server = serve_once(Some(vec![kx_group::SECP256R1])).await;

        let body = get(HttpsConnector::with_roots(server.roots), &server.url)
            .await
            .unwrap();

        assert_eq!(body, "ok");
        assert_eq!(server.group.await.unwrap(), Some(NamedGroup::secp256r1));
    }

    #[tokio::test]
    async fn https_rejects_a_certificate_for_another_host() {
        let server = serve_once(Some(default_provider().kx_groups)).await;
        let url = server.url.replace("localhost", "127.0.0.1");

        let result = get(HttpsConnector::with_roots(server.roots), &url).await;

        assert!(
            result.is_err(),
            "connected despite a certificate for another host"
        );
        assert!(
            server.group.await.is_err(),
            "server completed the handshake"
        );
    }

    #[tokio::test]
    async fn https_rejects_an_untrusted_certificate() {
        let server = serve_once(Some(default_provider().kx_groups)).await;

        let result = get(HttpsConnector::with_webpki_roots(), &server.url).await;

        assert!(result.is_err(), "connected to a self-signed server");
    }

    #[tokio::test]
    async fn http_connects_without_tls() {
        let server = serve_once(None).await;

        let body = get(HttpsConnector::with_webpki_roots(), &server.url)
            .await
            .unwrap();

        assert_eq!(body, "ok");
        assert_eq!(server.group.await.unwrap(), None);
    }
}
