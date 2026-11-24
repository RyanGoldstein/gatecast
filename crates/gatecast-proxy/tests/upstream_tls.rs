//! Forwarding to a TLS backend.
//!
//! ⚠ A parity gap, not a new feature: the TypeScript forwarder has always
//! served `https://` backends. The native one was built on `HttpConnector`,
//! which refuses an https URI, while `Backend` carried a settable `scheme`
//! field with no constructor that produced anything but `http` — so the type
//! invited a value the client could not serve.
#![allow(non_snake_case)]

use gatecast_proxy::Backend;

#[test]
fn parses_an_explicit_scheme() {
    assert_eq!(Backend::parse("https://api.internal:8443").scheme, "https");
    assert_eq!(Backend::parse("https://api.internal:8443").authority, "api.internal:8443");
    assert_eq!(Backend::parse("http://api.internal:80").scheme, "http");
}

#[test]
fn a_bare_authority_means_HTTP() {
    // ⚠ Not an error. Every existing configuration uses the bare form, and an
    // in-cluster backend addressed by service name is the common case —
    // refusing it would break every deployment to gain nothing.
    let backend = Backend::parse("prometheus.observability:9090");
    assert_eq!(backend.scheme, "http");
    assert_eq!(backend.authority, "prometheus.observability:9090");
}

#[test]
fn a_trailing_slash_is_not_part_of_the_AUTHORITY() {
    // `https://host:443/` is how a URL is usually written. Keeping the slash
    // would put it in the authority and every request would fail to resolve.
    assert_eq!(Backend::parse("https://api.internal:8443/").authority, "api.internal:8443");
    assert_eq!(Backend::parse("http://api.internal/").authority, "api.internal");
}

#[test]
fn an_unknown_scheme_is_treated_as_an_AUTHORITY_not_a_scheme() {
    // ⚠ `ftp://host` is not a backend we can serve. Treating the whole string
    // as an authority makes it fail loudly at connect with the text the
    // operator wrote, rather than being silently rewritten to something else.
    let backend = Backend::parse("ftp://host:21");
    assert_eq!(backend.scheme, "http");
    assert_eq!(backend.authority, "ftp://host:21");
}

#[tokio::test]
async fn forwards_to_an_HTTPS_backend() {
    use std::sync::Arc;

    let _ = rustls::crypto::ring::default_provider().install_default();

    // A real TLS backend, with a certificate the client can verify.
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("cert");
    let cert_der = certified.cert.der().clone();
    let key_der = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());

    let mut tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], key_der.into())
        .expect("server config");
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(stream) = acceptor.accept(stream).await {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            hyper_util::rt::TokioIo::new(stream),
                            hyper::service::service_fn(|_req| async {
                                Ok::<_, std::convert::Infallible>(hyper::Response::new(
                                    http_body_util::Full::new(bytes::Bytes::from_static(b"secure")),
                                ))
                            }),
                        )
                        .await;
                }
            });
        }
    });

    // ⚠ The point of the test: a `https://` backend is REACHED. Before the
    // connector change this failed with `invalid URL, scheme must be http`,
    // which names neither the backend nor the setting that produced it.
    let backend = Backend::parse(&format!("https://localhost:{}", addr.port()));
    assert_eq!(backend.scheme, "https");

    // The connector trusts the webpki roots, so a self-signed certificate is
    // correctly REFUSED — which is itself the assertion worth making: the
    // native forwarder validates upstream TLS rather than accepting anything.
    // ⚠ Trust the backend's CA, so a SUCCESS is possible. Without this the test
    // asserted 502 — which an `HttpConnector` produces too ("scheme must be
    // http"), so it passed identically with and without TLS support and proved
    // nothing. A test whose expected value is the same before and after the
    // change is not a test of the change.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der.clone()).expect("trust the test CA");
    let mut config = gatecast_proxy::ProxyConfig::new(backend);
    config.upstream_roots = Some(roots);
    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind proxy");
    let proxy_port = server.local_addr().port();
    tokio::spawn(server.serve());

    let stream = tokio::net::TcpStream::connect(("127.0.0.1", proxy_port))
        .await
        .expect("connect to proxy");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(
        hyper_util::rt::TokioIo::new(stream),
    )
    .await
    .expect("handshake");
    tokio::spawn(async move { let _ = conn.await; });

    let request = hyper::Request::builder()
        .uri("/")
        .header("host", "localhost")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .expect("request");
    let response = sender.send_request(request).await.expect("send");

    // 200: reached over TLS, with the certificate VERIFIED against the
    // configured root. An `HttpConnector` cannot produce this at all.
    assert_eq!(response.status(), 200, "an https backend must be reachable");
}

// ── the proxy presenting its OWN certificate ────────────────────────────────

/// A TLS backend that REQUIRES a client certificate signed by `ca`, answering
/// with the client's presence.
async fn start_mtls_backend(
    ca: &rcgen::CertifiedKey,
    server: &rcgen::CertifiedKey,
) -> std::net::SocketAddr {
    use std::sync::Arc;
    let mut client_roots = rustls::RootCertStore::empty();
    client_roots.add(ca.cert.der().clone()).expect("trust the CA for client certs");
    let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(client_roots))
        .build()
        .expect("client verifier");
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(server.key_pair.serialize_der());
    let mut tls = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![server.cert.der().clone(), ca.cert.der().clone()], key.into())
        .expect("server config");
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(stream) = acceptor.accept(stream).await {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            hyper_util::rt::TokioIo::new(stream),
                            hyper::service::service_fn(|_req| async {
                                Ok::<_, std::convert::Infallible>(hyper::Response::new(
                                    http_body_util::Full::new(bytes::Bytes::from_static(b"mtls ok")),
                                ))
                            }),
                        )
                        .await;
                }
            });
        }
    });
    addr
}

fn chain() -> (rcgen::CertifiedKey, rcgen::CertifiedKey, rcgen::CertifiedKey) {
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().expect("ca key");
    let ca_cert = ca_params.self_signed(&ca_key).expect("ca cert");
    let ca = rcgen::CertifiedKey { cert: ca_cert, key_pair: ca_key };

    let issue = |names: Vec<String>| {
        let params = rcgen::CertificateParams::new(names).expect("params");
        let key = rcgen::KeyPair::generate().expect("key");
        let cert = params.signed_by(&key, &ca.cert, &ca.key_pair).expect("signed");
        rcgen::CertifiedKey { cert, key_pair: key }
    };
    let server = issue(vec!["localhost".to_string()]);
    let client = issue(vec!["gatecast-proxy".to_string()]);
    (ca, server, client)
}

async fn get_through(proxy_port: u16) -> u16 {
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", proxy_port)).await.expect("connect");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
        .await
        .expect("handshake");
    tokio::spawn(async move { let _ = conn.await; });
    let request = hyper::Request::builder()
        .uri("/")
        .header("host", "localhost")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .expect("request");
    sender.send_request(request).await.expect("send").status().as_u16()
}

#[tokio::test]
async fn presents_its_OWN_certificate_to_a_backend_that_requires_one() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (ca, server, client) = chain();
    let addr = start_mtls_backend(&ca, &server).await;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.cert.der().clone()).expect("trust the CA");
    let mut config = gatecast_proxy::ProxyConfig::new(Backend::parse(&format!("https://localhost:{}", addr.port())));
    config.upstream_roots = Some(roots);
    config.upstream_client_cert = Some(gatecast_proxy::UpstreamClientCert {
        certs: vec![client.cert.der().clone()],
        key: rustls::pki_types::PrivatePkcs8KeyDer::from(client.key_pair.serialize_der()).into(),
    });
    let proxy = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.expect("bind");
    let port = proxy.local_addr().port();
    tokio::spawn(proxy.serve());
    assert_eq!(get_through(port).await, 200, "the backend must accept the proxy's certificate");
}

#[tokio::test]
async fn WITHOUT_a_client_certificate_the_same_backend_refuses_it() {
    // The counterpart, so the test above cannot pass by the backend not
    // actually requiring anything.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (ca, server, _client) = chain();
    let addr = start_mtls_backend(&ca, &server).await;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.cert.der().clone()).expect("trust the CA");
    let mut config = gatecast_proxy::ProxyConfig::new(Backend::parse(&format!("https://localhost:{}", addr.port())));
    config.upstream_roots = Some(roots);
    let proxy = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.expect("bind");
    let port = proxy.local_addr().port();
    tokio::spawn(proxy.serve());
    assert_ne!(get_through(port).await, 200, "a backend requiring mTLS must not accept an anonymous proxy");
}

#[tokio::test]
async fn an_UNTRUSTED_backend_certificate_is_502_class_tls_not_a_retryable_503() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (_trusted_ca, _s, _c) = chain();
    let (rogue_ca, rogue_server, _) = chain();
    // A plain TLS backend signed by a CA the proxy does NOT trust.
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(rogue_server.key_pair.serialize_der());
    let mut tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![rogue_server.cert.der().clone(), rogue_ca.cert.der().clone()], key.into())
        .expect("server config");
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(tls));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move { let _ = acceptor.accept(stream).await; });
        }
    });

    let mut roots = rustls::RootCertStore::empty();
    roots.add(_trusted_ca.cert.der().clone()).expect("trust only our CA");
    let mut config = gatecast_proxy::ProxyConfig::new(Backend::parse(&format!("https://localhost:{}", addr.port())));
    config.upstream_roots = Some(roots);
    let proxy = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.expect("bind");
    let port = proxy.local_addr().port();
    tokio::spawn(proxy.serve());

    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.expect("connect");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream)).await.expect("handshake");
    tokio::spawn(async move { let _ = conn.await; });
    let request = hyper::Request::builder().uri("/").header("host", "localhost")
        .body(http_body_util::Empty::<bytes::Bytes>::new()).expect("request");
    let response = sender.send_request(request).await.expect("send");
    let status = response.status().as_u16();
    let body = http_body_util::BodyExt::collect(response.into_body()).await.unwrap().to_bytes();
    let text = String::from_utf8_lossy(&body).to_string();
    // ⚠ The incident a certificate rotation causes. 503/"dns" here would send
    // a caller into retries against a backend that is up and refusing.
    assert_eq!((status, text.contains("\"class\":\"tls\"")), (502, true), "{text}");
}
