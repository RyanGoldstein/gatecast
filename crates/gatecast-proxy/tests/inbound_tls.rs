//! Terminating TLS on the native listener.
//!
//! ⚠ A parity gap: TLS existed here for HTTP/3, where it is mandatory, and
//! nowhere else. So `ENGINE_LISTENER=native` silently dropped TLS termination —
//! which is not a degraded version of serving HTTPS, it is serving something
//! else on the same port.
#![allow(non_snake_case)]

use std::sync::Arc;

use gatecast_proxy::{Backend, ProxyConfig};

fn server_config() -> (Arc<rustls::ServerConfig>, rustls::pki_types::CertificateDer<'static>) {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("cert");
    let cert = certified.cert.der().clone();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
    let mut tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key.into())
        .expect("server config");
    // Both, so the `auto` builder can still choose h2 — a listener that only
    // offered http/1.1 would quietly lose HTTP/2 the moment TLS was enabled.
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    (Arc::new(tls), cert)
}

async fn plaintext_backend() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        hyper_util::rt::TokioIo::new(stream),
                        hyper::service::service_fn(|_req| async {
                            Ok::<_, std::convert::Infallible>(hyper::Response::new(
                                http_body_util::Full::new(bytes::Bytes::from_static(b"backend")),
                            ))
                        }),
                    )
                    .await;
            });
        }
    });
    format!("127.0.0.1:{}", addr.port())
}

#[tokio::test]
async fn serves_HTTPS_when_tls_is_configured() {
    let (tls, cert) = server_config();
    let backend = plaintext_backend().await;

    let mut config = ProxyConfig::new(Backend::parse(&backend));
    config.tls = Some(tls);
    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind");
    let port = server.local_addr().port();
    tokio::spawn(server.serve());

    // A TLS client, trusting the listener's own certificate.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).expect("trust");
    let mut client_tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"http/1.1".to_vec()];

    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_tls));
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.expect("connect");
    let stream = connector
        .connect("localhost".try_into().expect("server name"), stream)
        .await
        .expect("TLS handshake");

    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .expect("http handshake");
    tokio::spawn(async move { let _ = conn.await; });

    let request = hyper::Request::builder()
        .uri("/")
        .header("host", "localhost")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .expect("request");
    let response = sender.send_request(request).await.expect("send");

    assert_eq!(response.status(), 200, "the listener must serve HTTPS");
}

#[tokio::test]
async fn a_PLAINTEXT_request_to_a_TLS_listener_does_not_kill_it() {
    // A scanner, a health check pointed at the wrong scheme, a client with no
    // shared cipher. One failed handshake must not take the listener down, and
    // the next connection must still be served.
    let (tls, cert) = server_config();
    let backend = plaintext_backend().await;

    let mut config = ProxyConfig::new(Backend::parse(&backend));
    config.tls = Some(tls);
    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind");
    let port = server.local_addr().port();
    tokio::spawn(server.serve());

    // Speak HTTP at an HTTPS port.
    {
        use tokio::io::AsyncWriteExt;
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.expect("connect");
        let _ = stream.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").await;
    }

    // ...and the listener is still there.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).expect("trust");
    let mut client_tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_tls));
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.expect("reconnect");
    let stream = connector
        .connect("localhost".try_into().expect("name"), stream)
        .await
        .expect("TLS handshake after a bad one");

    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .expect("handshake");
    tokio::spawn(async move { let _ = conn.await; });
    let request = hyper::Request::builder()
        .uri("/")
        .header("host", "localhost")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .expect("request");
    assert_eq!(sender.send_request(request).await.expect("send").status(), 200);
}

#[tokio::test]
async fn stays_PLAINTEXT_when_no_tls_is_configured() {
    // The default, unchanged: every existing deployment terminates TLS at the
    // ingress and this listener serves plaintext behind it.
    let backend = plaintext_backend().await;
    let config = ProxyConfig::new(Backend::parse(&backend));
    assert!(config.tls.is_none());

    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind");
    let port = server.local_addr().port();
    tokio::spawn(server.serve());

    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.expect("connect");
    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .expect("handshake");
    tokio::spawn(async move { let _ = conn.await; });
    let request = hyper::Request::builder()
        .uri("/")
        .header("host", "x")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .expect("request");
    assert_eq!(sender.send_request(request).await.expect("send").status(), 200);
}
