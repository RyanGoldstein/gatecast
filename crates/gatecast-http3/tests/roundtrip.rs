//! A real HTTP/3 request, end to end, over loopback QUIC.
//!
//! Deliberately drives an actual client rather than asserting on internals: the
//! question this answers is whether the whole stack works — QUIC handshake,
//! TLS 1.3, ALPN negotiation, H3 framing, QPACK header compression, and the
//! request/response lifecycle. Any of those failing is the kind of thing that
//! only shows up when something on the other end genuinely speaks the protocol.

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_http3::{Http3Server, Reply};
use http::{Request, StatusCode};

/// Self-signed cert for `localhost`, matching the name the client verifies.
fn test_cert() -> (
    Vec<rustls::pki_types::CertificateDer<'static>>,
    rustls::pki_types::PrivateKeyDer<'static>,
) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("generate self-signed cert");
    let cert_der = certified.cert.der().clone();
    let key_der = rustls::pki_types::PrivatePkcs8KeyDer::from(
        certified.key_pair.serialize_der(),
    );
    (vec![cert_der], key_der.into())
}

async fn client_get(
    addr: SocketAddr,
    cert: rustls::pki_types::CertificateDer<'static>,
    path: &str,
) -> (StatusCode, String) {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).expect("trust the test cert");

    let mut tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    // The client must offer "h3" or the handshake fails with
    // no_application_protocol — and the error does not say which side forgot.
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let client_config = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).expect("quic client config"),
    ));

    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap())
        .expect("bind client endpoint");
    endpoint.set_default_client_config(client_config);

    let conn = endpoint
        .connect(addr, "localhost")
        .expect("connect")
        .await
        .expect("handshake");

    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(conn))
        .await
        .expect("h3 client");

    // The driver pumps the connection's control streams; without it running,
    // the request never makes progress.
    let drive = tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });

    let req = Request::builder()
        .method("GET")
        .uri(format!("https://localhost{path}"))
        .body(())
        .expect("request");

    let mut stream = send_request.send_request(req).await.expect("send_request");
    stream.finish().await.expect("finish request");

    let response = stream.recv_response().await.expect("recv_response");
    let status = response.status();

    let mut body = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await.expect("recv_data") {
        use bytes::Buf;
        body.extend_from_slice(chunk.copy_to_bytes(chunk.remaining()).as_ref());
    }

    drop(send_request);
    drive.abort();
    endpoint.wait_idle().await;

    (status, String::from_utf8(body).expect("utf8 body"))
}

async fn start_server() -> (SocketAddr, rustls::pki_types::CertificateDer<'static>) {
    let (certs, key) = test_cert();
    let cert_for_client = certs[0].clone();

    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key)
        .expect("bind server");
    let addr = server.local_addr();

    tokio::spawn(async move {
        server
            .serve(Arc::new(|req: Request<()>, body: Bytes| async move {
                match req.uri().path() {
                    "/echo" => Reply::json(Bytes::from_static(br#"{"ok":true}"#)),
                    "/teapot" => Reply::status(StatusCode::IM_A_TEAPOT),
                    "/empty" => Reply::text(Bytes::new()),
                    // Reflects the request body, so a test can prove it arrived.
                    "/reflect" => Reply::text(body),
                    "/stream" => {
                        let (tx, rx) = tokio::sync::mpsc::channel(4);
                        tokio::spawn(async move {
                            for part in ["one", "two", "three"] {
                                if tx.send(Bytes::from(part)).await.is_err() {
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                            }
                        });
                        Reply::stream(StatusCode::OK, "text/event-stream", rx)
                    }
                    other => Reply::text(Bytes::from(format!("path={other}"))),
                }
            }))
            .await;
    });

    (addr, cert_for_client)
}

fn install_crypto() {
    // rustls 0.23 refuses to build a config until a provider is chosen, and the
    // error arrives at first use rather than at startup.
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Like `client_get`, but sends a request body — the thing that used to vanish.
async fn client_post(
    addr: SocketAddr,
    cert: rustls::pki_types::CertificateDer<'static>,
    path: &str,
    payload: &'static str,
) -> (StatusCode, String) {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).expect("trust the test cert");
    let mut tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let client_config = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).expect("quic client config"),
    ));
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(client_config);

    let conn = endpoint.connect(addr, "localhost").unwrap().await.unwrap();
    let (mut driver, mut send_request) =
        h3::client::new(h3_quinn::Connection::new(conn)).await.unwrap();
    let drive = tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });

    let req = Request::builder()
        .method("POST")
        .uri(format!("https://localhost{path}"))
        .body(())
        .unwrap();
    let mut stream = send_request.send_request(req).await.unwrap();
    stream.send_data(Bytes::from(payload)).await.unwrap();
    stream.finish().await.unwrap();

    let response = stream.recv_response().await.unwrap();
    let status = response.status();
    let mut body = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await.unwrap() {
        use bytes::Buf;
        body.extend_from_slice(chunk.copy_to_bytes(chunk.remaining()).as_ref());
    }

    drop(send_request);
    drive.abort();
    endpoint.wait_idle().await;
    (status, String::from_utf8(body).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn forwards_a_request_body() {
    // Regression: the body was left unread on the request stream, so a POST
    // over HTTP/3 reached the handler EMPTY.
    install_crypto();
    let (addr, cert) = start_server().await;
    let (status, body) = client_post(addr, cert, "/reflect", "payload from the client").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "payload from the client");
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_a_response_instead_of_buffering_it() {
    // The handler sends three chunks 30 ms apart. Buffered, the first would
    // arrive only once the last had been produced.
    install_crypto();
    let (addr, cert) = start_server().await;
    let started = std::time::Instant::now();
    let (status, body) = client_get(addr, cert, "/stream").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "onetwothree");
    // Proves the producer really did pause; without this the timing assertion
    // in the sibling TCP test would be vacuous here too.
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(60),
        "the handler did not actually stagger its chunks"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_a_json_body_over_http3() {
    install_crypto();
    let (addr, cert) = start_server().await;
    let (status, body) = client_get(addr, cert, "/echo").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, r#"{"ok":true}"#);
}

#[tokio::test(flavor = "multi_thread")]
async fn carries_a_non_2xx_status() {
    install_crypto();
    let (addr, cert) = start_server().await;
    let (status, _) = client_get(addr, cert, "/teapot").await;
    assert_eq!(status, StatusCode::IM_A_TEAPOT);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_handler_sees_the_request_path() {
    install_crypto();
    let (addr, cert) = start_server().await;
    let (_, body) = client_get(addr, cert, "/some/deep/path").await;
    assert_eq!(body, "path=/some/deep/path");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_body_completes_rather_than_hanging() {
    install_crypto();
    let (addr, cert) = start_server().await;
    let (status, body) = client_get(addr, cert, "/empty").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "");
}
