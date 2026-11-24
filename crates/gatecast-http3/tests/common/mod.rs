//! Shared fixtures for the gatecast-http3 tests.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;

use http::{Request, StatusCode};

pub fn install_crypto() {
    // rustls 0.23 refuses to build a config until a provider is installed, and
    // the error arrives at first use rather than at startup.
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub fn test_cert() -> (
    Vec<rustls::pki_types::CertificateDer<'static>>,
    rustls::pki_types::PrivateKeyDer<'static>,
) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("generate self-signed cert");
    let cert_der = certified.cert.der().clone();
    let key_der = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
    (vec![cert_der], key_der.into())
}

/// A REAL HTTP/3 client: handshake, request, response.
///
/// ⚠ The drain test needs this rather than a UDP datagram. `send_to` on a UDP
/// socket succeeds whether or not anything is listening — connectionless is the
/// point of UDP — so an assertion built on it cannot fail, and a mutation that
/// stopped accepting during the pre-stop window passed against it.
pub async fn client_get(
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

    // The client's family follows the target's (an IPv4 socket cannot reach `::1`).
    let local: SocketAddr = if addr.is_ipv6() {
        "[::1]:0".parse().unwrap()
    } else {
        "127.0.0.1:0".parse().unwrap()
    };
    let mut endpoint = quinn::Endpoint::client(local).expect("bind client endpoint");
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
