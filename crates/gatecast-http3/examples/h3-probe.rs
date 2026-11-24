//! A minimal HTTP/3 client, so a test can PROVE a listener serves H3.
//!
//! ⚠ This exists because nothing else on the machine speaks HTTP/3: the system
//! curl is built without it and Node has no QUIC client at all. Without a probe,
//! a test of the Node-startable listener can only show that it BINDS — and a
//! QUIC listener that binds but never completes a handshake is indistinguishable
//! from a working one, because HTTP/3 clients silently fall back to TCP.
//!
//! Usage: h3-probe <addr> <path> [--insecure]
//! Prints `<status> <body>` on success, or `ERROR: ...` and exits non-zero.

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Buf;

#[derive(Debug)]
struct TrustAny;

impl rustls::client::danger::ServerCertVerifier for TrustAny {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let Some(addr) = args.get(1) else {
        eprintln!("ERROR: usage: h3-probe <addr> <path>");
        std::process::exit(2);
    };
    let path = args.get(2).map(String::as_str).unwrap_or("/");

    match probe(addr, path).await {
        Ok((status, body)) => println!("{status} {body}"),
        Err(err) => {
            eprintln!("ERROR: {err}");
            std::process::exit(1);
        }
    }
}

async fn probe(
    addr: &str,
    path: &str,
) -> Result<(u16, String), Box<dyn std::error::Error + Send + Sync>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let addr: SocketAddr = addr.parse()?;

    let mut tls = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(TrustAny))
        .with_no_client_auth();
    // Without this the handshake fails with no_application_protocol, and the
    // error does not say which side forgot.
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse()?)?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls)?,
    )));

    let conn = endpoint.connect(addr, "localhost")?.await?;
    let (mut driver, mut send_request) =
        h3::client::new(h3_quinn::Connection::new(conn)).await?;

    let drive = tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });

    let req = http::Request::builder()
        .method("GET")
        .uri(format!("https://localhost{path}"))
        .body(())?;

    let mut stream = send_request.send_request(req).await?;
    stream.finish().await?;
    let response = stream.recv_response().await?;

    let mut body = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await? {
        body.extend_from_slice(chunk.copy_to_bytes(chunk.remaining()).as_ref());
    }

    drive.abort();
    Ok((response.status().as_u16(), String::from_utf8_lossy(&body).to_string()))
}
