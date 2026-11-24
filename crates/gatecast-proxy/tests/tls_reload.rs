//! Rotated TLS material is served without a restart — TypeScript's
//! `watchTlsMaterial`: content polling, new connections get the new
//! certificate, and a half-written pair keeps the working one.

#![allow(non_snake_case)]

use std::sync::Arc;

use gatecast_proxy::tls::{ReloadingTls, TlsOptions};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use rustls::pki_types::{CertificateDer, ServerName};

fn cert(cn: &str) -> (String, String, CertificateDer<'static>) {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let c = params.self_signed(&key).unwrap();
    (c.pem(), key.serialize_pem(), c.der().clone())
}

/// The certificate the server presents to a new connection.
async fn served(addr: std::net::SocketAddr) -> CertificateDer<'static> {
    #[derive(Debug)]
    struct AnyCert;
    impl rustls::client::danger::ServerCertVerifier for AnyCert {
        fn verify_server_cert(
            &self,
            _: &CertificateDer<'_>,
            _: &[CertificateDer<'_>],
            _: &ServerName<'_>,
            _: &[u8],
            _: rustls::pki_types::UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }
        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }
        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }
        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            rustls::crypto::ring::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .dangerous()
    .with_custom_certificate_verifier(Arc::new(AnyCert))
    .with_no_client_auth();
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    tls.get_ref().1.peer_certificates().unwrap()[0].clone()
}

#[tokio::test]
async fn a_ROTATED_certificate_is_served_to_new_connections_and_a_half_written_pair_is_not() {
    let dir = std::env::temp_dir().join(format!("dp-tls-reload-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert_path, key_path) = (dir.join("tls.crt"), dir.join("tls.key"));
    let (a_pem, a_key, a_der) = cert("first");
    std::fs::write(&cert_path, &a_pem).unwrap();
    std::fs::write(&key_path, &a_key).unwrap();

    let reloading = ReloadingTls::new(TlsOptions {
        cert: cert_path.to_string_lossy().into(),
        key: key_path.to_string_lossy().into(),
        alpn: Some(vec!["http/1.1".into()]),
        ..TlsOptions::default()
    })
    .unwrap();
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.tls_reload = Some(Arc::clone(&reloading));
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());

    assert_eq!(served(addr).await, a_der);
    assert!(
        reloading.check().is_none(),
        "unchanged material is not a reload"
    );

    // Rotated: both files rewritten.
    let (b_pem, b_key, b_der) = cert("second");
    std::fs::write(&cert_path, &b_pem).unwrap();
    std::fs::write(&key_path, &b_key).unwrap();
    assert_eq!(reloading.check(), Some(Ok(())));
    assert_eq!(served(addr).await, b_der);

    // Half-written: a new certificate beside the OLD key. Refused, and the
    // working one keeps serving; completing the pair then takes.
    let (c_pem, c_key, c_der) = cert("third");
    std::fs::write(&cert_path, &c_pem).unwrap();
    assert!(matches!(reloading.check(), Some(Err(_))));
    assert_eq!(served(addr).await, b_der);
    std::fs::write(&key_path, &c_key).unwrap();
    assert_eq!(reloading.check(), Some(Ok(())));
    assert_eq!(served(addr).await, c_der);
    let _ = std::fs::remove_dir_all(&dir);
}
