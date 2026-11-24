//! The `mtls` auth method end to end — TypeScript's `mtls` plugin over
//! `src/tls.ts`: a client certificate from the TLS socket (verified against
//! `client_ca`), or forwarded in a header on a TRUSTED surface only. In
//! `Optional` mode an unverified certificate still completes the handshake
//! and is simply not an identity (Node's `socket.authorized === false`);
//! `Required` refuses it at the handshake.

#![allow(non_snake_case)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::tls::{ClientCertMode, TlsOptions};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::Request;
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::net::{TcpListener, TcpStream};

struct Pki {
    server_pem: String,
    server_key: String,
    server_der: CertificateDer<'static>,
    ca_pem: String,
    alice: (String, String),
    stranger: (String, String),
}

fn pki() -> Pki {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "Test CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();

    let leaf = |cn: &str, signer: Option<(&rcgen::Certificate, &KeyPair)>| {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![format!("{cn}.example")]).unwrap();
        params.distinguished_name.push(DnType::CommonName, cn);
        let cert = match signer {
            Some((ca, ca_key)) => params.signed_by(&key, ca, ca_key).unwrap(),
            None => params.self_signed(&key).unwrap(),
        };
        (cert.pem(), key.serialize_pem())
    };
    let server = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    Pki {
        server_pem: server.cert.pem(),
        server_key: server.key_pair.serialize_pem(),
        server_der: server.cert.der().clone(),
        ca_pem: ca.pem(),
        alice: leaf("alice", Some((&ca, &ca_key))),
        stranger: leaf("stranger", None),
    }
}

/// Echoes the principal the proxy asserted.
async fn backend(seen: Arc<Mutex<Vec<Option<String>>>>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let seen = Arc::clone(&seen);
                    async move {
                        seen.lock().unwrap().push(
                            req.headers()
                                .get("proxy-principal-id")
                                .map(|v| v.to_str().unwrap().to_string()),
                        );
                        Ok::<_, Infallible>(http::Response::new(Full::new(Bytes::from("ok"))))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    addr
}

async fn proxy(
    upstream: SocketAddr,
    tls: Option<TlsOptions>,
    trusted: bool,
    header: Option<&str>,
) -> SocketAddr {
    let mut route = Route::new("secure", ShouldHandle::path("/"));
    route.backend = Some("api".into());
    route.auth = Some(gatecast_core::auth::AuthSelector::required("mtls"));
    let mut config = ProxyConfig::new(Backend::http(upstream.to_string()));
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config
        .backends
        .insert("api".into(), Backend::http(upstream.to_string()));
    if let Some(options) = tls {
        let built = gatecast_proxy::tls::server_tls(&options).unwrap();
        config.tls = Some(built.config);
        config.client_certs = built.client_certs;
    }
    config.surface_trusted = trusted;
    config.mtls.header = header.map(str::to_string);
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

/// GET over TLS, presenting `client` if given. `Err` = the handshake failed.
async fn get_tls(
    addr: SocketAddr,
    pki: &Pki,
    client: Option<&(String, String)>,
) -> Result<u16, String> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(pki.server_der.clone()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let config = match client {
        Some((cert, key)) => {
            let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert.as_bytes())
                .collect::<Result<_, _>>()
                .unwrap();
            let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key.as_bytes())
                .unwrap()
                .unwrap();
            builder.with_client_auth_cert(certs, key).unwrap()
        }
        None => builder.with_no_client_auth(),
    };
    let tcp = TcpStream::connect(addr).await.unwrap();
    let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .map_err(|e| e.to_string())?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(conn);
    let response = sender
        .send_request(
            Request::builder()
                .uri("/x")
                .header("host", "localhost")
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .map_err(|e| e.to_string())?;
    let status = response.status().as_u16();
    let _ = response.into_body().collect().await;
    Ok(status)
}

fn options(pki: &Pki, mode: Option<ClientCertMode>) -> TlsOptions {
    TlsOptions {
        cert: pki.server_pem.clone(),
        key: pki.server_key.clone(),
        client_ca: vec![pki.ca_pem.clone()],
        client_cert: mode,
        alpn: Some(vec!["http/1.1".into()]),
    }
}

#[tokio::test]
async fn OPTIONAL_a_verified_certificate_is_the_principal_and_anything_else_is_not() {
    let pki = pki();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let proxy = proxy(
        backend(Arc::clone(&seen)).await,
        Some(options(&pki, None)),
        false,
        None,
    )
    .await;
    assert_eq!(get_tls(proxy, &pki, Some(&pki.alice)).await, Ok(200));
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[Some("alice".to_string())]
    );
    // No certificate, and one that does not chain to the CA: the handshake
    // completes (Node's behaviour) and the route refuses.
    assert_eq!(get_tls(proxy, &pki, None).await, Ok(401));
    assert_eq!(get_tls(proxy, &pki, Some(&pki.stranger)).await, Ok(401));
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "nothing unauthenticated reached the backend"
    );
}

#[tokio::test]
async fn REQUIRED_refuses_an_unverifiable_certificate_at_the_handshake() {
    let pki = pki();
    let proxy = proxy(
        backend(Arc::default()).await,
        Some(options(&pki, Some(ClientCertMode::Required))),
        false,
        None,
    )
    .await;
    assert_eq!(get_tls(proxy, &pki, Some(&pki.alice)).await, Ok(200));
    assert!(
        get_tls(proxy, &pki, Some(&pki.stranger)).await.is_err(),
        "handshake should fail"
    );
}

async fn get_plain(addr: SocketAddr, headers: &[(&str, String)]) -> u16 {
    let client: hyper_util::client::legacy::Client<_, Empty<Bytes>> =
        hyper_util::client::legacy::Client::builder(TokioExecutor::new()).build_http();
    let mut request = Request::builder().uri(format!("http://{addr}/x"));
    for (k, v) in headers {
        request = request.header(*k, v.as_str());
    }
    client
        .request(request.body(Empty::new()).unwrap())
        .await
        .unwrap()
        .status()
        .as_u16()
}

fn encode_uri_component(s: &str) -> String {
    s.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

#[tokio::test]
async fn a_FORWARDED_certificate_counts_only_on_a_trusted_surface() {
    let pki = pki();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let upstream = backend(Arc::clone(&seen)).await;
    let forwarded = encode_uri_component(&pki.alice.0);
    let trusted = proxy(upstream, None, true, Some("x-amzn-mtls-clientcert")).await;
    assert_eq!(
        get_plain(trusted, &[("x-amzn-mtls-clientcert", forwarded.clone())]).await,
        200
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[Some("alice".to_string())]
    );
    // Anyone on the internet could set the header on a public surface.
    let public = proxy(upstream, None, false, Some("x-amzn-mtls-clientcert")).await;
    assert_eq!(
        get_plain(public, &[("x-amzn-mtls-clientcert", forwarded)]).await,
        401
    );
}
