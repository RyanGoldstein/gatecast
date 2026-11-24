#![cfg(feature = "http3")]
//! The native forwarder learning that a backend speaks HTTP/3.
//!
//! ⚠ Parity with the TypeScript forwarder, which gained this first. Without it
//! `ENGINE_LISTENER=native` silently forgoes the HTTP/3 upgrade — the same
//! deployment behaving differently depending on which listener is configured.
#![allow(non_snake_case)]

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_core::altsvc::UpstreamAltSvc;
use gatecast_proxy::{Backend, ProxyConfig};

/// A backend that answers with the given `Alt-Svc`, if any.
async fn backend_advertising(alt_svc: Option<&'static str>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        hyper_util::rt::TokioIo::new(stream),
                        hyper::service::service_fn(move |_req| async move {
                            let mut response = hyper::Response::new(http_body_util::Full::new(
                                Bytes::from_static(b"ok"),
                            ));
                            if let Some(value) = alt_svc {
                                response.headers_mut().insert(
                                    "alt-svc",
                                    http::HeaderValue::from_static(value),
                                );
                            }
                            Ok::<_, std::convert::Infallible>(response)
                        }),
                    )
                    .await;
            });
        }
    });
    format!("127.0.0.1:{}", addr.port())
}

async fn proxy_with(
    backend: String,
    known: Arc<Mutex<UpstreamAltSvc>>,
) -> std::net::SocketAddr {
    // A NAMED backend: discovery is keyed by name, so a route must select one.
    let mut route = gatecast_core::route::Route::new("all", gatecast_core::route::ShouldHandle::path("/"));
    route.backend = Some("primary".into());

    let mut config = ProxyConfig::new(Backend::parse(&backend));
    config.backends.insert("primary".to_string(), Backend::parse(&backend));
    config.policy = Some(Arc::new(gatecast_core::pipeline::PolicySet {
        filter: gatecast_core::paths::PathFilter::default(),
        auth_paths: gatecast_core::paths::AuthPathPolicy::default(),
        router: gatecast_core::route::Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.upstream_alt_svc = Some(known);

    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind proxy");
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

async fn get(addr: std::net::SocketAddr) -> u16 {
    let stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .expect("handshake");
    tokio::spawn(async move { let _ = conn.await; });
    let request = hyper::Request::builder()
        .uri("/")
        .header("host", "localhost")
        .body(http_body_util::Empty::<Bytes>::new())
        .expect("request");
    sender.send_request(request).await.expect("send").status().as_u16()
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[tokio::test]
async fn LEARNS_from_a_backend_that_advertises() {
    let known = Arc::new(Mutex::new(UpstreamAltSvc::default()));
    let backend = backend_advertising(Some("h3=\":8443\"; ma=3600")).await;
    let proxy = proxy_with(backend, Arc::clone(&known)).await;

    assert!(known.lock().unwrap().live_backends(now()).is_empty());
    assert_eq!(get(proxy).await, 200);
    assert_eq!(known.lock().unwrap().h3_for("primary", now()), Some(":8443"));
}

#[tokio::test]
async fn learns_NOTHING_from_a_backend_that_says_nothing() {
    let known = Arc::new(Mutex::new(UpstreamAltSvc::default()));
    let backend = backend_advertising(None).await;
    let proxy = proxy_with(backend, Arc::clone(&known)).await;

    assert_eq!(get(proxy).await, 200);
    assert!(known.lock().unwrap().live_backends(now()).is_empty());
}

#[tokio::test]
async fn an_OPTED_OUT_backend_stays_un_upgraded() {
    let known = Arc::new(Mutex::new(UpstreamAltSvc::new(["primary"])));
    let backend = backend_advertising(Some("h3=\":8443\"; ma=3600")).await;
    let proxy = proxy_with(backend, Arc::clone(&known)).await;

    assert_eq!(get(proxy).await, 200);
    // The header arrived and was ignored — the switch works where it matters.
    assert_eq!(known.lock().unwrap().h3_for("primary", now()), None);
}

#[tokio::test]
async fn does_not_learn_from_our_OWN_advertisement() {
    // The proxy overwrites `alt-svc` on the way out to advertise its own HTTP/3
    // listener. Recording after that would make EVERY backend appear to speak
    // HTTP/3 the moment we did — so the read has to happen first, and this is
    // the test that pins the ordering.
    let known = Arc::new(Mutex::new(UpstreamAltSvc::default()));
    let backend = backend_advertising(None).await;

    let mut route = gatecast_core::route::Route::new("all", gatecast_core::route::ShouldHandle::path("/"));
    route.backend = Some("primary".into());
    let mut config = ProxyConfig::new(Backend::parse(&backend));
    config.backends.insert("primary".to_string(), Backend::parse(&backend));
    config.policy = Some(Arc::new(gatecast_core::pipeline::PolicySet {
        filter: gatecast_core::paths::PathFilter::default(),
        auth_paths: gatecast_core::paths::AuthPathPolicy::default(),
        router: gatecast_core::route::Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.upstream_alt_svc = Some(Arc::clone(&known));
    // We advertise our own HTTP/3 listener.
    config.advertise_h3_port = Some(443);

    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind");
    let addr = server.local_addr();
    tokio::spawn(server.serve());

    assert_eq!(get(addr).await, 200);
    assert!(
        known.lock().unwrap().live_backends(now()).is_empty(),
        "the proxy learned HTTP/3 from its OWN advertisement",
    );
}

// ── the upgrade itself ────────────────────────────────────────────────

/// A proxy that has ALREADY learned the backend speaks HTTP/3, with a client
/// configured — so the only remaining question is eligibility.
async fn proxy_ready_to_upgrade(
    backend: String,
    known: Arc<Mutex<UpstreamAltSvc>>,
) -> std::net::SocketAddr {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let mut route = gatecast_core::route::Route::new("all", gatecast_core::route::ShouldHandle::path("/"));
    route.backend = Some("primary".into());

    let mut config = ProxyConfig::new(Backend::parse(&backend));
    config.backends.insert("primary".to_string(), Backend::parse(&backend));
    config.policy = Some(Arc::new(gatecast_core::pipeline::PolicySet {
        filter: gatecast_core::paths::PathFilter::default(),
        auth_paths: gatecast_core::paths::AuthPathPolicy::default(),
        router: gatecast_core::route::Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.upstream_alt_svc = Some(known);
    // ⚠ A client pointed at nothing reachable. Every H3 attempt therefore
    // FAILS, which is what makes the fallback observable: a request that comes
    // back 200 from the plaintext backend proves the fallback ran, and one that
    // never attempted H3 proves the guard ran.
    config.http3 = Some(Arc::new(
        gatecast_http3::Http3Client::new(rustls::RootCertStore::empty(), gatecast_http3::ClientOptions {
            connect_timeout: std::time::Duration::from_millis(200),
            request_timeout: std::time::Duration::from_millis(400),
        })
        .expect("client"),
    ));

    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind proxy");
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

async fn get_with(addr: std::net::SocketAddr, headers: &[(&str, &str)]) -> u16 {
    let stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .expect("handshake");
    tokio::spawn(async move { let _ = conn.await; });
    let mut builder = hyper::Request::builder().uri("/").header("host", "localhost");
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = builder.body(http_body_util::Empty::<Bytes>::new()).expect("request");
    sender.send_request(request).await.expect("send").status().as_u16()
}

#[tokio::test]
async fn FALLS_BACK_to_HTTP1_when_the_QUIC_path_fails() {
    // The property that makes the upgrade safe to enable: a backend that
    // stopped serving h3, or a network that drops UDP, must not take the
    // request with it while a working TCP path sits right there.
    let known = Arc::new(Mutex::new(UpstreamAltSvc::default()));
    known.lock().unwrap().record("primary", Some("h3=\":45999\"; ma=3600"), now());

    let backend = backend_advertising(None).await;
    let proxy = proxy_ready_to_upgrade(backend, Arc::clone(&known)).await;

    assert_eq!(get_with(proxy, &[]).await, 200, "the request must survive a failed QUIC path");
    // ...and the backend is opted out, so the next request does not pay it again.
    assert!(known.lock().unwrap().is_opted_out("primary"));
}

#[tokio::test]
async fn an_SSE_REQUEST_is_never_upgraded() {
    // The correctness guard. The client is unary, so an SSE response over it
    // never arrives — the endpoint stops working rather than degrading. Proven
    // by the backend NOT being opted out: no H3 attempt was made at all, which
    // a status code alone cannot distinguish from a successful fallback.
    let known = Arc::new(Mutex::new(UpstreamAltSvc::default()));
    known.lock().unwrap().record("primary", Some("h3=\":45999\"; ma=3600"), now());

    let backend = backend_advertising(None).await;
    let proxy = proxy_ready_to_upgrade(backend, Arc::clone(&known)).await;

    // An SSE request is a realtime CONNECTION request, never proxied upstream —
    // as in TypeScript, whose server intercepts it before the forwarder. This
    // route does not offer messaging, so it is 404 (the messaging gate).
    assert_eq!(get_with(proxy, &[("accept", "text/event-stream")]).await, 404);
    assert!(
        !known.lock().unwrap().is_opted_out("primary"),
        "an SSE request must not even ATTEMPT the HTTP/3 path",
    );
}
