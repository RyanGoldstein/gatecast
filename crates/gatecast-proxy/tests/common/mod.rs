//! Shared helpers for the gatecast-proxy integration tests.
#![allow(dead_code)]

use std::net::SocketAddr;

use bytes::Bytes;

/// A proxy in front of a backend that answers everything with `ok`.
pub async fn start_publish_proxy() -> (SocketAddr, ()) {
    let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind backend");
    let backend_addr = backend.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((stream, _)) = backend.accept().await {
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        hyper_util::rt::TokioIo::new(stream),
                        hyper::service::service_fn(|_req| async {
                            Ok::<_, std::convert::Infallible>(hyper::Response::new(
                                http_body_util::Full::new(Bytes::from_static(b"ok")),
                            ))
                        }),
                    )
                    .await;
            });
        }
    });

    // ⚠ The publish endpoint must be DECLARED on this surface, or the path is
    // ordinary proxy traffic and never reaches the bounded collector — which is
    // how the first version of this test got a 502 from the backend and
    // reported the limit as broken.
    let set = gatecast_core::pipeline::PolicySet {
        filter: gatecast_core::paths::PathFilter::default(),
        auth_paths: gatecast_core::paths::AuthPathPolicy::default(),
        router: gatecast_core::route::Router::new(vec![gatecast_core::route::Route::new(
            "all",
            gatecast_core::route::ShouldHandle::path("/"),
        )]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["publish".to_string(), "callback".to_string()])],
        default_method: None,
    };

    let mut config = gatecast_proxy::ProxyConfig::new(gatecast_proxy::Backend::parse(&format!(
        "127.0.0.1:{}",
        backend_addr.port()
    )));
    config.policy = Some(std::sync::Arc::new(set));
    // ⚠ A control PLANE, not just the endpoint list. Without one the dispatch
    // answers 501 before the body is ever read — which is what made the first
    // version of this test report the size limit as broken when it was simply
    // never reached.
    config.control = Some(std::sync::Arc::new(gatecast_proxy::control::ControlPlane::new(
        *b"test-secret-key!",
        "/_proxy",
    )));
    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind proxy");
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    (addr, ())
}

/// POST with an explicit `Content-Length`.
pub async fn post(addr: SocketAddr, path: &str, body: Vec<u8>) -> u16 {
    send(addr, path, body, false).await
}

/// POST with no declared length, so `size_hint` cannot report one.
pub async fn post_chunked(addr: SocketAddr, path: &str, body: Vec<u8>) -> u16 {
    send(addr, path, body, true).await
}

async fn send(addr: SocketAddr, path: &str, body: Vec<u8>, chunked: bool) -> u16 {
    use http_body_util::{Either, Full, StreamBody};

    let stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .expect("handshake");
    tokio::spawn(async move { let _ = conn.await; });

    let body = if chunked {
        let frames = futures_util::stream::iter(vec![Ok::<_, std::convert::Infallible>(
            hyper::body::Frame::data(Bytes::from(body)),
        )]);
        Either::Left(StreamBody::new(frames))
    } else {
        Either::Right(Full::<Bytes>::new(Bytes::from(body)))
    };

    let request = hyper::Request::builder()
        .method("POST")
        .uri(path)
        .header("host", "localhost")
        .body(body)
        .expect("request");

    match sender.send_request(request).await {
        Ok(response) => response.status().as_u16(),
        // ⚠ Reported as 0 rather than panicking. A server that closes the
        // connection instead of answering is a real outcome here, and an
        // assertion naming the status it wanted is more use than a panic.
        Err(_) => 0,
    }
}
