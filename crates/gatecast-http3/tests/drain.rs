//! The QUIC listener must DRAIN on shutdown, not sever.
//!
//! ⚠ Until `serve_with_shutdown` existed there was no way to stop this listener
//! at all: `serve()` never returns. `gatecast-server` spawned it and drained only the
//! TCP server on SIGTERM, so every rollout cut HTTP/3 connections mid-request
//! while carefully draining HTTP/1.1 beside them.
#![allow(non_snake_case)]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use gatecast_http3::{DrainOptions, Http3Server, Reply};
use http::Request;

fn quick_drain(pre_stop_ms: u64, timeout_ms: u64) -> DrainOptions {
    DrainOptions {
        pre_stop: Duration::from_millis(pre_stop_ms),
        drain_timeout: Duration::from_millis(timeout_ms),
    }
}

#[tokio::test]
async fn an_idle_listener_stops_PROMPTLY() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).expect("bind");

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let started = Instant::now();
    let serving = tokio::spawn(async move {
        server
            .serve_with_shutdown(
                Arc::new(|_r: Request<()>, _b: Bytes| async { Reply::text(Bytes::new()) }),
                async { let _ = rx.await; },
                quick_drain(0, 2_000),
            )
            .await;
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    tx.send(()).expect("signal");
    serving.await.expect("serve task");

    // ⚠ With nothing connected there is nothing to wait for. A drain that
    // always burned its full timeout would add 15s to every rollout for a pod
    // serving no QUIC traffic at all.
    assert!(started.elapsed() < Duration::from_secs(2), "took {:?}", started.elapsed());
}

#[tokio::test]
async fn the_PRE_STOP_window_keeps_ACCEPTING_after_the_signal() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let cert = certs[0].clone();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).expect("bind");
    let addr = server.local_addr();

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(async move {
        server
            .serve_with_shutdown(
                Arc::new(|_r: Request<()>, _b: Bytes| async { Reply::text(Bytes::from_static(b"ok")) }),
                async { let _ = rx.await; },
                quick_drain(400, 2_000),
            )
            .await;
    });

    // Signal FIRST, then connect — the race Kubernetes actually creates, since
    // it removes the pod from its Service endpoints and sends SIGTERM
    // concurrently. A listener that stopped accepting on the signal would
    // refuse this connection, which is a 502 caused by shutting down promptly.
    tokio::time::sleep(Duration::from_millis(50)).await;
    tx.send(()).expect("signal");
    tokio::time::sleep(Duration::from_millis(50)).await;

    // ⚠ A REAL handshake and request. The first version of this test sent a UDP
    // datagram and asserted `send_to` succeeded — which it does whether or not
    // anything is listening, because UDP is connectionless. That assertion
    // could not fail, and a mutation that slept through the pre-stop window
    // instead of continuing to accept passed against it.
    let (status, body) = common::client_get(addr, cert, "/").await;
    assert_eq!(status, http::StatusCode::OK, "connection refused during pre-stop");
    assert_eq!(body, "ok");

    serving.await.expect("serve task");
}

#[tokio::test]
async fn ZERO_pre_stop_stops_accepting_AT_ONCE() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).expect("bind");

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let started = Instant::now();
    let serving = tokio::spawn(async move {
        server
            .serve_with_shutdown(
                Arc::new(|_r: Request<()>, _b: Bytes| async { Reply::text(Bytes::new()) }),
                async { let _ = rx.await; },
                quick_drain(0, 1_000),
            )
            .await;
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    tx.send(()).expect("signal");
    serving.await.expect("serve task");

    // The escape hatch for a caller that has already been removed from service
    // and wants out now. It must not sit through a pre-stop window it disabled.
    assert!(started.elapsed() < Duration::from_millis(900), "took {:?}", started.elapsed());
}

#[tokio::test]
async fn the_drain_is_BOUNDED() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).expect("bind");

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let started = Instant::now();
    let serving = tokio::spawn(async move {
        server
            .serve_with_shutdown(
                Arc::new(|_r: Request<()>, _b: Bytes| async { Reply::text(Bytes::new()) }),
                async { let _ = rx.await; },
                quick_drain(0, 300),
            )
            .await;
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    tx.send(()).expect("signal");
    serving.await.expect("serve task");

    // ⚠ `wait_idle()` alone can wait forever. The timeout is what stops one
    // wedged connection from holding a deployment open past its grace period,
    // where the kubelet SIGKILLs and the drain was worse than useless.
    assert!(started.elapsed() < Duration::from_secs(3), "took {:?}", started.elapsed());
}

#[tokio::test]
async fn a_draining_connection_is_told_to_GO_and_what_is_IN_FLIGHT_finishes() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let cert = certs[0].clone();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).expect("bind");
    let addr = server.local_addr();

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(async move {
        server
            .serve_with_shutdown(
                Arc::new(|r: Request<()>, _b: Bytes| async move {
                    if r.uri().path() == "/slow" {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                    }
                    Reply::text(Bytes::from(r.uri().path().to_string()))
                }),
                async { let _ = rx.await; },
                // ⚠ A LONG drain timeout: finishing well inside it is the point.
                quick_drain(0, 10_000),
            )
            .await;
    });

    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).expect("trust the test cert");
    let mut tls = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).expect("client endpoint");
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).expect("quic client config"),
    )));
    let conn = endpoint.connect(addr, "localhost").expect("connect").await.expect("handshake");
    let (mut driver, send_request) = h3::client::new(h3_quinn::Connection::new(conn)).await.expect("h3 client");
    // Kept alive by the client, as a browser keeps one: it never closes it.
    tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });
    let get = |path: &'static str| {
        let mut send_request = send_request.clone();
        async move {
            let req = Request::builder().uri(format!("https://localhost{path}")).body(()).expect("request");
            let mut stream = send_request.send_request(req).await.expect("send_request");
            stream.finish().await.expect("finish");
            let status = stream.recv_response().await.expect("response").status();
            let mut body = Vec::new();
            while let Some(mut chunk) = stream.recv_data().await.expect("data") {
                use bytes::Buf;
                body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
            }
            (status, String::from_utf8(body).expect("utf-8"))
        }
    };
    assert_eq!(get("/").await.1, "/");

    let slow = tokio::spawn(get("/slow"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = Instant::now();
    tx.send(()).expect("signal");

    // The request in flight when draining began is answered…
    assert_eq!(slow.await.expect("slow request"), (http::StatusCode::OK, "/slow".to_string()));
    // …and the connection is then closed by the server (GOAWAY, RFC 9114
    // §5.2), so the drain ends with it — not at its 10 s timeout, which an
    // idle connection held open every time before.
    serving.await.expect("serve task");
    assert!(started.elapsed() < Duration::from_secs(3), "took {:?}", started.elapsed());
}
