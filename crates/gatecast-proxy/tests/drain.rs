//! Connection draining, for zero-downtime rollouts.
//!
//! ⚠ Two separate behaviours, and the second is the one that is easy to miss.
//!
//! **Draining** waits for in-flight work before returning, so a caller that
//! exits afterwards does not sever requests mid-response.
//!
//! **The pre-stop delay** keeps ACCEPTING for a while after the shutdown signal.
//! Kubernetes removes a terminating pod from its Service endpoints and sends
//! SIGTERM *concurrently*, and endpoint removal has to reach every kube-proxy
//! and ingress before traffic stops arriving. A process that stops accepting the
//! instant SIGTERM lands refuses connections that were routed to it microseconds
//! earlier — 502s caused by shutting down too promptly. The delay is the fix, and
//! it is why "graceful shutdown" and "zero downtime" are not the same thing.

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use gatecast_proxy::{Backend, DrainOptions, HttpServer, ProxyConfig};
use http::Request;
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

/// A backend that takes `delay` to answer, so a request can be in flight when
/// the shutdown signal arrives.
async fn slow_backend(delay: Duration) -> SocketAddr {
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |_req: Request<Incoming>| async move {
                    tokio::time::sleep(delay).await;
                    Ok::<_, Infallible>(http::Response::new(Full::new(Bytes::from_static(b"done"))))
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    addr
}

async fn start(backend: SocketAddr, drain: DrainOptions) -> (SocketAddr, tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.backends = HashMap::new();
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        server
            .serve_with_drain(
                async move {
                    let _ = rx.await;
                },
                drain,
            )
            .await;
    });
    (addr, tx, handle)
}

async fn get(proxy: SocketAddr) -> Result<String, String> {
    let client: hyper_util::client::legacy::Client<
        hyper_util::client::legacy::connect::HttpConnector,
        Empty<Bytes>,
    > = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .build(hyper_util::client::legacy::connect::HttpConnector::new());
    match client
        .request(
            Request::builder()
                .uri(format!("http://{proxy}/"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
    {
        Ok(response) => {
            let body = response.into_body().collect().await.unwrap().to_bytes();
            Ok(String::from_utf8_lossy(&body).into_owned())
        }
        Err(err) => Err(err.to_string()),
    }
}

#[tokio::test]
async fn an_IN_FLIGHT_request_COMPLETES_after_the_shutdown_signal() {
    // ⚠ The property zero-downtime rests on. Before the drain existed,
    // `serve_until` returned as soon as it stopped accepting, so a caller that
    // exited next severed this response mid-flight.
    let backend = slow_backend(Duration::from_millis(600)).await;
    let (proxy, stop, handle) = start(
        backend,
        DrainOptions { pre_stop: Duration::ZERO, drain_timeout: Duration::from_secs(5) },
    )
    .await;

    let request = tokio::spawn(async move { get(proxy).await });
    // Let it reach the backend, then signal.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let _ = stop.send(());

    // The server must not finish before the request it is already serving.
    handle.await.unwrap();
    assert_eq!(request.await.unwrap().as_deref(), Ok("done"));
}

#[tokio::test]
async fn the_PRE_STOP_delay_keeps_ACCEPTING_after_the_signal() {
    // ⚠ The half that is easy to miss. A connection arriving after SIGTERM but
    // before the orchestrator stopped routing here must still be served.
    let backend = slow_backend(Duration::from_millis(10)).await;
    let (proxy, stop, handle) = start(
        backend,
        DrainOptions { pre_stop: Duration::from_millis(700), drain_timeout: Duration::from_secs(5) },
    )
    .await;

    let _ = stop.send(());
    // A brand-new connection, made AFTER the shutdown signal.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(get(proxy).await.as_deref(), Ok("done"), "still accepting during pre-stop");

    handle.await.unwrap();
    // ...and refused once the delay has passed.
    assert!(get(proxy).await.is_err(), "no longer accepting once drained");
}

#[tokio::test]
async fn ZERO_pre_stop_stops_accepting_at_once() {
    // The opt-out, for a caller that owns its own lifecycle — and the behaviour
    // that causes 502s if chosen in Kubernetes.
    let backend = slow_backend(Duration::from_millis(10)).await;
    let (proxy, stop, handle) = start(backend, DrainOptions::immediate()).await;

    let _ = stop.send(());
    handle.await.unwrap();
    assert!(get(proxy).await.is_err());
}

#[tokio::test]
async fn the_drain_is_BOUNDED_so_a_wedged_connection_cannot_block_a_rollout() {
    // ⚠ A drain that waited forever would turn a stuck request into a SIGKILL,
    // which is worse than the severed response it was meant to prevent.
    let backend = slow_backend(Duration::from_secs(30)).await;
    let (proxy, stop, handle) = start(
        backend,
        DrainOptions { pre_stop: Duration::ZERO, drain_timeout: Duration::from_millis(400) },
    )
    .await;

    let _request = tokio::spawn(async move { get(proxy).await });
    tokio::time::sleep(Duration::from_millis(150)).await;

    let started = Instant::now();
    let _ = stop.send(());
    handle.await.unwrap();
    let waited = started.elapsed();

    assert!(waited < Duration::from_secs(3), "gave up after {waited:?}, not after the backend");
    assert!(waited >= Duration::from_millis(300), "but it did wait: {waited:?}");
}

#[tokio::test]
async fn an_idle_server_drains_INSTANTLY() {
    // Nothing in flight, nothing to wait for — a rollout of quiet pods must not
    // pay the drain timeout each.
    let backend = slow_backend(Duration::from_millis(10)).await;
    let (_proxy, stop, handle) = start(
        backend,
        DrainOptions { pre_stop: Duration::ZERO, drain_timeout: Duration::from_secs(30) },
    )
    .await;

    let started = Instant::now();
    let _ = stop.send(());
    handle.await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(1), "waited {:?}", started.elapsed());
}

#[test]
fn the_DEFAULTS_fit_inside_a_standard_grace_period() {
    // ⚠ Asserting the default itself. Kubernetes defaults
    // `terminationGracePeriodSeconds` to 30; a pre-stop plus drain that
    // exceeded it would be SIGKILLed mid-drain, making the whole mechanism
    // worse than useless — it would delay the kill without completing.
    let drain = DrainOptions::default();
    let total = drain.pre_stop + drain.drain_timeout;
    assert!(total < Duration::from_secs(30), "{total:?} must fit in the grace period");
    assert!(!drain.pre_stop.is_zero(), "a zero pre-stop is what causes the 502s");
}
