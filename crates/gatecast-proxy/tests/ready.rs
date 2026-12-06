//! `<prefix>/ready` — TypeScript's test/ready.test.ts: 200 when a real request
//! through the upstream client reaches the in-process echo backend; ⚠ 503
//! "draining" from the moment the shutdown signal lands, while the listener
//! still serves its pre-stop window; GET and HEAD only; and every listener
//! hosts it, whatever CONTROL_ENDPOINTS lists.
#![allow(non_snake_case)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_proxy::{Backend, DrainOptions, HttpServer, ProxyConfig};
use http::Request;
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioExecutor;

async fn start(drain: DrainOptions) -> (SocketAddr, tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    let policy = gatecast_core::config::build_policy(&gatecast_core::config::RawConfig::default()).unwrap();
    assert!(policy.surfaces[0].endpoints.iter().any(|e| e == "ready"), "every listener hosts ready");
    config.policy = Some(Arc::new(policy));
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        server.serve_with_drain(async move { let _ = rx.await; }, drain).await;
    });
    (addr, tx, handle)
}

async fn call(proxy: SocketAddr, method: &str, path: &str) -> (u16, String, Option<String>) {
    let client: hyper_util::client::legacy::Client<_, Empty<Bytes>> =
        hyper_util::client::legacy::Client::builder(TokioExecutor::new()).build(hyper_util::client::legacy::connect::HttpConnector::new());
    let response = client
        .request(Request::builder().method(method).uri(format!("http://{proxy}{path}")).body(Empty::<Bytes>::new()).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    let cache = response.headers().get("cache-control").map(|v| v.to_str().unwrap().to_string());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned(), cache)
}

#[tokio::test]
async fn ready_through_the_real_upstream_client_GET_and_HEAD_only_never_cached() {
    let (proxy, tx, handle) = start(DrainOptions { pre_stop: Duration::ZERO, drain_timeout: Duration::from_millis(100) }).await;
    let (status, body, cache) = call(proxy, "GET", "/_/ready").await;
    assert_eq!((status, body.as_str(), cache.as_deref()), (200, r#"{"status":"ready"}"#, Some("no-store")));
    assert_eq!(call(proxy, "HEAD", "/_/ready").await.0, 200);
    assert_eq!(call(proxy, "POST", "/_/ready").await.0, 405);
    let _ = tx.send(());
    handle.await.unwrap();
}

#[tokio::test]
async fn DRAINING_503_the_moment_the_signal_lands_while_the_pre_stop_window_still_serves() {
    let (proxy, tx, handle) = start(DrainOptions { pre_stop: Duration::from_millis(600), drain_timeout: Duration::from_millis(100) }).await;
    assert_eq!(call(proxy, "GET", "/_/ready").await.0, 200);
    let _ = tx.send(());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (status, body, _) = call(proxy, "GET", "/_/ready").await;
    assert_eq!((status, body.as_str()), (503, r#"{"status":"draining","reason":"draining"}"#));
    // Still serving everything else through the window (no route here: 404, but answered).
    assert_eq!(call(proxy, "GET", "/anything").await.0, 404);
    handle.await.unwrap();
}

#[test]
fn every_listener_hosts_ready_whatever_CONTROL_ENDPOINTS_lists() {
    let policy = gatecast_core::config::build_policy(&gatecast_core::config::RawConfig { control_endpoints: Some("client,worker"), ..Default::default() }).unwrap();
    assert_eq!(policy.surfaces[0].endpoints, vec!["client".to_string(), "worker".to_string(), "ready".to_string()]);
}
