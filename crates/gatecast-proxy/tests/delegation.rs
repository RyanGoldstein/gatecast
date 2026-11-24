//! What the Rust pipeline hands to JavaScript, and what it refuses to.
//!
//! The embedded listener owns the public socket and forwards what it cannot
//! serve itself. Which decisions forward is a security question, not a routing
//! convenience:
//!
//! - **`Delegate`** — the route declares hooks, which are why it exists.
//! - **`NotFound`** — no Rust route matched. ⚠ This one is load-bearing: the
//!   JavaScript router accepts predicates and regexes that `gatecast-core`
//!   deliberately refuses, so "no Rust route" genuinely does not mean "no
//!   route". the host application's own host matchers are regexes; without this they would
//!   404 rather than reaching the pipeline that can match them.
//! - ⚠ **`Refused`** — a denied path. **Never delegated.** A deny list is the
//!   control an operator reaches for during an incident; forwarding a denied
//!   path to a pipeline that might serve it would defeat the one thing holding
//!   the door shut.

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

type Hits = Arc<AtomicUsize>;

/// A server that names itself, so a test can tell WHICH one answered.
async fn start_named(label: &'static str) -> (SocketAddr, Hits) {
    let hits: Hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let counter = Arc::clone(&hits);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |_req: Request<Incoming>| {
                    let counter = Arc::clone(&counter);
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, Infallible>(
                            http::Response::builder()
                                .header("x-served-by", label)
                                .body(Empty::<Bytes>::new())
                                .unwrap(),
                        )
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (addr, hits)
}

fn policy() -> PolicySet {
    let mut served = Route::new("served", ShouldHandle::path("/served"));
    served.backend = Some("primary".into());

    let mut hooked = Route::new("hooked", ShouldHandle::path("/hooked"));
    hooked.js_only = true;

    PolicySet {
        // ⚠ The kill switch under test.
        filter: PathFilter::new(&[], &["/internal"], 404),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![served, hooked]),
        surfaces: Vec::new(),
        default_method: None,
    }
}

async fn start_proxy(backend: SocketAddr, delegate: Option<SocketAddr>) -> SocketAddr {
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(policy()));
    let mut named = HashMap::new();
    named.insert("primary".to_string(), Backend::http(backend.to_string()));
    config.backends = named;
    config.delegate = delegate.map(|addr| Backend::http(addr.to_string()));

    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

/// Status and which server answered.
async fn get(proxy: SocketAddr, path: &str) -> (StatusCode, Option<String>) {
    let client: Client<HttpConnector, Empty<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let response = client
        .request(
            Request::builder()
                .uri(format!("http://{proxy}{path}"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let who = response
        .headers()
        .get("x-served-by")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let _ = response.into_body().collect().await;
    (status, who)
}

// ── with a delegate ───────────────────────────────────────────────────

#[tokio::test]
async fn a_route_Rust_can_serve_NEVER_reaches_the_delegate() {
    // The whole point: unhooked routes stay in Rust.
    let (backend, backend_hits) = start_named("backend").await;
    let (delegate, delegate_hits) = start_named("javascript").await;
    let proxy = start_proxy(backend, Some(delegate)).await;

    let (status, who) = get(proxy, "/served").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(who.as_deref(), Some("backend"));
    assert_eq!(backend_hits.load(Ordering::SeqCst), 1);
    assert_eq!(delegate_hits.load(Ordering::SeqCst), 0, "JavaScript was not involved");
}

#[tokio::test]
async fn a_HOOKED_route_is_delegated_rather_than_refused() {
    let (backend, _) = start_named("backend").await;
    let (delegate, delegate_hits) = start_named("javascript").await;
    let proxy = start_proxy(backend, Some(delegate)).await;

    let (status, who) = get(proxy, "/hooked").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(who.as_deref(), Some("javascript"));
    assert_eq!(delegate_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_UNMATCHED_route_is_delegated_because_JavaScript_may_match_it() {
    // ⚠ Load-bearing. The JavaScript router accepts predicates and regexes that
    // `gatecast-core` deliberately refuses — the host application's own host matchers are regexes
    // — so a request with no Rust route may still have a JavaScript one.
    // 404-ing here would silently drop every route the Rust config cannot
    // express.
    let (backend, _) = start_named("backend").await;
    let (delegate, delegate_hits) = start_named("javascript").await;
    let proxy = start_proxy(backend, Some(delegate)).await;

    let (status, who) = get(proxy, "/something-only-javascript-knows").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(who.as_deref(), Some("javascript"));
    assert_eq!(delegate_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_DENIED_path_is_refused_and_NEVER_delegated() {
    // ⚠ The security property. A deny list is what an operator reaches for
    // during an incident; forwarding a denied path to a pipeline that might
    // serve it would defeat the one control holding the door shut.
    //
    // Production held the host-header bypass shut with exactly this mechanism.
    let (backend, backend_hits) = start_named("backend").await;
    let (delegate, delegate_hits) = start_named("javascript").await;
    let proxy = start_proxy(backend, Some(delegate)).await;

    let (status, who) = get(proxy, "/internal/secrets").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(who, None, "nothing served it");
    assert_eq!(delegate_hits.load(Ordering::SeqCst), 0, "⚠ the deny list is not a reroute");
    assert_eq!(backend_hits.load(Ordering::SeqCst), 0);
}

// ── without a delegate: standalone behaviour is unchanged ─────────────

#[tokio::test]
async fn with_NO_delegate_a_hooked_route_is_refused_as_before() {
    // The embedded listener is additive: `gatecast-server` standalone must behave
    // exactly as it did, refusing what it cannot serve.
    let (backend, _) = start_named("backend").await;
    let proxy = start_proxy(backend, None).await;

    let (status, _) = get(proxy, "/hooked").await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
}

#[tokio::test]
async fn with_NO_delegate_an_unmatched_route_is_404_as_before() {
    let (backend, _) = start_named("backend").await;
    let proxy = start_proxy(backend, None).await;

    let (status, _) = get(proxy, "/nothing-here").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn with_NO_delegate_a_servable_route_still_works() {
    // Non-vacuity: the two tests above would also pass if the proxy were
    // refusing everything.
    let (backend, _) = start_named("backend").await;
    let proxy = start_proxy(backend, None).await;

    let (status, who) = get(proxy, "/served").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(who.as_deref(), Some("backend"));
}

// ── shutdown ──────────────────────────────────────────────────────────
//
// ⚠ These exist because mutation testing found `serve_until` had NO Rust-side
// test at all: `stop()` was only ever exercised from a Node script, so breaking
// the shutdown path passed the entire suite. A listener embedded in another
// process is one whose lifecycle somebody else owns, which makes "it actually
// stops" a property rather than a detail.
//
// ⚠ Known limit, recorded rather than papered over: these do not distinguish a
// CLEAN stop from a panicking one. Changing `break` to `continue` in the accept
// loop re-polls a completed future, which panics the task — and a panicked task
// also drops the listener and releases the socket, so the observable outcome is
// identical. Catching that needs an assertion about the task's health, not
// about the port, and is not attempted here.

use std::time::Duration;

async fn start_stoppable(backend: SocketAddr) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(policy()));
    let mut named = HashMap::new();
    named.insert("primary".to_string(), Backend::http(backend.to_string()));
    config.backends = named;

    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        // ⚠ `immediate()`: a test owns its own lifecycle and must not wait out
        // the production pre-stop delay. The delay itself is covered by
        // `drain_tests`, which asserts on the timing directly.
        server
            .serve_with_drain(
                async move {
                    let _ = rx.await;
                },
                gatecast_proxy::DrainOptions::immediate(),
            )
            .await;
    });
    (addr, tx)
}

/// A fresh connection every time — a pooled one would keep being served after
/// the listener stopped accepting and read as a failure to stop.
async fn reachable(addr: SocketAddr) -> bool {
    tokio::time::timeout(Duration::from_millis(500), tokio::net::TcpStream::connect(addr))
        .await
        .map(|result| result.is_ok())
        .unwrap_or(false)
}

#[tokio::test]
async fn the_listener_stops_when_told_to() {
    let (backend, _) = start_named("backend").await;
    let (proxy, stop) = start_stoppable(backend).await;

    assert!(reachable(proxy).await, "serving before stop");
    assert_eq!(get(proxy, "/served").await.0, StatusCode::OK);

    let _ = stop.send(());
    // Give the accept loop a moment to observe the signal and drop the socket.
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert!(!reachable(proxy).await, "⚠ the socket must be released");
}

#[tokio::test]
async fn a_BUSY_listener_still_observes_the_stop_signal() {
    // Stopping under load, which is when stopping matters.
    //
    // ⚠ This does NOT test `biased`, though it was written believing it did.
    // Mutation testing removed `biased` and this still passed, because
    // `tokio::select!` chooses randomly among ready branches rather than
    // starving one — a ready shutdown is taken within a few iterations either
    // way. The rationale in `serve_until` has been corrected; the test is kept
    // because "stops promptly under load" is worth pinning on its own.
    let (backend, _) = start_named("backend").await;
    let (proxy, stop) = start_stoppable(backend).await;

    // Keep the accept loop saturated while the signal arrives.
    let load = tokio::spawn(async move {
        for _ in 0..2_000 {
            let _ = tokio::net::TcpStream::connect(proxy).await;
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = stop.send(());

    // The listener must stop promptly rather than after the load subsides.
    let stopped = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if !reachable(proxy).await {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or(false);

    load.abort();
    assert!(stopped, "⚠ a busy listener ignored the stop signal");
}
