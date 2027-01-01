//! Route handlers written in Rust, with hooks, served end to end.
//!
//! ⚠ What this changes about the port. Until now a route declaring hooks was
//! REFUSED by the Rust pipeline (501) or DELEGATED to JavaScript, because hooks
//! were JavaScript by definition and calling one cost 11.5–26µs per crossing
//! (increment 17). A handler written in Rust has no crossing at all.
//!
//! That is what makes a consumer like the host application buildable three ways from one
//! source — Node addon, native x86_64, native aarch64 — rather than being a
//! JavaScript application the Rust pipeline can only partly serve.

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::route::ShouldHandle;
use gatecast_proxy::handler::{
    hook, start_server, Context, Flow, RouteHandler, ServerOptions,
};
use gatecast_proxy::Backend;
use http::{HeaderMap, HeaderValue, Request, StatusCode};
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

/// A backend that reports the headers it was sent.
async fn start_backend() -> (SocketAddr, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let counter = Arc::clone(&hits);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let counter = Arc::clone(&counter);
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        let stamped = req
                            .headers()
                            .get("x-added-by-hook")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("none")
                            .to_string();
                        Ok::<_, Infallible>(
                            http::Response::builder()
                                .header("x-saw", stamped)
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

// ── handlers ──────────────────────────────────────────────────────────

/// Declares no hooks: the fast path, never touched by hook machinery.
struct Plain;

#[async_trait::async_trait]
impl RouteHandler for Plain {
    fn name(&self) -> &str {
        "plain"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/plain")
    }
    fn backend(&self) -> Option<&str> {
        Some("primary")
    }
}

/// Rewrites a header on the way through — the commonest hook there is.
struct Stamping {
    calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl RouteHandler for Stamping {
    fn name(&self) -> &str {
        "stamping"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/stamped")
    }
    fn backend(&self) -> Option<&str> {
        Some("primary")
    }
    fn hook_mask(&self) -> u8 {
        hook::REQUEST
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        self.calls.fetch_add(1, Ordering::SeqCst);
        ctx.headers.insert("x-added-by-hook", HeaderValue::from_static("yes"));
        Flow::Next
    }
}

/// Answers without ever reaching a backend.
struct Answering;

#[async_trait::async_trait]
impl RouteHandler for Answering {
    fn name(&self) -> &str {
        "answering"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/answer")
    }
    fn hook_mask(&self) -> u8 {
        hook::REQUEST
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::Respond {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Bytes::from_static(b"answered in rust"),
        }
    }
}

/// Refuses. ⚠ Distinct from answering, so a refusal is countable.
struct Refusing;

#[async_trait::async_trait]
impl RouteHandler for Refusing {
    fn name(&self) -> &str {
        "refusing"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/refused")
    }
    fn backend(&self) -> Option<&str> {
        Some("primary")
    }
    fn hook_mask(&self) -> u8 {
        hook::REQUEST
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::reject(StatusCode::FORBIDDEN, "the hook said no")
    }
}

async fn start(backend: SocketAddr, calls: Arc<AtomicUsize>) -> SocketAddr {
    start_with(backend, calls, Vec::new()).await
}

async fn start_with(backend: SocketAddr, calls: Arc<AtomicUsize>, response_headers: Vec<(String, String)>) -> SocketAddr {
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener); // release it for the real server

    let mut backends = HashMap::new();
    backends.insert("primary".to_string(), Backend::http(backend.to_string()));

    let options = ServerOptions {
        port,
        handlers: vec![
            Arc::new(Plain),
            Arc::new(Stamping { calls }),
            Arc::new(Answering),
            Arc::new(Refusing),
        ],
        backends,
        default_backend: Backend::http(backend.to_string()),
        policy: None,
        delegate: None,
        control: None,
        oidc: None,
        internal_cidrs: Vec::new(),
        allowed_origins: Vec::new(),
        origin_required: false,
        surfaces: Vec::new(),
        pubsub: None,
        callback_base_url: None,
        internal_auth: Default::default(),
        paths: Default::default(),
        connection_headers: Vec::new(),
        response_headers,
        tls: None,
        mtls: Default::default(),
        signed: None,
        client_address: Default::default(),
        ip_list: None,
        limiter: None,
        connection_caps: None,
        session: None,
        browser_tools: false,
        replay_redis: None,
        webhooks: None,
        http3: None,
        strip_prefix: None,
        stun: None,
    };
    tokio::spawn(async move {
        let _ = start_server(options, std::future::pending::<()>()).await;
    });
    // The server binds inside the task; give it a moment.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    format!("127.0.0.1:{port}").parse().unwrap()
}

async fn get(proxy: SocketAddr, path: &str) -> (StatusCode, String, String) {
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
    let saw = response
        .headers()
        .get("x-saw")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, saw, String::from_utf8_lossy(&body).into_owned())
}

// ── the tests ─────────────────────────────────────────────────────────

#[tokio::test]
async fn a_RUST_hook_rewrites_the_request_with_no_boundary_crossing() {
    // ⚠ The point of the whole file. In JavaScript this hook would cost
    // 11.5-26µs to call from Rust; here it is a trait method.
    let (backend, _) = start_backend().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let proxy = start(backend, Arc::clone(&calls)).await;

    let (status, saw, _) = get(proxy, "/stamped").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(saw, "yes", "the backend saw the header the hook added");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_route_declaring_NO_hooks_is_untouched() {
    let (backend, hits) = start_backend().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let proxy = start(backend, Arc::clone(&calls)).await;

    let (status, saw, _) = get(proxy, "/plain").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(saw, "none", "no hook ran");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the other route's hook was not called");
}

#[tokio::test]
async fn a_hook_may_ANSWER_without_reaching_a_backend() {
    let (backend, hits) = start_backend().await;
    let proxy = start(backend, Arc::new(AtomicUsize::new(0))).await;

    let (status, _, body) = get(proxy, "/answer").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "answered in rust");
    assert_eq!(hits.load(Ordering::SeqCst), 0, "⚠ the backend was never reached");
}

#[tokio::test]
async fn a_hook_may_REFUSE_and_the_backend_is_never_reached() {
    let (backend, hits) = start_backend().await;
    let proxy = start(backend, Arc::new(AtomicUsize::new(0))).await;

    let (status, _, _) = get(proxy, "/refused").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn routes_are_derived_from_the_handlers_themselves() {
    // No second list to keep in step: the router is built from what the
    // handlers declare, so a handler added without a route entry is impossible.
    let handlers: Vec<Arc<dyn RouteHandler>> = vec![Arc::new(Plain), Arc::new(Answering)];
    let routes = gatecast_proxy::handler::routes_from(&handlers);
    assert_eq!(routes.len(), 2);
    assert_eq!(routes[0].name, "plain");
    assert_eq!(routes[0].backend.as_deref(), Some("primary"));
    assert_eq!(routes[1].name, "answering");
    assert_eq!(routes[1].backend, None, "a route may answer directly");
}

/// `response_headers` (TypeScript's `responseHeaders`): on EVERY answer — forwarded,
/// answered by a hook, refused by a hook, and unrouted — replacing a backend's own.
#[tokio::test]
async fn response_headers_are_set_on_EVERY_response() {
    let (backend, _) = start_backend().await;
    let proxy = start_with(
        backend,
        Arc::new(AtomicUsize::new(0)),
        vec![("x-build".into(), "release-3.1.0-60".into())],
    )
    .await;
    let client: Client<HttpConnector, Empty<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    for path in ["/plain", "/answer", "/refused", "/nowhere"] {
        let response = client
            .request(Request::builder().uri(format!("http://{proxy}{path}")).body(Empty::<Bytes>::new()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response.headers().get("x-build").map(|v| v.to_str().unwrap()),
            Some("release-3.1.0-60"),
            "{path} ({}) carries the header",
            response.status(),
        );
    }
}

#[tokio::test]
async fn an_invalid_response_header_is_refused_at_start() {
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let options = ServerOptions {
        port,
        handlers: vec![Arc::new(Plain)],
        backends: HashMap::new(),
        default_backend: Backend::http("127.0.0.1:1".to_string()),
        policy: None,
        delegate: None,
        control: None,
        oidc: None,
        internal_cidrs: Vec::new(),
        allowed_origins: Vec::new(),
        origin_required: false,
        surfaces: Vec::new(),
        pubsub: None,
        callback_base_url: None,
        internal_auth: Default::default(),
        paths: Default::default(),
        connection_headers: Vec::new(),
        response_headers: vec![("bad header".into(), "x".into())],
        tls: None,
        mtls: Default::default(),
        signed: None,
        client_address: Default::default(),
        ip_list: None,
        limiter: None,
        connection_caps: None,
        session: None,
        browser_tools: false,
        replay_redis: None,
        webhooks: None,
        http3: None,
        strip_prefix: None,
        stun: None,
    };
    let err = start_server(options, std::future::pending::<()>()).await.expect_err("refused");
    assert!(err.to_string().contains("bad header"), "{err}");
}
