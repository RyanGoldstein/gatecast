//! The Rust request path as a PIPELINE — what became possible once
//! `forward()` stopped being one function and started being an array.
//!
//! ⚠ Every case here was IMPOSSIBLE before: hooks got an empty body, their
//! method/path/backend changes were dropped, and `on_response` was declared
//! on the trait and never called. Each is now the same behaviour the
//! TypeScript stages have, from the same contract.
#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_core::route::ShouldHandle;
use gatecast_proxy::handler::{hook, start_server, Context, Flow, RouteHandler, ServerOptions};
use gatecast_proxy::Backend;
use http::{HeaderValue, Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

/// An echo backend: reports method, path and body, tagged with its NAME.
async fn start_backend(tag: &'static str) -> SocketAddr {
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| async move {
                    let method = req.method().to_string();
                    let path = req.uri().path_and_query().map(|p| p.as_str().to_string()).unwrap_or_default();
                    let body = req.into_body().collect().await.map(|b| b.to_bytes()).unwrap_or_default();
                    let text = format!("{tag} {method} {path} [{}]", String::from_utf8_lossy(&body));
                    Ok::<_, Infallible>(
                        http::Response::builder()
                            .header("x-backend", tag)
                            .body(Full::new(Bytes::from(text)))
                            .unwrap(),
                    )
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    addr
}

/// Reads the body, rewrites it, and rewrites method + path too.
struct Rewriting;
#[async_trait::async_trait]
impl RouteHandler for Rewriting {
    fn name(&self) -> &str { "rewriting" }
    fn should_handle(&self) -> ShouldHandle { ShouldHandle::path("/rewrite") }
    fn backend(&self) -> Option<&str> { Some("primary") }
    fn hook_mask(&self) -> u8 { hook::REQUEST }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let original = ctx.body().await.expect("body readable");
        ctx.set_body(Bytes::from(format!("rewritten:{}", String::from_utf8_lossy(&original))));
        ctx.method = Method::PUT;
        ctx.path = "/moved?by=hook".to_string();
        Flow::Next
    }
}

/// Picks the OTHER backend.
struct Redirecting;
#[async_trait::async_trait]
impl RouteHandler for Redirecting {
    fn name(&self) -> &str { "redirecting" }
    fn should_handle(&self) -> ShouldHandle { ShouldHandle::path("/redirect") }
    fn backend(&self) -> Option<&str> { Some("primary") }
    fn hook_mask(&self) -> u8 { hook::REQUEST }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        ctx.backend = Some("secondary".to_string());
        Flow::Next
    }
}

/// What a response hook saw: the status, and who produced it.
type Seen = Arc<Mutex<Vec<(u16, Option<String>)>>>;

/// Decorates the RESPONSE, and records what it saw.
struct Decorating {
    saw: Seen,
}
#[async_trait::async_trait]
impl RouteHandler for Decorating {
    fn name(&self) -> &str { "decorating" }
    fn should_handle(&self) -> ShouldHandle { ShouldHandle::path("/decorate") }
    fn backend(&self) -> Option<&str> { Some("primary") }
    fn hook_mask(&self) -> u8 { hook::RESPONSE }
    async fn on_response(&self, ctx: &mut Context) -> Flow {
        if let Some(response) = ctx.response.as_mut() {
            self.saw.lock().unwrap().push((response.status.as_u16(), ctx.responded_by.clone()));
            response.headers.insert("x-decorated", HeaderValue::from_static("yes"));
            response.status = StatusCode::ACCEPTED;
        }
        Flow::Next
    }
}

/// Answers directly AND declares a response hook — which must NOT run over its
/// own answer.
struct SelfAnswering {
    response_ran: Arc<Mutex<bool>>,
}
#[async_trait::async_trait]
impl RouteHandler for SelfAnswering {
    fn name(&self) -> &str { "self-answering" }
    fn should_handle(&self) -> ShouldHandle { ShouldHandle::path("/self") }
    fn hook_mask(&self) -> u8 { hook::REQUEST | hook::RESPONSE }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::Respond { status: StatusCode::NO_CONTENT, headers: http::HeaderMap::new(), body: Bytes::new() }
    }
    async fn on_response(&self, _ctx: &mut Context) -> Flow {
        *self.response_ran.lock().unwrap() = true;
        Flow::Next
    }
}

struct Fixture {
    proxy: SocketAddr,
    decorated: Seen,
    self_response_ran: Arc<Mutex<bool>>,
}

async fn start() -> Fixture {
    let primary = start_backend("primary").await;
    let secondary = start_backend("secondary").await;
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut backends = HashMap::new();
    backends.insert("primary".to_string(), Backend::http(primary.to_string()));
    backends.insert("secondary".to_string(), Backend::http(secondary.to_string()));
    let decorated: Seen = Arc::new(Mutex::new(Vec::new()));
    let self_response_ran = Arc::new(Mutex::new(false));
    let options = ServerOptions {
        port,
        handlers: vec![
            Arc::new(Rewriting),
            Arc::new(Redirecting),
            Arc::new(Decorating { saw: Arc::clone(&decorated) }),
            Arc::new(SelfAnswering { response_ran: Arc::clone(&self_response_ran) }),
        ],
        backends,
        default_backend: Backend::http(primary.to_string()),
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
        response_headers: Vec::new(),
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
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    Fixture { proxy: format!("127.0.0.1:{port}").parse().unwrap(), decorated, self_response_ran }
}

async fn send(proxy: SocketAddr, method: &str, path: &str, body: &str) -> (StatusCode, http::HeaderMap, String) {
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let response = client
        .request(
            Request::builder()
                .method(method)
                .uri(format!("http://{proxy}{path}"))
                .body(Full::new(Bytes::from(body.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let text = response.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8_lossy(&text).into_owned())
}

#[tokio::test]
async fn a_hook_can_READ_and_REPLACE_the_body_and_rewrite_method_and_path() {
    // Before the pipeline the hook's context had no body source (it read
    // empty) and only its header changes were applied.
    let f = start().await;
    let (status, _, text) = send(f.proxy, "POST", "/rewrite", "original").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(text, "primary PUT /moved?by=hook [rewritten:original]");
}

#[tokio::test]
async fn a_hook_that_picks_ANOTHER_backend_is_honoured() {
    let f = start().await;
    let (_, headers, text) = send(f.proxy, "GET", "/redirect", "").await;
    assert_eq!(headers.get("x-backend").and_then(|v| v.to_str().ok()), Some("secondary"));
    assert!(text.starts_with("secondary GET /redirect"), "{text}");
}

#[tokio::test]
async fn a_RESPONSE_hook_runs_over_the_backend_answer_with_provenance_and_may_change_it() {
    let f = start().await;
    let (status, headers, _) = send(f.proxy, "GET", "/decorate", "").await;
    assert_eq!(status, StatusCode::ACCEPTED, "the hook's status change must reach the client");
    assert_eq!(headers.get("x-decorated").and_then(|v| v.to_str().ok()), Some("yes"));
    assert_eq!(*f.decorated.lock().unwrap(), vec![(200, Some("forward".to_string()))]);
}

#[tokio::test]
async fn a_response_hook_does_NOT_run_over_the_answer_its_own_request_hook_gave() {
    let f = start().await;
    let (status, _, _) = send(f.proxy, "GET", "/self", "").await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(!*f.self_response_ran.lock().unwrap(), "on_response ran over the hook's own respond");
}

/// Reads the response body and REWRITES it.
struct Rewrapping;
#[async_trait::async_trait]
impl RouteHandler for Rewrapping {
    fn name(&self) -> &str { "rewrapping" }
    fn should_handle(&self) -> ShouldHandle { ShouldHandle::path("/rewrap") }
    fn backend(&self) -> Option<&str> { Some("primary") }
    fn hook_mask(&self) -> u8 { hook::RESPONSE }
    async fn on_response(&self, ctx: &mut Context) -> Flow {
        let original = ctx.response_body().await.expect("response readable");
        if let Some(response) = ctx.response.as_mut() {
            response.body = Some(Bytes::from(format!("wrapped<{}>", String::from_utf8_lossy(&original))));
            response.headers.remove(http::header::CONTENT_LENGTH);
        }
        Flow::Next
    }
}

async fn start_with_rewrapping() -> SocketAddr {
    let primary = start_backend("primary").await;
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut backends = HashMap::new();
    backends.insert("primary".to_string(), Backend::http(primary.to_string()));
    let options = ServerOptions {
        port,
        handlers: vec![Arc::new(Rewrapping)],
        backends,
        default_backend: Backend::http(primary.to_string()),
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
        response_headers: Vec::new(),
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
    tokio::spawn(async move { let _ = start_server(options, std::future::pending::<()>()).await; });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    format!("127.0.0.1:{port}").parse().unwrap()
}

#[tokio::test]
async fn a_response_hook_can_READ_the_body_and_REPLACE_it() {
    // The response side's lazy body — `ResponseParts.body` was `None` while
    // upstream streamed, and a Rust hook had no way to ask for it.
    let proxy = start_with_rewrapping().await;
    let (status, _, text) = send(proxy, "GET", "/rewrap", "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(text, "wrapped<primary GET /rewrap []>");
}
