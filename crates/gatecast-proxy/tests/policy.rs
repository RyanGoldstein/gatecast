//! Policy actually applied to real traffic: client → Rust proxy → backend.
//!
//! `gatecast-core` tests the DECISION; this tests that the decision is honoured on a
//! live socket, before anything reaches an upstream. The two are different
//! failures — a correct pipeline that nothing calls is worth nothing, and that
//! is exactly the shape of bug integration tests exist to catch.
//!
//! ## The property that matters most
//!
//! **The Rust pipeline refuses whatever it cannot fully enforce.** It has no
//! credential verifier, no control endpoints and no consumer hooks yet, so a
//! route requiring authentication, a control path, and a JavaScript route must
//! all be REFUSED rather than forwarded. "We could not check" and "it checked
//! out" must never produce the same response.

#![allow(non_snake_case)] // test names use caps for emphasis

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

/// Counts what actually reached it, so a test can assert on NOT being called.
///
/// PER BACKEND, not a global. A `static` counter was the first version and it
/// failed only when the suite ran in parallel — cargo runs tests on separate
/// threads, so two tests sharing one counter make `before + 1` a race. The tests
/// passed individually and failed together, which is the most misleading way for
/// a harness to be wrong.
type Reached = Arc<AtomicUsize>;

async fn start_backend() -> (SocketAddr, Reached) {
    let reached: Reached = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let counter = Arc::clone(&reached);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |_req: Request<Incoming>| {
                    let counter = Arc::clone(&counter);
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new()))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (addr, reached)
}

async fn start_proxy(policy: PolicySet, backend_addr: SocketAddr) -> SocketAddr {
    let mut config = ProxyConfig::new(Backend::http(backend_addr.to_string()));
    config.policy = Some(Arc::new(policy));
    let mut named = HashMap::new();
    named.insert("primary".to_string(), Backend::http(backend_addr.to_string()));
    config.backends = named;

    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

async fn get(proxy: SocketAddr, path: &str) -> StatusCode {
    let client: Client<HttpConnector, Empty<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = Request::builder()
        .uri(format!("http://{proxy}{path}"))
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = client.request(req).await.unwrap();
    let status = response.status();
    let _ = response.into_body().collect().await;
    status
}

fn policy_with(routes: Vec<Route>, filter: PathFilter, auth: AuthPathPolicy) -> PolicySet {
    PolicySet {
        filter,
        auth_paths: auth,
        router: Router::new(routes),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["callback".into(), "publish".into()])],
        default_method: Some("oidc".into()),
    }
}

/// `auth: false`, said explicitly: with a default method (`oidc` here), a route
/// naming none would require it, as in TypeScript.
fn open_route() -> Route {
    let mut route = Route::new("open", ShouldHandle::path("/"));
    route.backend = Some("primary".into());
    route.auth = Some(gatecast_core::auth::AuthSelector::none());
    route
}

#[tokio::test]
async fn an_allowed_request_reaches_the_backend() {
    let (backend_addr, reached) = start_backend().await;
    let proxy = start_proxy(
        policy_with(vec![open_route()], PathFilter::default(), AuthPathPolicy::default()),
        backend_addr,
    )
    .await;

    let before = reached.load(Ordering::SeqCst);
    assert_eq!(get(proxy, "/anything").await, StatusCode::OK);
    assert_eq!(reached.load(Ordering::SeqCst), before + 1, "backend was reached");
}

#[tokio::test]
async fn a_denied_path_never_reaches_the_backend() {
    // The kill switch, on a real socket: not merely answered 404, but the
    // upstream never touched. A filter that answered correctly AFTER forwarding
    // would still have leaked the request.
    let (backend_addr, reached) = start_backend().await;
    let proxy = start_proxy(
        policy_with(
            vec![open_route()],
            PathFilter::new(&[], &["/admin"], 404),
            AuthPathPolicy::default(),
        ),
        backend_addr,
    )
    .await;

    let before = reached.load(Ordering::SeqCst);
    assert_eq!(get(proxy, "/admin").await, StatusCode::NOT_FOUND);
    assert_eq!(reached.load(Ordering::SeqCst), before, "backend was NOT reached");
}

#[tokio::test]
async fn the_configured_refusal_status_reaches_the_client() {
    let (backend_addr, _reached) = start_backend().await;
    let proxy = start_proxy(
        policy_with(
            vec![open_route()],
            PathFilter::new(&[], &["/admin"], 403),
            AuthPathPolicy::default(),
        ),
        backend_addr,
    )
    .await;

    assert_eq!(get(proxy, "/admin").await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn an_unrouted_request_is_404_not_502() {
    // 2.x answered 502 here, blaming a healthy upstream for a request that
    // simply had no route.
    let (backend_addr, reached) = start_backend().await;
    let proxy = start_proxy(
        policy_with(
            vec![Route::new("api", ShouldHandle::path("/api"))],
            PathFilter::default(),
            AuthPathPolicy::default(),
        ),
        backend_addr,
    )
    .await;

    let before = reached.load(Ordering::SeqCst);
    assert_eq!(get(proxy, "/elsewhere").await, StatusCode::NOT_FOUND);
    assert_eq!(reached.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn a_route_REQUIRING_AUTH_is_refused_rather_than_served() {
    // ⚠ The property this whole increment turns on. There is no credential
    // verifier in the Rust pipeline, so a route demanding authentication must
    // not be forwarded — serving it would mean serving it UNAUTHENTICATED while
    // the configuration says otherwise.
    let (backend_addr, reached) = start_backend().await;
    let mut protected = Route::new("protected", ShouldHandle::path("/"));
    protected.auth = Some(gatecast_core::auth::AuthSelector::required("oidc"));
    protected.backend = Some("primary".into());

    let proxy = start_proxy(
        policy_with(vec![protected], PathFilter::default(), AuthPathPolicy::default()),
        backend_addr,
    )
    .await;

    let before = reached.load(Ordering::SeqCst);
    assert_eq!(get(proxy, "/anything").await, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(reached.load(Ordering::SeqCst), before, "backend was NOT reached");
}

#[tokio::test]
async fn a_path_that_AUTH_PATHS_protects_is_refused_too() {
    // The same property reached the other way: the route declares nothing, and
    // configuration is what demands authentication.
    let (backend_addr, reached) = start_backend().await;
    let proxy = start_proxy(
        policy_with(
            vec![open_route()],
            PathFilter::default(),
            AuthPathPolicy::new(&["/admin"], &[]),
        ),
        backend_addr,
    )
    .await;

    let before = reached.load(Ordering::SeqCst);
    assert_eq!(get(proxy, "/admin").await, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(reached.load(Ordering::SeqCst), before);
    // …and an unprotected path on the same route still works.
    assert_eq!(get(proxy, "/public").await, StatusCode::OK);
}

#[tokio::test]
async fn a_js_only_route_is_refused_not_forwarded() {
    // Forwarding it would run the proxy WITHOUT the hooks the route exists for.
    let (backend_addr, reached) = start_backend().await;
    let mut js = Route::new("hooked", ShouldHandle::path("/"));
    js.js_only = true;
    js.backend = Some("primary".into());

    let proxy = start_proxy(
        policy_with(vec![js], PathFilter::default(), AuthPathPolicy::default()),
        backend_addr,
    )
    .await;

    let before = reached.load(Ordering::SeqCst);
    assert_eq!(get(proxy, "/anything").await, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(reached.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn a_control_endpoint_is_refused_not_forwarded() {
    // Forwarding `/_proxy/callback` to a backend would be worse than a 404: the
    // backend would see a path it does not serve, and nothing would have
    // verified the signature the endpoint exists to check.
    let (backend_addr, reached) = start_backend().await;
    let proxy = start_proxy(
        policy_with(vec![open_route()], PathFilter::default(), AuthPathPolicy::default()),
        backend_addr,
    )
    .await;

    let before = reached.load(Ordering::SeqCst);
    assert_eq!(get(proxy, "/_proxy/callback/c1/sig").await, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(reached.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn a_scoped_deny_applies_only_to_its_own_route() {
    let (backend_addr, _reached) = start_backend().await;
    let proxy = start_proxy(
        policy_with(
            vec![open_route()],
            PathFilter::new(&[], &["other:/v1/write"], 404),
            AuthPathPolicy::default(),
        ),
        backend_addr,
    )
    .await;

    // The rule names `other`; this route is `open`, so it is unaffected.
    assert_eq!(get(proxy, "/v1/write").await, StatusCode::OK);
}

#[tokio::test]
async fn no_policy_at_all_forwards_everything() {
    // The original single-backend behaviour has to survive: `policy: None` means
    // "decide nothing", which is what the HTTP/3 tests rely on.
    let (backend_addr, reached) = start_backend().await;
    let config = ProxyConfig::new(Backend::http(backend_addr.to_string()));
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let proxy = server.local_addr();
    tokio::spawn(server.serve());

    let before = reached.load(Ordering::SeqCst);
    assert_eq!(get(proxy, "/_proxy/callback/x/y").await, StatusCode::OK);
    assert_eq!(reached.load(Ordering::SeqCst), before + 1);
}


// ── Provenance for connectionless publish ─────────────────────────────

/// A proxy whose control endpoints are live, with the given provenance config.
async fn start_with_control(
    backend_addr: SocketAddr,
    internal_cidrs: Vec<String>,
    surface_trusted: bool,
) -> SocketAddr {
    let mut policy = policy_with(
        vec![open_route()],
        PathFilter::default(),
        AuthPathPolicy::default(),
    );
    // Trust is the SURFACE's: a control endpoint answers as the surface
    // hosting it.
    policy.surfaces = vec![gatecast_core::surfaces::ResolvedSurface {
        trusted: surface_trusted,
        ..gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["client".into(), "callback".into(), "publish".into()])
    }];

    let mut config = ProxyConfig::new(Backend::http(backend_addr.to_string()));
    config.policy = Some(Arc::new(policy));
    config.control = Some(Arc::new(ControlPlane::new(*b"test-secret", "/_proxy")));
    config.internal_cidrs = internal_cidrs;

    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

/// A publish with a minimal JSON body: an empty one is 400 (`Invalid JSON`), as
/// TypeScript's publish endpoint answers, and these tests are about provenance.
async fn post(proxy: SocketAddr, path: &str, headers: &[(&str, &str)]) -> StatusCode {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let mut builder = Request::builder().method("POST").uri(format!("http://{proxy}{path}"));
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = client.request(builder.body(Full::new(Bytes::from_static(b"{}"))).unwrap()).await.unwrap();
    let status = response.status();
    let _ = response.into_body().collect().await;
    status
}

#[tokio::test]
async fn a_connectionless_publish_is_REFUSED_without_provenance() {
    // ⚠ The 2.x hole. Nothing configured as internal, so nobody to attribute to.
    let (backend_addr, _reached) = start_backend().await;
    let proxy = start_with_control(backend_addr, vec![], false).await;
    assert_eq!(post(proxy, "/_proxy/publish/room", &[]).await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_connectionless_publish_is_ACCEPTED_from_a_configured_network() {
    // The test client connects over loopback, so 127.0.0.0/8 is the range that
    // makes it internal.
    let (backend_addr, _reached) = start_backend().await;
    let proxy = start_with_control(backend_addr, vec!["127.0.0.0/8".into()], false).await;
    assert_eq!(post(proxy, "/_proxy/publish/room", &[]).await, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn a_TRUSTED_SURFACE_grants_provenance_without_any_range() {
    let (backend_addr, _reached) = start_backend().await;
    let proxy = start_with_control(backend_addr, vec![], true).await;
    assert_eq!(post(proxy, "/_proxy/publish/room", &[]).await, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn a_FORGED_FORWARDED_HEADER_does_not_grant_provenance() {
    // ⚠ The property the whole plumbing exists for. `X-Forwarded-For` is
    // client-supplied unless something strips it, and an internal caller may
    // assert any identity — so reading it here would let anyone on the internet
    // publish as a backend. Provenance comes from the socket.
    let (backend_addr, _reached) = start_backend().await;
    let proxy = start_with_control(backend_addr, vec!["10.0.0.0/8".into()], false).await;

    for header in [
        ("x-forwarded-for", "10.1.2.3"),
        ("x-real-ip", "10.1.2.3"),
        ("forwarded", "for=10.1.2.3"),
    ] {
        assert_eq!(
            post(proxy, "/_proxy/publish/room", &[header]).await,
            StatusCode::FORBIDDEN,
            "{} must not grant provenance",
            header.0
        );
    }
}

#[tokio::test]
async fn a_range_that_does_not_cover_the_peer_grants_nothing() {
    // The client is on loopback; 10/8 does not contain it.
    let (backend_addr, _reached) = start_backend().await;
    let proxy = start_with_control(backend_addr, vec!["10.0.0.0/8".into()], false).await;
    assert_eq!(post(proxy, "/_proxy/publish/room", &[]).await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn nothing_is_trusted_by_DEFAULT() {
    // ⚠ Added after mutation testing: flipping `surface_trusted` to true in
    // `ProxyConfig::new` passed all 15 tests, because every one of them sets the
    // field explicitly. A default a test never reads is untested no matter how
    // thorough the rest looks — the third time this exact shape has bitten in
    // this port.
    //
    // Default-deny has to be asserted on the DEFAULT, not on a value the test
    // supplied.
    let config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    assert!(!config.surface_trusted, "a surface is trusted only because a deployment said so");
    assert!(
        !gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec![]).trusted,
        "nor is the default control surface"
    );
    assert!(config.internal_cidrs.is_empty(), "no network is internal until configured");
    assert!(config.policy.is_none(), "no policy until one is given");
    assert!(config.control.is_none(), "no control plane until one is given");
}

#[tokio::test]
async fn a_default_config_refuses_a_connectionless_publish() {
    // The same property end to end: a proxy built from defaults, with control
    // endpoints live, still has nobody to attribute a publish to.
    let (backend_addr, _reached) = start_backend().await;
    let mut policy = policy_with(
        vec![open_route()],
        PathFilter::default(),
        AuthPathPolicy::default(),
    );
    policy.surfaces = vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["publish".into()])];

    // Everything else left at its default on purpose.
    let mut config = ProxyConfig::new(Backend::http(backend_addr.to_string()));
    config.policy = Some(Arc::new(policy));
    config.control = Some(Arc::new(ControlPlane::new(*b"secret", "/_proxy")));

    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let proxy = server.local_addr();
    tokio::spawn(server.serve());

    assert_eq!(post(proxy, "/_proxy/publish/room", &[]).await, StatusCode::FORBIDDEN);
}
