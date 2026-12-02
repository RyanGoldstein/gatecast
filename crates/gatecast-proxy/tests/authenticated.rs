//! A route that REQUIRES a credential, served end to end.
//!
//! Until now the Rust pipeline answered 501 for these: it had no verifier, and
//! serving a route unauthenticated because it could not check was never an
//! option. This is the increment where that stops — so these tests are less
//! about the happy path than about the three ways it must still refuse.
//!
//! ⚠ The distinction the whole design turns on: **401 and 503 are different
//! facts.** "Your credential failed" and "we could not check your credential"
//! must never be the same response, because the second one is our outage and
//! the first one sends a user to reset a password that was fine.

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::auth::AuthSelector;
use gatecast_core::jwks::CachePolicy;
use gatecast_core::oidc::OidcPolicy;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::auth::OidcSettings;
use gatecast_proxy::jwks::JwksCache;
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

/// Fixtures minted by `jose`, shared with the gatecast-core suite.
const FIXTURES: &str = include_str!("../../gatecast-core/tests/fixtures/oidc.json");

fn fixtures() -> serde_json::Value {
    serde_json::from_str(FIXTURES).unwrap()
}

fn token(name: &str) -> String {
    fixtures()["tokens"][name].as_str().unwrap().to_string()
}

fn now() -> u64 {
    fixtures()["now"].as_u64().unwrap()
}

/// What the backend saw, so a test can assert on the principal it was told.
type Seen = Arc<std::sync::Mutex<Vec<Option<String>>>>;

async fn start_backend() -> (SocketAddr, Seen) {
    let seen: Seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let recorder = Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let recorder = Arc::clone(&recorder);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let recorder = Arc::clone(&recorder);
                    async move {
                        let principal = req
                            .headers()
                            .get(gatecast_proxy::auth::PRINCIPAL_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        recorder.lock().unwrap().push(principal);
                        Ok::<_, Infallible>(http::Response::new(Empty::<Bytes>::new()))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (addr, seen)
}

/// A JWKS endpoint on loopback, so plain http is permitted.
async fn start_jwks(body: String) -> (String, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let counter = Arc::clone(&hits);
    let body = Arc::new(body);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let (counter, body) = (Arc::clone(&counter), Arc::clone(&body));
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |_req| {
                    let (counter, body) = (Arc::clone(&counter), Arc::clone(&body));
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, Infallible>(http::Response::new(http_body_util::Full::new(
                            Bytes::from(body.as_str().to_string()),
                        )))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (format!("http://127.0.0.1:{}/jwks", addr.port()), hits)
}

fn jwks_body() -> String {
    let f = fixtures();
    serde_json::json!({ "keys": [f["rs256Jwk"].clone(), f["es256Jwk"].clone()] }).to_string()
}

async fn start_proxy(jwks_uri: String, backend: SocketAddr, policy: OidcPolicy) -> SocketAddr {
    start_proxy_auth(jwks_uri, backend, policy, AuthSelector::required("oidc")).await
}

/// A route authenticated by any selector form — several methods, optional.
async fn start_proxy_auth(
    jwks_uri: String,
    backend: SocketAddr,
    policy: OidcPolicy,
    selector: AuthSelector,
) -> SocketAddr {
    let mut route = Route::new("secure", ShouldHandle::path("/"));
    route.backend = Some("primary".into());
    route.auth = Some(selector);

    let set = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: Some("oidc".into()),
    };

    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(set));
    let mut named = HashMap::new();
    named.insert("primary".to_string(), Backend::http(backend.to_string()));
    config.backends = named;

    let mut settings = OidcSettings::new(jwks_uri);
    settings.policy = policy;
    config.oidc = Some(settings);
    config.jwks = Arc::new(JwksCache::new(CachePolicy::default()));

    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

async fn get(proxy: SocketAddr, headers: &[(&str, &str)]) -> StatusCode {
    let client: Client<HttpConnector, Empty<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let mut builder = Request::builder().uri(format!("http://{proxy}/v1/thing"));
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = client
        .request(builder.body(Empty::<Bytes>::new()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let _ = response.into_body().collect().await;
    status
}

fn bearer(name: &str) -> String {
    format!("Bearer {}", token(name))
}

/// The fixtures' clock is fixed, so a policy generous enough to accept them.
fn lenient() -> OidcPolicy {
    let skew = now_diff();
    OidcPolicy {
        leeway_secs: skew + 3600,
        ..OidcPolicy::default()
    }
}

/// How far the fixtures' instant is from the wall clock.
fn now_diff() -> u64 {
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    wall.abs_diff(now())
}

// ── the route is finally SERVED ───────────────────────────────────────

#[tokio::test]
async fn a_VALID_token_reaches_the_backend_with_its_principal() {
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    let proxy = start_proxy(jwks_uri, backend_addr, lenient()).await;

    assert_eq!(
        get(proxy, &[("authorization", &bearer("valid"))]).await,
        StatusCode::OK
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[Some("user-42".to_string())],
        "the backend is told WHO, by the proxy, not by the caller"
    );
}

// ── ⚠ and still refuses ───────────────────────────────────────────────

#[tokio::test]
async fn NO_credential_is_401_and_the_backend_is_never_reached() {
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    let proxy = start_proxy(jwks_uri, backend_addr, lenient()).await;

    assert_eq!(get(proxy, &[]).await, StatusCode::UNAUTHORIZED);
    assert!(
        seen.lock().unwrap().is_empty(),
        "nothing reached the backend"
    );
}

#[tokio::test]
async fn a_FORGED_token_is_401_and_the_backend_is_never_reached() {
    // ⚠ Algorithm confusion: signed HS256 with the RSA public key as the secret.
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    let proxy = start_proxy(jwks_uri, backend_addr, lenient()).await;

    for forged in ["alg_confusion_hs256", "alg_none", "tampered_payload"] {
        assert_eq!(
            get(proxy, &[("authorization", &bearer(forged))]).await,
            StatusCode::UNAUTHORIZED,
            "{forged}"
        );
    }
    assert!(
        seen.lock().unwrap().is_empty(),
        "no forgery reached the backend"
    );
}

#[tokio::test]
async fn an_EXPIRED_token_is_401() {
    let (backend_addr, _) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    // Strict: the fixture's `expired` token is outside any honest leeway.
    let proxy = start_proxy(jwks_uri, backend_addr, OidcPolicy::default()).await;

    assert_eq!(
        get(proxy, &[("authorization", &bearer("expired"))]).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn an_UNREACHABLE_key_supply_is_503_NOT_401() {
    // ⚠ The distinction the design turns on. A caller told "your credential is
    // bad" when nothing was checked goes and resets a password that was fine,
    // and the outage hides inside what looks like a wave of failed logins.
    let (backend_addr, seen) = start_backend().await;
    let proxy = start_proxy("https://idp.invalid./jwks".into(), backend_addr, lenient()).await;

    assert_eq!(
        get(proxy, &[("authorization", &bearer("valid"))]).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(
        seen.lock().unwrap().is_empty(),
        "and still nothing is forwarded"
    );
}

#[tokio::test]
async fn an_INSECURE_jwks_uri_is_503_rather_than_silently_trusted() {
    let (backend_addr, _) = start_backend().await;
    let proxy = start_proxy(
        "http://idp.example.com/jwks".into(),
        backend_addr,
        lenient(),
    )
    .await;

    assert_eq!(
        get(proxy, &[("authorization", &bearer("valid"))]).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

// ── ⚠ the principal header ────────────────────────────────────────────

/// A proxy whose route requires NO authentication.
///
/// ⚠ This is the case the strip actually protects, and the one the first
/// version of the test below missed entirely.
async fn start_open_proxy(backend: SocketAddr) -> SocketAddr {
    let mut route = Route::new("open", ShouldHandle::path("/"));
    route.backend = Some("primary".into());
    route.auth = None;

    let set = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    };

    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(set));
    let mut named = HashMap::new();
    named.insert("primary".to_string(), Backend::http(backend.to_string()));
    config.backends = named;

    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

#[tokio::test]
async fn a_principal_header_is_stripped_on_an_UNAUTHENTICATED_route() {
    // ⚠ Found by mutation. The test below sends the forged header alongside a
    // VALID token — but `HeaderMap::insert` REPLACES, so the verified principal
    // overwrites the client's either way, and that test passes with the strip
    // deleted. The hole the strip actually closes is here: on a route that
    // authenticates nothing, no principal is ever inserted, so a client-supplied
    // header sails straight through to a backend that trusts it.
    //
    // This is why the strip is unconditional rather than part of the
    // authenticated branch — and the comment saying so was, until now, a claim
    // no test checked.
    let (backend_addr, seen) = start_backend().await;
    let proxy = start_open_proxy(backend_addr).await;

    assert_eq!(
        get(
            proxy,
            &[(gatecast_proxy::auth::PRINCIPAL_HEADER, "administrator")]
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[None],
        "an unauthenticated route must not let a caller name itself"
    );
}

#[tokio::test]
async fn a_client_supplied_principal_header_is_STRIPPED() {
    // ⚠ The backend trusts this header. A client able to send its own would be
    // choosing its identity — the whole authentication step made pointless by
    // one header the proxy forgot to remove.
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    let proxy = start_proxy(jwks_uri, backend_addr, lenient()).await;

    assert_eq!(
        get(
            proxy,
            &[
                ("authorization", &bearer("valid")),
                (gatecast_proxy::auth::PRINCIPAL_HEADER, "administrator"),
            ]
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[Some("user-42".to_string())],
        "the proxy's finding wins over the caller's claim"
    );
}

// ── the key supply is shared ──────────────────────────────────────────

#[tokio::test]
async fn many_authenticated_requests_fetch_the_JWKS_ONCE() {
    let (backend_addr, _) = start_backend().await;
    let (jwks_uri, hits) = start_jwks(jwks_body()).await;
    let proxy = start_proxy(jwks_uri, backend_addr, lenient()).await;

    for _ in 0..20 {
        assert_eq!(
            get(proxy, &[("authorization", &bearer("valid"))]).await,
            StatusCode::OK
        );
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1, "20 requests, one key fetch");
}

/// A route authenticated by PROVENANCE (`auth: internal`).
async fn start_internal_proxy(backend: SocketAddr, cidrs: &[&str]) -> SocketAddr {
    start_internal_proxy_with(
        backend,
        cidrs,
        gatecast_proxy::auth::InternalAuthConfig::default(),
    )
    .await
}

async fn start_internal_proxy_with(
    backend: SocketAddr,
    cidrs: &[&str],
    internal: gatecast_proxy::auth::InternalAuthConfig,
) -> SocketAddr {
    let mut route = Route::new("svc", ShouldHandle::path("/"));
    route.auth = Some(gatecast_core::auth::AuthSelector::required("internal"));
    let set = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    };
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(set));
    config.internal_cidrs =
        gatecast_core::net::expand_rules(&cidrs.iter().map(|c| c.to_string()).collect::<Vec<_>>());
    config.internal_auth = internal;
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

#[tokio::test]
async fn an_INTERNAL_route_admits_by_peer_network_and_never_by_header_alone() {
    let (backend_addr, seen) = start_backend().await;
    let outside = start_internal_proxy(backend_addr, &[]).await;
    assert_eq!(
        get(outside, &[("x-internal-principal", "alice")]).await,
        StatusCode::UNAUTHORIZED
    );
    assert!(
        seen.lock().unwrap().is_empty(),
        "nothing reached the backend"
    );

    let inside = start_internal_proxy(backend_addr, &["private"]).await;
    assert_eq!(
        get(inside, &[("x-internal-principal", "alice")]).await,
        StatusCode::OK
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[Some("alice".to_string())]
    );
}

#[tokio::test]
async fn the_INTERNAL_principal_header_name_is_configuration() {
    let (backend_addr, seen) = start_backend().await;
    let internal = gatecast_proxy::auth::InternalAuthConfig {
        principal_header: Some("x-acting-for".into()),
        claims_header: None,
    };
    let proxy = start_internal_proxy_with(backend_addr, &["private"], internal).await;
    // The default name is no longer read: the caller acts as the service itself.
    assert_eq!(
        get(proxy, &[("x-internal-principal", "mallory")]).await,
        StatusCode::OK
    );
    // The configured one is.
    assert_eq!(
        get(proxy, &[("x-acting-for", "alice")]).await,
        StatusCode::OK
    );
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].as_deref(), Some("internal:main"));
    assert_eq!(seen[1].as_deref(), Some("alice"));
}

/// ⚠ An SSE client's MESSAGE passes the route's auth itself — TypeScript's
/// `authorize(req, route, 'message')`. Knowing a connection id (the
/// elasticsearch transport stores them in a shared index) is not being it.
#[tokio::test]
async fn a_MESSAGE_without_the_routes_credential_is_refused_with_403() {
    let (jwks_uri, _hits) = start_jwks(jwks_body()).await;
    let mut route = Route::new("live", ShouldHandle::path("/live"));
    route.messaging = true;
    route.auth = Some(gatecast_core::auth::AuthSelector::required("oidc"));
    let set = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["message".into()])],
        default_method: Some("oidc".into()),
    };
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(set));
    config.control = Some(Arc::new(gatecast_proxy::control::ControlPlane::new(gatecast_core::messaging::random_secret(), "/_proxy")));
    let mut settings = OidcSettings::new(jwks_uri);
    settings.policy = lenient();
    config.oidc = Some(settings);
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let proxy = server.local_addr();
    tokio::spawn(server.serve());

    let client: Client<HttpConnector, http_body_util::Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let open = Request::builder()
        .uri(format!("http://{proxy}/live"))
        .header("accept", "text/event-stream")
        .header("authorization", bearer("valid"))
        .body(http_body_util::Full::new(Bytes::new()))
        .unwrap();
    let mut stream = client.request(open).await.unwrap().into_body();
    let first = stream.frame().await.unwrap().unwrap().into_data().unwrap();
    let details: serde_json::Value = serde_json::from_str(String::from_utf8_lossy(&first).trim().trim_start_matches("data: ")).unwrap();
    let message_url = details["messageUrl"].as_str().unwrap().to_string();

    let post = |auth: Option<String>| {
        let mut b = Request::builder().method("POST").uri(&message_url);
        if let Some(a) = auth {
            b = b.header("authorization", a);
        }
        b.body(http_body_util::Full::new(Bytes::from(r#"{"topic":"t","action":"subscribe"}"#))).unwrap()
    };
    assert_eq!(client.request(post(None)).await.unwrap().status(), StatusCode::FORBIDDEN);
    assert_eq!(client.request(post(Some(bearer("valid")))).await.unwrap().status(), StatusCode::OK);
}

// ── OPTIONAL authentication on a route (`{ methods, required: false }`) ──
//
// TypeScript's "verify if offered, admit either way": an offered credential is
// verified and its principal forwarded; nothing verified — absent, forged, or
// a key supply that cannot be reached — admits the caller ANONYMOUSLY, never
// with a principal it did not prove. Until 0.1.x the Rust HTTP path only ran
// required selectors, so an optional route never forwarded a principal at all.

fn optional_oidc() -> AuthSelector {
    AuthSelector::optional(&["oidc"])
}

#[tokio::test]
async fn OPTIONAL_a_valid_token_is_verified_and_its_principal_forwarded() {
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    let proxy = start_proxy_auth(jwks_uri, backend_addr, lenient(), optional_oidc()).await;
    assert_eq!(get(proxy, &[("authorization", &bearer("valid"))]).await, StatusCode::OK);
    assert_eq!(seen.lock().unwrap().as_slice(), &[Some("user-42".to_string())]);
}

#[tokio::test]
async fn OPTIONAL_no_credential_is_admitted_with_NO_principal() {
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    let proxy = start_proxy_auth(jwks_uri, backend_addr, lenient(), optional_oidc()).await;
    assert_eq!(get(proxy, &[]).await, StatusCode::OK);
    assert_eq!(seen.lock().unwrap().as_slice(), &[None]);
}

#[tokio::test]
async fn OPTIONAL_a_FORGED_token_is_admitted_anonymously_never_as_its_claim() {
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    let proxy = start_proxy_auth(jwks_uri, backend_addr, lenient(), optional_oidc()).await;
    assert_eq!(
        get(proxy, &[("authorization", &bearer("tampered_payload"))]).await,
        StatusCode::OK
    );
    assert_eq!(seen.lock().unwrap().as_slice(), &[None], "\"escalated\" must never reach the backend");
}

#[tokio::test]
async fn OPTIONAL_a_caller_supplied_principal_header_is_STRIPPED() {
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    let proxy = start_proxy_auth(jwks_uri, backend_addr, lenient(), optional_oidc()).await;
    assert_eq!(
        get(proxy, &[(gatecast_proxy::auth::PRINCIPAL_HEADER, "admin")]).await,
        StatusCode::OK
    );
    assert_eq!(seen.lock().unwrap().as_slice(), &[None]);
}

#[tokio::test]
async fn OPTIONAL_an_unreachable_key_supply_admits_anonymously_NOT_503() {
    let (backend_addr, seen) = start_backend().await;
    // Nothing listens here: the key supply cannot be reached.
    let proxy = start_proxy_auth(
        "http://127.0.0.1:9/jwks".into(),
        backend_addr,
        lenient(),
        optional_oidc(),
    )
    .await;
    assert_eq!(get(proxy, &[("authorization", &bearer("valid"))]).await, StatusCode::OK);
    assert_eq!(seen.lock().unwrap().as_slice(), &[None]);
}

#[tokio::test]
async fn SEVERAL_methods_required_the_first_that_verifies_wins() {
    let (backend_addr, seen) = start_backend().await;
    let (jwks_uri, _) = start_jwks(jwks_body()).await;
    // mtls cannot verify on a plaintext connection, so oidc must carry it.
    let selector = AuthSelector { methods: vec!["mtls".into(), "oidc".into()], required: true };
    let proxy = start_proxy_auth(jwks_uri.clone(), backend_addr, lenient(), selector.clone()).await;
    assert_eq!(get(proxy, &[("authorization", &bearer("valid"))]).await, StatusCode::OK);
    assert_eq!(seen.lock().unwrap().as_slice(), &[Some("user-42".to_string())]);
    // …and still required: nothing verified is refused.
    let proxy = start_proxy_auth(jwks_uri, backend_addr, lenient(), selector).await;
    assert_eq!(get(proxy, &[]).await, StatusCode::UNAUTHORIZED);
}

// ── `signed`: application-minted EdDSA tokens, through the request path ───
//
// The key below is a throwaway generated for this test; it signs nothing real.

const SIGNED_TEST_KEY_DER_B64: &str = "MC4CAQAwBQYDK2VwBCIEIMGvGCqE/5lPelE+S3mfQ6jQW4a9NAcejBT7ZeLwjIDL";
const SIGNED_TEST_X: &str = "BiWwgksZSmNmDW9sPvJ3BjU9HOPdbwkWrUtADWFMDpI";

fn signed_token(lifetime: u64, aud: &str) -> String {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let claims = serde_json::json!({ "aud": aud, "iat": now, "exp": now + lifetime, "sub": "page:/pricing" });
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
    header.kid = Some("test-ed".into());
    use base64::Engine;
    let der = base64::engine::general_purpose::STANDARD.decode(SIGNED_TEST_KEY_DER_B64).unwrap();
    let key = jsonwebtoken::EncodingKey::from_ed_der(&der);
    jsonwebtoken::encode(&header, &claims, &key).unwrap()
}

async fn start_signed_proxy(backend: SocketAddr) -> SocketAddr {
    let mut route = Route::new("telemetry", ShouldHandle::path("/"));
    route.backend = Some("primary".into());
    route.auth = Some(gatecast_core::auth::AuthSelector::required("signed"));
    let set = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    };
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(set));
    config.backends = HashMap::from([("primary".to_string(), Backend::http(backend.to_string()))]);
    config.signed = Some(gatecast_proxy::auth::SignedSettings {
        jwks_json: serde_json::json!({ "keys": [{ "kty": "OKP", "crv": "Ed25519", "x": SIGNED_TEST_X, "kid": "test-ed", "alg": "EdDSA" }] }).to_string(),
        policy: gatecast_core::oidc::SignedPolicy { audience: "gateway".into(), max_lifetime_secs: 300, leeway_secs: 5, user_claim: None },
        cookie_name: None,
    });
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

#[tokio::test]
async fn SIGNED_a_valid_token_is_the_ANONYMOUS_principal() {
    let (backend_addr, seen) = start_backend().await;
    let proxy = start_signed_proxy(backend_addr).await;
    let token = format!("Signed {}", signed_token(300, "gateway"));
    assert_eq!(get(proxy, &[("authorization", &token)]).await, StatusCode::OK);
    assert_eq!(seen.lock().unwrap().as_slice(), &[Some("anonymous:gateway".to_string())]);
}

#[tokio::test]
async fn SIGNED_required_refuses_no_token_a_long_lived_one_and_another_audience() {
    let (backend_addr, seen) = start_backend().await;
    let proxy = start_signed_proxy(backend_addr).await;
    assert_eq!(get(proxy, &[]).await, StatusCode::UNAUTHORIZED);
    let long = format!("Signed {}", signed_token(3600, "gateway"));
    assert_eq!(get(proxy, &[("authorization", &long)]).await, StatusCode::UNAUTHORIZED);
    let other = format!("Signed {}", signed_token(300, "elsewhere"));
    assert_eq!(get(proxy, &[("authorization", &other)]).await, StatusCode::UNAUTHORIZED);
    // A Bearer token is not a Signed one, however valid its signature.
    let bearer = format!("Bearer {}", signed_token(300, "gateway"));
    assert_eq!(get(proxy, &[("authorization", &bearer)]).await, StatusCode::UNAUTHORIZED);
    assert!(seen.lock().unwrap().is_empty(), "nothing reached the backend");
}
