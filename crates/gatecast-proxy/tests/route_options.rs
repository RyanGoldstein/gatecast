//! A Rust handler's own `limits`, IP lists and `session` through
//! `start_server` (`docs/LIMITS.md`, `docs/SESSION.md`) — TypeScript's
//! `test/route-options.test.ts`:
//! - a route's rate limit applies to that route only;
//! - a route's `allow_cidrs` refuses an address outside it (403);
//! - `<prefix>/session` is routed by host: the minting route mints with its
//!   own signer, the accepting route sets the cookie, a route without one
//!   does not serve it; each answers 405 to the other's method.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::auth::AuthSelector;
use gatecast_core::route::ShouldHandle;
use gatecast_proxy::handler::{start_server, RouteHandler, ServerOptions};
use gatecast_proxy::session::{Accept, LocalEd25519Signer, Mint, SessionConfig};
use gatecast_proxy::Backend;
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use ring::signature::KeyPair;
use tokio::net::TcpListener;

struct Limited;
#[async_trait::async_trait]
impl RouteHandler for Limited {
    fn name(&self) -> &str {
        "limited"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/limited")
    }
    fn backend(&self) -> Option<&str> {
        Some("web")
    }
    fn auth_selector(&self) -> Option<AuthSelector> {
        Some(AuthSelector::none())
    }
    fn limits(&self) -> Option<serde_json::Value> {
        Some(serde_json::json!({ "rate": [{ "name": "calls", "count": "requests", "key": "global", "rate": "1/min", "burst": 2 }] }))
    }
}

struct Office;
#[async_trait::async_trait]
impl RouteHandler for Office {
    fn name(&self) -> &str {
        "office"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/office")
    }
    fn backend(&self) -> Option<&str> {
        Some("web")
    }
    fn auth_selector(&self) -> Option<AuthSelector> {
        Some(AuthSelector::none())
    }
    fn allow_cidrs(&self) -> Vec<String> {
        vec!["198.51.100.0/24".into()]
    }
}

struct Cross;
#[async_trait::async_trait]
impl RouteHandler for Cross {
    fn name(&self) -> &str {
        "cross"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/cross")
    }
    fn backend(&self) -> Option<&str> {
        Some("web")
    }
    fn auth_selector(&self) -> Option<AuthSelector> {
        Some(AuthSelector::required("internal"))
    }
    fn cors(&self) -> Option<gatecast_core::cors::CorsPolicy> {
        Some(gatecast_core::cors::CorsPolicy::from_json(&serde_json::json!({ "origins": ["site.test"], "credentials": true })).unwrap())
    }
    fn cors_allows(&self, origin: &str) -> bool {
        origin == "https://custom.test"
    }
}

struct Site(Arc<LocalEd25519Signer>);
#[async_trait::async_trait]
impl RouteHandler for Site {
    fn name(&self) -> &str {
        "site"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::host_any(&["site.test"])
    }
    fn backend(&self) -> Option<&str> {
        Some("web")
    }
    fn auth_selector(&self) -> Option<AuthSelector> {
        Some(AuthSelector::none())
    }
    fn limits(&self) -> Option<serde_json::Value> {
        Some(serde_json::json!({ "rate": [{ "name": "mint", "count": "requests", "key": "ip", "rate": "1/min", "burst": 2 }] }))
    }
    fn session(&self) -> Option<SessionConfig> {
        Some(SessionConfig {
            path: String::new(),
            mint: Some(Mint {
                hosts: Vec::new(),
                auth: AuthSelector::required("internal"),
                audience: vec!["apm".into()],
                ttl_seconds: 900,
                key_id: None,
                signer: self.0.clone(),
                claims: None,
            }),
            accept: None,
        })
    }
}

struct Apm(String);
#[async_trait::async_trait]
impl RouteHandler for Apm {
    fn name(&self) -> &str {
        "apm"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::host_any(&["apm.test"])
    }
    fn backend(&self) -> Option<&str> {
        Some("web")
    }
    fn auth_selector(&self) -> Option<AuthSelector> {
        Some(AuthSelector::none())
    }
    fn session(&self) -> Option<SessionConfig> {
        Some(SessionConfig {
            path: String::new(),
            mint: None,
            accept: Some(Accept {
                hosts: Vec::new(),
                audience: "apm".into(),
                jwks_json: self.0.clone(),
                origins: vec!["https://site.test".into()],
                cookie_name: gatecast_core::session::DEFAULT_COOKIE.into(),
                max_lifetime_secs: 900,
                leeway_secs: 60,
            }),
        })
    }
}

async fn start() -> SocketAddr {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = backend.accept().await else { continue };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|_req| async { Ok::<_, Infallible>(http::Response::new(Full::new(Bytes::from("ok")))) });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });

    let pkcs8 = ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pem = {
        use base64::Engine;
        format!("-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n", base64::engine::general_purpose::STANDARD.encode(pkcs8.as_ref()))
    };
    let public = ring::signature::Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap().public_key().as_ref().to_vec();
    let jwks = serde_json::json!({ "keys": [{ "kty": "OKP", "crv": "Ed25519", "x": gatecast_core::base64::encode_url_unpadded(&public) }] }).to_string();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let options = ServerOptions {
        port,
        handlers: vec![
            Arc::new(Limited),
            Arc::new(Office),
            Arc::new(Cross),
            Arc::new(Site(Arc::new(LocalEd25519Signer::from_pem(&pem).unwrap()))),
            Arc::new(Apm(jwks)),
        ],
        backends: HashMap::from([("web".to_string(), Backend::http(backend_addr.to_string()))]),
        default_backend: Backend::http(backend_addr.to_string()),
        policy: None,
        delegate: None,
        control: None,
        oidc: None,
        internal_cidrs: vec!["127.0.0.1/32".into()],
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
        if let Err(err) = start_server(options, std::future::pending::<()>()).await {
            panic!("start_server: {err}");
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    format!("127.0.0.1:{port}").parse().unwrap()
}

async fn send(proxy: SocketAddr, method: &str, host: &str, path: &str, headers: &[(&str, &str)], body: &str) -> (StatusCode, http::HeaderMap, String) {
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let mut request = Request::builder().method(method).uri(format!("http://{proxy}{path}")).header("host", host);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = client.request(request.body(Full::new(Bytes::from(body.to_string()))).unwrap()).await.unwrap();
    let (parts, body) = response.into_parts();
    (parts.status, parts.headers, String::from_utf8(body.collect().await.unwrap().to_bytes().to_vec()).unwrap())
}

#[tokio::test]
async fn a_routes_limits_ip_lists_and_session() {
    let proxy = start().await;

    let mut statuses = Vec::new();
    for _ in 0..3 {
        statuses.push(send(proxy, "GET", "x.test", "/limited/x", &[], "").await.0);
    }
    assert_eq!(statuses, vec![StatusCode::OK, StatusCode::OK, StatusCode::TOO_MANY_REQUESTS]);
    assert_eq!(send(proxy, "GET", "x.test", "/office/x", &[], "").await.0, StatusCode::FORBIDDEN, "127.0.0.1 is outside the route's allow list");

    let (status, _, body) = send(proxy, "POST", "site.test", "/_/session", &[("x-internal-principal", "alice")], "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let token = serde_json::from_str::<serde_json::Value>(&body).unwrap()["token"].as_str().unwrap().to_string();
    let put = serde_json::json!({ "token": token }).to_string();
    let (status, headers, _) = send(proxy, "PUT", "apm.test", "/_/session", &[("content-type", "application/json"), ("origin", "https://site.test")], &put).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(headers["set-cookie"].to_str().unwrap().starts_with(&format!("{}=", gatecast_core::session::DEFAULT_COOKIE)));

    let (status, headers, _) = send(proxy, "POST", "apm.test", "/_/session", &[], "").await;
    assert_eq!((status, headers["allow"].to_str().unwrap()), (StatusCode::METHOD_NOT_ALLOWED, "PUT, DELETE, OPTIONS"));
    let (_, headers, _) = send(proxy, "PUT", "site.test", "/_/session", &[], "").await;
    assert_eq!(headers["allow"], "POST");
    assert_eq!(send(proxy, "POST", "x.test", "/_/session", &[], "").await.0, StatusCode::NOT_FOUND);
    // ⚠ The minting route's request limit covers its session endpoint (burst 2:
    // the mint and the PUT-on-site above; this third one is refused).
    let (status, headers, _) = send(proxy, "POST", "site.test", "/_/session", &[("x-internal-principal", "alice")], "").await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(headers.contains_key("retry-after"));
}

#[tokio::test]
async fn a_routes_cors_answers_preflights_before_auth_with_a_custom_check() {
    let proxy = start().await;
    let preflight = |origin: &'static str| [("origin", origin), ("access-control-request-method", "POST")];
    let (status, headers, _) = send(proxy, "OPTIONS", "x.test", "/cross/x", &preflight("https://site.test"), "").await;
    assert_eq!(status, StatusCode::NO_CONTENT, "answered before the route's required auth");
    assert_eq!(headers["access-control-allow-origin"], "https://site.test");
    assert_eq!(headers["access-control-allow-credentials"], "true");
    let (_, headers, _) = send(proxy, "OPTIONS", "x.test", "/cross/x", &preflight("https://custom.test"), "").await;
    assert_eq!(headers["access-control-allow-origin"], "https://custom.test", "the custom check");
    let (status, headers, _) = send(proxy, "OPTIONS", "x.test", "/cross/x", &preflight("https://evil.test"), "").await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(headers.get("access-control-allow-origin").is_none());
    // A real request from an allowed origin carries the CORS headers, whatever
    // the route's auth answers (127.0.0.1 is internal here, so it passes).
    let (_, headers, _) = send(proxy, "GET", "x.test", "/cross/x", &[("origin", "https://site.test")], "").await;
    assert_eq!(headers["access-control-allow-origin"], "https://site.test");
}

/// ⚠ A refused upgrade ends its connection, as TypeScript's `rejectUpgrade`
/// destroys the socket. Kept alive, a client that never closes it held the
/// listener's drain for its whole timeout (`limits-ip.test.ts`, native).
#[tokio::test]
async fn a_refused_upgrade_closes_its_connection() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let proxy = start().await;
    let mut stream = tokio::net::TcpStream::connect(proxy).await.unwrap();
    stream
        .write_all(b"GET /office/x HTTP/1.1\r\nHost: x.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: gatecast.json.v1\r\n\r\n")
        .await
        .unwrap();
    let mut answer = Vec::new();
    // EOF within the deadline is the assertion: the server closed it.
    tokio::time::timeout(std::time::Duration::from_secs(2), stream.read_to_end(&mut answer))
        .await
        .expect("the connection was left open")
        .unwrap();
    let text = String::from_utf8_lossy(&answer).to_lowercase();
    assert!(text.starts_with("http/1.1 403"), "{text}");
    assert!(text.contains("connection: close"), "{text}");
}
