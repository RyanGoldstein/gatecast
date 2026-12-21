//! The rejection line through the server (`docs/REJECTIONS.md`): a refused
//! request is logged once, as a warning, naming why — and never with the
//! credential, a cookie, the query or a claim value. ⇄ TypeScript
//! `test/rejection-log.test.ts`.
//!
//! One test: the logger is process-wide.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_core::auth::AuthSelector;
use gatecast_core::jwks::CachePolicy;
use gatecast_core::log::Level;
use gatecast_core::oidc::OidcPolicy;
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::auth::OidcSettings;
use gatecast_proxy::jwks::JwksCache;
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

const FIXTURES: &str = include_str!("../../gatecast-core/tests/fixtures/oidc.json");

async fn serve(body: &'static str) -> SocketAddr {
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |_req| async move {
                    Ok::<_, Infallible>(http::Response::new(Full::new(Bytes::from_static(body.as_bytes()))))
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    addr
}

async fn send(proxy: SocketAddr, path: &str, headers: &[(&str, &str)]) -> StatusCode {
    let client: Client<HttpConnector, Empty<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let mut builder = Request::builder().method("POST").uri(format!("http://{proxy}{path}"));
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = client.request(builder.body(Empty::new()).unwrap()).await.unwrap();
    let status = response.status();
    let _ = response.into_body().collect().await;
    status
}

#[tokio::test]
async fn a_refused_request_is_logged_once_with_its_reason_and_nothing_of_the_credential() {
    let lines: Arc<Mutex<Vec<(Level, String)>>> = Arc::default();
    let into = Arc::clone(&lines);
    gatecast_core::log::set_logger(Some(Arc::new(move |level, line: &str| {
        into.lock().unwrap().push((level, line.to_string()));
    })));

    let fixtures: serde_json::Value = serde_json::from_str(FIXTURES).unwrap();
    let jwks: &'static str = Box::leak(
        serde_json::json!({ "keys": [fixtures["rs256Jwk"].clone(), fixtures["es256Jwk"].clone()] })
            .to_string()
            .into_boxed_str(),
    );
    let jwks_addr = serve(jwks).await;
    let backend = serve("ok").await;

    // The fixtures are minted at a fixed instant: a leeway that puts "now"
    // 30 minutes after it, where `valid` still is and `expired` is not.
    let wall = gatecast_proxy::auth::now_secs();
    let fixture_now = fixtures["now"].as_u64().unwrap();
    let mut settings = OidcSettings::new(format!("http://127.0.0.1:{}/jwks", jwks_addr.port()));
    settings.policy = OidcPolicy { leeway_secs: wall - fixture_now - 1800, ..OidcPolicy::default() };

    let mut route = Route::new("telemetry", ShouldHandle::path("/v1/"));
    route.backend = Some("primary".into());
    route.auth = Some(AuthSelector::required("oidc"));
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(PolicySet {
        filter: Default::default(),
        auth_paths: Default::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: Some("oidc".into()),
    }));
    config.backends = HashMap::from([("primary".to_string(), Backend::http(backend.to_string()))]);
    config.oidc = Some(settings);
    config.jwks = Arc::new(JwksCache::new(CachePolicy::default()));
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let proxy = server.local_addr();
    tokio::spawn(server.serve());

    let rejections = |from: usize| -> Vec<(Level, String)> {
        lines.lock().unwrap()[from..].iter().filter(|(_, l)| l.starts_with("gatecast-proxy: rejected ")).cloned().collect()
    };

    // ── expired ─────────────────────────────────────────────────────────
    let token = fixtures["tokens"]["expired"].as_str().unwrap();
    let bearer = format!("Bearer {token}");
    let cookie = format!("access_token={token}; other=cookie-secret");
    let path = format!("/v1/traces?access_token={token}&session=query-secret");
    let from = lines.lock().unwrap().len();
    let status = send(proxy, &path, &[("authorization", &bearer), ("cookie", &cookie)]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let logged = rejections(from);
    assert_eq!(logged.len(), 1, "{logged:?}");
    let (level, line) = &logged[0];
    assert_eq!(*level, Level::Warn);
    let start = "gatecast-proxy: rejected 401 reason=token_expired kind=http method=POST path=/v1/traces route=telemetry expiredSecondsAgo=";
    assert!(line.starts_with(start), "{line}");
    let ago: u64 = line[start.len()..].parse().unwrap_or_else(|_| panic!("{line}"));
    let exp = 1_699_996_400; // the `expired` fixture's own `exp`
    assert!((wall - exp..wall - exp + 60).contains(&ago), "{line}");
    // Nothing logged for this request carries the credential, a cookie, the
    // query or a claim value.
    let parts: Vec<&str> = token.split('.').collect();
    for (_, text) in &lines.lock().unwrap()[from..] {
        for secret in [token, parts[1], parts[2], "cookie-secret", "query-secret", "access_token=", "user-42", "Bearer"] {
            assert!(!text.contains(secret), "{secret} in {text}");
        }
    }

    // ── no credential ───────────────────────────────────────────────────
    let from = lines.lock().unwrap().len();
    assert_eq!(send(proxy, "/v1/metrics", &[]).await, StatusCode::UNAUTHORIZED);
    assert_eq!(
        rejections(from).into_iter().map(|(_, l)| l).collect::<Vec<_>>(),
        ["gatecast-proxy: rejected 401 reason=token_missing kind=http method=POST path=/v1/metrics route=telemetry"]
    );

    // ── accepted: no line ───────────────────────────────────────────────
    let from = lines.lock().unwrap().len();
    let valid = format!("Bearer {}", fixtures["tokens"]["valid"].as_str().unwrap());
    assert_eq!(send(proxy, "/v1/traces", &[("authorization", &valid)]).await, StatusCode::OK);
    assert!(rejections(from).is_empty());

    gatecast_core::log::set_logger(None);
}
