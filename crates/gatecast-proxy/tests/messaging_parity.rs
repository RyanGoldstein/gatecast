//! Realtime messaging end to end, on the TypeScript model: connections open on
//! a ROUTE, the route's `messaging` flag gates them (404 before any
//! authentication), the route's auth admits them (403), and the route's
//! `on_topic_auth` decides every subscribe and publish over the wire.
//! See PARITY-MESSAGING.md.

#![allow(non_snake_case)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::auth::AuthSelector;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::handler::{RouteHandler, TopicAuthContext, TopicAuthDecision};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use futures_util::{SinkExt, StreamExt};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;
use tokio_tungstenite::tungstenite::Message;

/// `/rooms` offers messaging; its handler allows topics under `open.` only.
/// `/plain` does not offer messaging. `/secure` requires auth.
struct Rooms;

#[async_trait::async_trait]
impl RouteHandler for Rooms {
    fn name(&self) -> &str {
        "rooms"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/rooms")
    }
    fn messaging(&self) -> bool {
        true
    }
    async fn on_topic_auth(&self, ctx: &TopicAuthContext<'_>) -> TopicAuthDecision {
        ctx.topic.starts_with("open.").into()
    }
}

async fn start(bundles: bool) -> SocketAddr {
    start_with(bundles, &[]).await
}

async fn start_with(bundles: bool, origins: &[&str]) -> SocketAddr {
    start_configured(bundles, origins, |_| {}).await
}

async fn start_configured(bundles: bool, origins: &[&str], tweak: impl FnOnce(&mut ProxyConfig)) -> SocketAddr {
    let mut rooms = Route::new("rooms", ShouldHandle::path("/rooms"));
    rooms.messaging = true;
    let plain = Route::new("plain", ShouldHandle::path("/plain"));
    let mut secure = Route::new("secure", ShouldHandle::path("/secure"));
    secure.messaging = true;
    secure.auth = Some(gatecast_core::auth::AuthSelector::required("oidc"));

    let mut policy = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![rooms, plain, secure]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec![
            "client".into(),
            "worker".into(),
            "callback".into(),
            "message".into(),
        ])],
        default_method: None,
    };
    policy.default_method = None;

    let mut plane = ControlPlane::new(gatecast_core::messaging::random_secret(), "/_proxy");
    if bundles {
        plane = plane.with_browser_bundles("/* client */", "/* worker */").with_client_types("// types");
    }
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(policy));
    config.control = Some(Arc::new(plane));
    // Indexed by route: only `rooms` (index 0) has Rust hooks.
    config.handlers = vec![Arc::new(Rooms)];
    config.origin_policy = gatecast_core::origins::OriginPolicy::new(
        &origins.iter().map(|o| o.to_string()).collect::<Vec<_>>(),
        false,
    );

    tweak(&mut config);
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

fn client() -> Client<HttpConnector, Full<Bytes>> {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

async fn get(url: String, accept_sse: bool) -> (StatusCode, hyper::body::Incoming) {
    let mut request = Request::builder().uri(url);
    if accept_sse {
        request = request.header("accept", "text/event-stream");
    }
    let response = client()
        .request(request.body(Full::new(Bytes::new())).unwrap())
        .await
        .unwrap();
    (response.status(), response.into_body())
}

async fn upgrade_status(url: String) -> StatusCode {
    let request = Request::builder()
        .uri(url)
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(Full::new(Bytes::new()))
        .unwrap();
    client().request(request).await.unwrap().status()
}

async fn next_event(body: &mut hyper::body::Incoming) -> String {
    let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .expect("an event arrives")
        .expect("the stream is open")
        .unwrap();
    String::from_utf8_lossy(&frame.into_data().unwrap()).into_owned()
}

fn field(json: &str, name: &str) -> String {
    let needle = format!("\"{name}\":\"");
    let start = json
        .find(&needle)
        .unwrap_or_else(|| panic!("{name} missing from {json}"))
        + needle.len();
    let rest = &json[start..];
    rest[..rest.find('"').unwrap()].to_string()
}

#[tokio::test]
async fn the_MESSAGING_gate_is_404_on_a_route_that_does_not_offer_it() {
    let proxy = start(false).await;
    assert_eq!(
        get(format!("http://{proxy}/plain"), true).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        upgrade_status(format!("http://{proxy}/plain")).await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        get(format!("http://{proxy}/rooms"), true).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn a_route_that_REQUIRES_auth_refuses_an_unauthenticated_connection_with_403() {
    let proxy = start(false).await;
    assert_eq!(
        get(format!("http://{proxy}/secure"), true).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        upgrade_status(format!("http://{proxy}/secure")).await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn the_client_ENDPOINT_serves_the_bundle_and_never_opens_a_connection() {
    let unconfigured = start(false).await;
    assert_eq!(
        get(format!("http://{unconfigured}/_proxy/client"), true)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let configured = start(true).await;
    let (status, body) = get(format!("http://{configured}/_proxy/client"), false).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.collect().await.unwrap().to_bytes(),
        Bytes::from("/* client */")
    );
}

#[tokio::test]
async fn connection_caps_and_the_connections_rate_limit_and_a_closed_connection_frees_its_slot() {
    let limits = serde_json::json!({
        "rate": [{ "name": "connect", "count": "connections", "key": "global", "rate": "1/min", "burst": 3 }],
        "connections": { "perKey": 2, "key": "global" }
    });
    let proxy = start_configured(false, &[], |config| {
        let (limiter, caps, store) = gatecast_core::rate_limit::limits_from_json(&limits).unwrap();
        config.limiter = gatecast_proxy::rate_store::build(limiter, store, None).unwrap();
        config.connection_caps = Arc::new(caps);
    })
    .await;
    let (first, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms")).await.unwrap();
    let (second, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms")).await.unwrap();
    // ⚠ The per-key cap: 429.
    assert_eq!(upgrade_status(format!("http://{proxy}/rooms")).await, StatusCode::TOO_MANY_REQUESTS);
    drop(first);
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The slot is back; the rate limit's burst of 3 is spent: 429 with Retry-After.
    let response = client()
        .request(
            Request::builder()
                .uri(format!("http://{proxy}/rooms"))
                .header("connection", "Upgrade")
                .header("upgrade", "websocket")
                .header("sec-websocket-version", "13")
                .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(response.headers().contains_key("retry-after"));
    drop(second);
}

/// A frame, and the reply to it. ⚠ The replies are TypeScript's, byte for
/// byte (`test/limits-actions.test.ts`).
async fn exchange<S>(socket: &mut S, frame: &str) -> String
where
    S: futures_util::Sink<Message> + futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
    <S as futures_util::Sink<Message>>::Error: std::fmt::Debug,
{
    socket.send(Message::Text(frame.into())).await.unwrap();
    socket.next().await.unwrap().unwrap().into_text().unwrap().to_string()
}

async fn limited_proxy(limits: serde_json::Value) -> SocketAddr {
    start_configured(false, &[], move |config| {
        let (limiter, caps, store) = gatecast_core::rate_limit::limits_from_json(&limits).unwrap();
        config.limiter = gatecast_proxy::rate_store::build(limiter, store, None).unwrap();
        config.connection_caps = Arc::new(caps);
    })
    .await
}

#[tokio::test]
async fn subscriptions_per_connection_and_the_subscribe_publish_and_message_limits() {
    let proxy = limited_proxy(serde_json::json!({ "subscriptionsPerConnection": 2 })).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms")).await.unwrap();
    let _hello = socket.next().await.unwrap().unwrap();
    assert!(!exchange(&mut socket, r#"{"topic":"open.t1","action":"subscribe","_ref":"r1"}"#).await.contains("error"));
    assert!(!exchange(&mut socket, r#"{"topic":"open.t2","action":"subscribe","_ref":"r2"}"#).await.contains("error"));
    assert_eq!(
        exchange(&mut socket, r#"{"topic":"open.t3","action":"subscribe","_ref":"r3"}"#).await,
        r#"{"topic":"open.t3","action":"error","_ref":"r3","data":"TooManySubscriptions"}"#
    );
    assert!(!exchange(&mut socket, r#"{"topic":"open.t1","action":"subscribe","_ref":"r4"}"#).await.contains("TooManySubscriptions"));

    let proxy = limited_proxy(serde_json::json!({ "rate": [
        { "name": "sub", "count": "subscribes", "key": "global", "rate": "1/min" },
        { "name": "pub", "count": "publishes", "key": "global", "rate": "1/min" }
    ] }))
    .await;
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms")).await.unwrap();
    let _hello = socket.next().await.unwrap().unwrap();
    assert!(!exchange(&mut socket, r#"{"topic":"open.a","action":"subscribe","_ref":"s1"}"#).await.contains("error"));
    let refused = exchange(&mut socket, r#"{"topic":"open.b","action":"subscribe","_ref":"s2"}"#).await;
    assert!(refused.starts_with(r#"{"topic":"open.b","action":"error","_ref":"s2","data":"RateLimited","retryAfterMs":"#) && refused.ends_with("000}"), "{refused}");
    assert!(!exchange(&mut socket, r#"{"topic":"open.a","data":1,"_ref":"p1"}"#).await.contains("RateLimited"));
    let refused = exchange(&mut socket, r#"{"topic":"open.a","data":2,"_ref":"p2"}"#).await;
    assert!(refused.starts_with(r#"{"topic":"open.a","action":"error","_ref":"p2","data":"RateLimited","retryAfterMs":"#), "{refused}");

    let proxy = limited_proxy(serde_json::json!({ "rate": [{ "name": "msg", "count": "messages", "key": "global", "rate": "1/min" }] })).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms")).await.unwrap();
    let _hello = socket.next().await.unwrap().unwrap();
    assert!(!exchange(&mut socket, r#"{"topic":"open.a","action":"subscribe","_ref":"m1"}"#).await.contains("RateLimited"));
    let refused = exchange(&mut socket, r#"{"topic":"open.b","action":"subscribe"}"#).await;
    assert!(refused.starts_with(r#"{"topic":"","action":"error","data":"RateLimited","retryAfterMs":"#), "{refused}");
}

#[tokio::test]
async fn the_total_cap_is_503_and_frees_on_close() {
    let proxy = start_configured(false, &[], |config| {
        config.connection_caps = Arc::new(
            gatecast_core::rate_limit::ConnectionCaps::from_json(Some(&serde_json::json!({ "total": 1 })), None).unwrap(),
        );
    })
    .await;
    let (first, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms")).await.unwrap();
    assert_eq!(upgrade_status(format!("http://{proxy}/rooms")).await, StatusCode::SERVICE_UNAVAILABLE);
    drop(first);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (again, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms")).await.unwrap();
    drop(again);
}

#[tokio::test]
async fn client_d_ts_is_served_beside_the_client_and_named_by_it() {
    let head = |url: String| async move {
        let response = client().request(Request::builder().uri(url).body(Full::new(Bytes::new())).unwrap()).await.unwrap();
        let (parts, body) = response.into_parts();
        (parts.status, parts.headers, body.collect().await.unwrap().to_bytes())
    };
    let configured = start(true).await;
    let (status, headers, _) = head(format!("http://{configured}/_proxy/client.js")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["x-typescript-types"], "./client.d.ts");
    let (status, headers, body) = head(format!("http://{configured}/_proxy/client.d.ts")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["content-type"], "application/typescript; charset=utf-8");
    assert_eq!(body, Bytes::from("// types"));
    // The worker names no types.
    let (_, headers, _) = head(format!("http://{configured}/_proxy/worker.js")).await;
    assert!(headers.get("x-typescript-types").is_none());

    let unconfigured = start(false).await;
    let (status, headers, _) = head(format!("http://{unconfigured}/_proxy/client.d.ts")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(headers.get("x-typescript-types").is_none());
}

#[tokio::test]
async fn the_routes_ON_TOPIC_AUTH_decides_subscriptions_over_the_wire() {
    let proxy = start(false).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms"))
        .await
        .unwrap();
    let _hello = socket.next().await.unwrap().unwrap();
    socket
        .send(Message::Text(
            r#"{"topic":"secret.1","action":"subscribe","_ref":"a"}"#.into(),
        ))
        .await
        .unwrap();
    let denied = socket.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(
        denied,
        r#"{"topic":"secret.1","action":"error","_ref":"a","data":"Forbidden"}"#
    );
    socket
        .send(Message::Text(
            r#"{"topic":"open.1","action":"subscribe","_ref":"b"}"#.into(),
        ))
        .await
        .unwrap();
    let allowed = socket.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(
        allowed,
        r#"{"topic":"open.1","action":"subscribed","_ref":"b"}"#
    );
}

#[tokio::test]
async fn an_SSE_client_subscribes_through_the_MESSAGE_endpoint_and_receives_publishes() {
    let proxy = start(false).await;
    let (status, mut body) = get(format!("http://{proxy}/rooms"), true).await;
    assert_eq!(status, StatusCode::OK);
    let details = next_event(&mut body).await;
    let message_url = field(&details, "messageUrl");

    let request = Request::builder()
        .method("POST")
        .uri(&message_url)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            r#"{"topic":"open.room","action":"subscribe","_ref":"s"}"#,
        )))
        .unwrap();
    let response = client().request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        reply,
        Bytes::from(r#"{"topic":"open.room","action":"subscribed","_ref":"s"}"#)
    );
    // Pushed to the connection too, as TypeScript does.
    assert!(next_event(&mut body).await.contains("subscribed"));

    let (mut publisher, _) = tokio_tungstenite::connect_async(format!("ws://{proxy}/rooms"))
        .await
        .unwrap();
    let _ = publisher.next().await;
    publisher
        .send(Message::Text(
            r#"{"topic":"open.room","body":"hello"}"#.into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        next_event(&mut body).await,
        "data: {\"topic\":\"open.room\",\"body\":\"hello\"}\n\n"
    );

    let get_request = Request::builder()
        .uri(&message_url)
        .body(Full::new(Bytes::new()))
        .unwrap();
    assert_eq!(
        client().request(get_request).await.unwrap().status(),
        StatusCode::METHOD_NOT_ALLOWED
    );
}

#[test]
fn an_auth_selector_for_oidc_is_required_by_default() {
    // The `secure` route above relies on it: forgetting `required` must not open a route.
    assert!(AuthSelector::required("oidc").required);
}

async fn sse_with_origin(url: String, origin: &str) -> StatusCode {
    let request = Request::builder()
        .uri(url)
        .header("accept", "text/event-stream")
        .header("origin", origin)
        .body(Full::new(Bytes::new()))
        .unwrap();
    client().request(request).await.unwrap().status()
}

#[tokio::test]
async fn the_ORIGIN_allowlist_refuses_a_cross_site_connection_and_message_with_403() {
    let proxy = start_with(false, &["https://app.example.com"]).await;
    assert_eq!(
        sse_with_origin(format!("http://{proxy}/rooms"), "https://evil.example").await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        sse_with_origin(format!("http://{proxy}/rooms"), "https://APP.example.com").await,
        StatusCode::OK
    );
    // No Origin at all: admitted unless `required` (a non-browser caller).
    assert_eq!(
        get(format!("http://{proxy}/rooms"), true).await.0,
        StatusCode::OK
    );

    let (_, mut body) = get(format!("http://{proxy}/rooms"), true).await;
    let message_url = field(&next_event(&mut body).await, "messageUrl");
    let request = Request::builder()
        .method("POST")
        .uri(&message_url)
        .header("origin", "https://evil.example")
        .body(Full::new(Bytes::from(
            r#"{"topic":"open.x","action":"subscribe"}"#,
        )))
        .unwrap();
    assert_eq!(
        client().request(request).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
}
