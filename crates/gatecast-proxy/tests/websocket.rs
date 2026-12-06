//! WebSocket connections end to end, against a third-party client.
//!
//! The client is `tokio-tungstenite`, deliberately. A WebSocket server checked
//! only by this repo's own codec would agree with itself about anything it got
//! wrong — most obviously the handshake, where an incorrect
//! `Sec-WebSocket-Accept` is invisible to a client that computes it the same
//! wrong way. Tungstenite verifies the accept key itself, so a successful
//! `connect_async` **is** the assertion that the handshake is right.
//!
//! ## The property these exist for
//!
//! A message published on one transport has to reach subscribers on the other.
//! That is why framing moved out of the control plane's send path: the channel
//! carries the message and each transport frames it, so one publish can fan out
//! to a WebSocket client and an SSE client at once. `a_publish_from_a_websocket
//! _reaches_an_SSE_subscriber` is the test that would fail if that ever
//! regressed to framing at the send site.

#![allow(non_snake_case)] // test names use caps for emphasis

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use futures_util::{SinkExt, StreamExt};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// A proxy with live control endpoints on both transports.
async fn start_proxy() -> SocketAddr {
    start_proxy_with_control().await.0
}

/// The proxy plus the control plane behind it.
///
/// Needed for the cross-transport test: an SSE connection has no client→server
/// channel, so the only way to subscribe one in this pipeline is through the
/// registry it lives in. That asymmetry is the point of the test.
async fn start_proxy_with_control() -> (SocketAddr, Arc<ControlPlane>) {
    // A messaging route: connections open on its path, as in TypeScript.
    let mut route = Route::new("open", ShouldHandle::path("/"));
    route.backend = Some("primary".into());
    route.messaging = true;

    let policy = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec![
            "client".into(),
            "callback".into(),
            "publish".into(),
            "message".into(),
        ])],
        default_method: None,
    };

    // No backend is reached by any of these: every request here terminates at
    // the control plane.
    let control = Arc::new(ControlPlane::new(*b"test-secret", "/_proxy"));
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(policy));
    config.control = Some(Arc::clone(&control));

    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    (addr, control)
}

/// One SSE event off a streaming body.
async fn next_event(body: &mut hyper::body::Incoming) -> String {
    let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .expect("an event arrives")
        .expect("the stream is open")
        .unwrap();
    String::from_utf8_lossy(&frame.into_data().unwrap()).into_owned()
}

async fn connect(proxy: SocketAddr) -> Socket {
    // Bounded: a server that returns 101 and then never speaks WebSocket —
    // which is exactly what happens without `serve_connection_with_upgrades` —
    // leaves the handshake waiting forever. A hung suite is a much worse
    // failure report than a failed assertion.
    let (socket, _) = tokio::time::timeout(
        Duration::from_secs(5),
        tokio_tungstenite::connect_async(offer_json(format!("ws://{proxy}/"))),
    )
    .await
    .expect("the handshake completes")
    .expect("the accept key verifies");
    socket
}

/// Next application message, ignoring the control frames tungstenite may
/// surface. Times out rather than hanging, so a failure reads as an assertion.
async fn next_text(socket: &mut Socket) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match tokio::time::timeout_at(deadline, socket.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => return text,
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
            other => panic!("expected a text message, got {other:?}"),
        }
    }
}

async fn send(socket: &mut Socket, payload: &str) {
    socket
        .send(Message::Text(payload.to_string()))
        .await
        .unwrap();
}

/// Field of a flat JSON object, without pulling in a parser.
fn field(json: &str, name: &str) -> String {
    let needle = format!("\"{name}\":\"");
    let start = json
        .find(&needle)
        .unwrap_or_else(|| panic!("{name} missing from {json}"))
        + needle.len();
    let rest = &json[start..];
    rest[..rest.find('"').unwrap()].to_string()
}

async fn hello(socket: &mut Socket) -> String {
    next_text(socket).await
}

/// A callback POST, declared JSON so the body is pushed as-is (anything else
/// is wrapped as `{contentType, data}`, as TypeScript's `formatResponseForPush`).
async fn post(url: String, body: &str) -> (StatusCode, String) {
    post_typed(url, body, Some("application/json")).await
}

async fn post_typed(url: String, body: &str, content_type: Option<&str>) -> (StatusCode, String) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let mut request = Request::builder().method("POST").uri(url);
    if let Some(ct) = content_type {
        request = request.header("content-type", ct);
    }
    let request = request
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let response = client.request(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

// ── the handshake ─────────────────────────────────────────────────────

#[tokio::test]
async fn a_websocket_client_receives_its_connection_details_first() {
    // Before anything else, so a client that reads one message already holds a
    // usable callback URL.
    let proxy = start_proxy().await;
    let mut socket = connect(proxy).await;

    let hello = hello(&mut socket).await;
    assert!(!field(&hello, "connectionId").is_empty());
    // Absolute, as TypeScript builds them: X-Forwarded-Proto (or http) + Host.
    assert!(field(&hello, "callbackUrl").starts_with(&format!("http://{proxy}/_proxy/callback/")));
    assert!(field(&hello, "messageUrl").starts_with(&format!("http://{proxy}/_proxy/message/")));
}

#[tokio::test]
async fn an_unsupported_websocket_VERSION_is_refused_with_the_one_to_use() {
    let proxy = start_proxy().await;
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let request = Request::builder()
        .uri(format!("http://{proxy}/"))
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "8")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("sec-websocket-protocol", "gatecast.json.v1")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client.request(request).await.unwrap();

    assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED);
    assert_eq!(response.headers()["sec-websocket-version"], "13");
}

#[tokio::test]
async fn a_MALFORMED_key_is_refused() {
    // The handshake's job is to prove the peer meant to speak WebSocket.
    let proxy = start_proxy().await;
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let request = Request::builder()
        .uri(format!("http://{proxy}/"))
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "not-sixteen-bytes")
        .body(Full::new(Bytes::new()))
        .unwrap();

    assert_eq!(
        client.request(request).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn a_CREDENTIAL_beside_the_protocol_is_read_and_the_PROTOCOL_echoed_as_TypeScript_does() {
    // `selectSubprotocol`: the credential entry is echoed — a browser that
    // offers subprotocols and gets none back closes the socket at once. The
    // token itself is verified by admission when the route authenticates.
    let proxy = start_proxy().await;
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let request = Request::builder()
        .uri(format!("http://{proxy}/"))
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("sec-websocket-protocol", "gatecast.json.v1")
        .header("sec-websocket-protocol", "bearer.a-real-looking-token")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client.request(request).await.unwrap();

    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    // The typed protocol is echoed, never the credential beside it.
    assert_eq!(response.headers()["sec-websocket-protocol"], "gatecast.json.v1");
}

// ── delivery ──────────────────────────────────────────────────────────

#[tokio::test]
async fn a_backend_CALLBACK_reaches_a_websocket_client() {
    let proxy = start_proxy().await;
    let mut socket = connect(proxy).await;
    let callback = field(&hello(&mut socket).await, "callbackUrl");

    let (status, _) = post(callback, "the payload").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(next_text(&mut socket).await, "the payload");
}

#[tokio::test]
async fn a_FORGED_callback_signature_delivers_nothing() {
    let proxy = start_proxy().await;
    let mut socket = connect(proxy).await;
    let hello = hello(&mut socket).await;
    let id = field(&hello, "connectionId");

    let (status, _) = post(
        format!("http://{proxy}/_proxy/callback/{id}/deadbeef"),
        "forged",
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Not merely a status: nothing reached the socket. A second, valid delivery
    // proves the socket was live the whole time rather than simply quiet.
    let callback = field(&hello, "callbackUrl");
    post(callback, "real").await;
    assert_eq!(next_text(&mut socket).await, "real");
}

// ── pub-sub over the socket ───────────────────────────────────────────

#[tokio::test]
async fn a_client_may_PUBLISH_over_its_own_socket() {
    // ⚠ The case SSE could not reach: a frame is attributable because it
    // arrived on a connection the proxy opened, with no provenance guess.
    let proxy = start_proxy().await;
    let mut listener = connect(proxy).await;
    hello(&mut listener).await;
    let mut publisher = connect(proxy).await;
    hello(&mut publisher).await;

    send(&mut listener, r#"{"topic":"room","action":"subscribe"}"#).await;
    assert_eq!(
        next_text(&mut listener).await,
        r#"{"topic":"room","action":"subscribed"}"#
    );

    send(&mut publisher, r#"{"topic":"room","body":"hi"}"#).await;
    assert_eq!(
        next_text(&mut publisher).await,
        r#"{"topic":"room","action":"published","data":{"recipients":1}}"#
    );
    // The routed topic stamped on, as TypeScript's `{...parsed, topic}`.
    assert_eq!(
        next_text(&mut listener).await,
        r#"{"topic":"room","body":"hi"}"#
    );
}

#[tokio::test]
async fn a_publisher_does_not_receive_its_OWN_message() {
    let proxy = start_proxy().await;
    let mut socket = connect(proxy).await;
    hello(&mut socket).await;

    send(&mut socket, r#"{"topic":"room","action":"subscribe"}"#).await;
    next_text(&mut socket).await;
    send(&mut socket, r#"{"topic":"room","body":"hi"}"#).await;

    // The only reply is the receipt — the message itself did not come back.
    assert_eq!(
        next_text(&mut socket).await,
        r#"{"topic":"room","action":"published","data":{"recipients":0}}"#
    );
}

#[tokio::test]
async fn an_UNSUBSCRIBED_client_stops_receiving() {
    let proxy = start_proxy().await;
    let mut listener = connect(proxy).await;
    hello(&mut listener).await;
    let mut publisher = connect(proxy).await;
    hello(&mut publisher).await;

    send(&mut listener, r#"{"topic":"room","action":"subscribe"}"#).await;
    next_text(&mut listener).await;
    send(&mut listener, r#"{"topic":"room","action":"unsubscribe"}"#).await;
    assert_eq!(
        next_text(&mut listener).await,
        r#"{"topic":"room","action":"unsubscribed"}"#
    );

    send(&mut publisher, r#"{"topic":"room","body":"hi"}"#).await;
    assert_eq!(
        next_text(&mut publisher).await,
        r#"{"topic":"room","action":"published","data":{"recipients":0}}"#
    );
}

#[tokio::test]
async fn a_topic_containing_a_QUOTE_cannot_forge_the_reply() {
    // ⚠ The topic is whatever the client sent. Interpolating it into a reply
    // with `format!` would let a quote close the string and append fields.
    let proxy = start_proxy().await;
    let mut socket = connect(proxy).await;
    hello(&mut socket).await;

    send(&mut socket, r#"{"topic":"a\"b","action":"subscribe"}"#).await;
    assert_eq!(
        next_text(&mut socket).await,
        r#"{"topic":"a\"b","action":"subscribed"}"#
    );
}

#[tokio::test]
async fn a_REF_is_carried_back_so_a_caller_can_correlate() {
    let proxy = start_proxy().await;
    let mut socket = connect(proxy).await;
    hello(&mut socket).await;

    send(
        &mut socket,
        r#"{"topic":"room","action":"subscribe","_ref":"42"}"#,
    )
    .await;
    assert_eq!(
        next_text(&mut socket).await,
        r#"{"topic":"room","action":"subscribed","_ref":"42"}"#
    );
}

#[tokio::test]
async fn a_NON_PUBSUB_frame_goes_to_the_backend_and_is_answered_BY_NAME_when_there_is_none() {
    // Dropping it would be indistinguishable, from the client's side, from a
    // backend that never answered. This route names a backend (`primary`)
    // the test never configures — TypeScript's exact answer.
    let proxy = start_proxy().await;
    let mut socket = connect(proxy).await;
    hello(&mut socket).await;

    send(&mut socket, r#"{"_ref":"1","request":{"path":"/api"}}"#).await;
    assert_eq!(
        next_text(&mut socket).await,
        r#"{"error":"Unknown backend: primary"}"#
    );

    // A JSON object that is neither pub-sub nor RPC: a bare client message.
    send(&mut socket, r#"{"note":"for the backend"}"#).await;
    assert_eq!(
        next_text(&mut socket).await,
        r#"{"error":"Unknown backend: primary"}"#
    );
}

// ── across transports ─────────────────────────────────────────────────

#[tokio::test]
async fn a_publish_from_a_WEBSOCKET_reaches_an_SSE_subscriber() {
    // ⚠ The test that fails if framing ever moves back to the control plane's
    // send path. One publish, two transports: the SSE client must receive
    // `data: ...` and the WebSocket publisher must not have had to know that.
    let (proxy, control) = start_proxy_with_control().await;

    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let request = Request::builder()
        .uri(format!("http://{proxy}/"))
        .header("accept", "text/event-stream")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client.request(request).await.unwrap();
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut body = response.into_body();

    let sse_hello = next_event(&mut body).await;
    assert!(sse_hello.starts_with("data: {"), "SSE framing: {sse_hello}");
    let sse_id = field(&sse_hello, "connectionId");

    // An SSE connection has no channel to ask with, so it is subscribed through
    // the registry — which is what the `message` endpoint would do for it.
    assert!(
        control.subscribe(&sse_id, "room"),
        "the SSE connection is registered"
    );

    let mut ws_listener = connect(proxy).await;
    hello(&mut ws_listener).await;
    send(&mut ws_listener, r#"{"topic":"room","action":"subscribe"}"#).await;
    next_text(&mut ws_listener).await;

    let mut publisher = connect(proxy).await;
    hello(&mut publisher).await;
    send(
        &mut publisher,
        r#"{"topic":"room","body":"cross-transport"}"#,
    )
    .await;

    assert_eq!(
        next_text(&mut publisher).await,
        r#"{"topic":"room","action":"published","data":{"recipients":2}}"#,
        "one publish, both transports"
    );
    // The SAME message, framed two different ways.
    assert_eq!(
        next_text(&mut ws_listener).await,
        r#"{"topic":"room","body":"cross-transport"}"#
    );
    assert_eq!(
        next_event(&mut body).await,
        "data: {\"topic\":\"room\",\"body\":\"cross-transport\"}\n\n"
    );
}

#[tokio::test]
async fn a_backend_callback_reaches_an_SSE_client_with_SSE_framing() {
    // The other direction across the same split: the callback path does not
    // frame, so whichever transport the connection uses does.
    let (proxy, _control) = start_proxy_with_control().await;

    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let request = Request::builder()
        .uri(format!("http://{proxy}/"))
        .header("accept", "text/event-stream")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mut body = client.request(request).await.unwrap().into_body();

    let callback = field(&next_event(&mut body).await, "callbackUrl");
    post(callback, "two\nlines").await;

    // Multi-line payloads get a `data:` per line, or a conforming client
    // silently truncates at the newline.
    assert_eq!(next_event(&mut body).await, "data: two\ndata: lines\n\n");
}

// ── identity comes from the socket ────────────────────────────────────
//
// ⚠ Both of these were added because mutation testing found NOTHING caught a
// `handle_frame` that read `connectionId` out of the frame body and used it
// instead of the socket it arrived on. That is the 2.x hole in a new place: an
// id a client supplies is a claim, and the socket is the one thing it cannot
// choose. Every existing test used a single connection per assertion, so no
// test could tell the two apart.

#[tokio::test]
async fn a_frame_cannot_PUBLISH_as_another_connection() {
    let proxy = start_proxy().await;
    let mut victim = connect(proxy).await;
    let victim_id = field(&hello(&mut victim).await, "connectionId");
    let mut attacker = connect(proxy).await;
    hello(&mut attacker).await;

    send(&mut victim, r#"{"topic":"room","action":"subscribe"}"#).await;
    next_text(&mut victim).await;

    // The attacker publishes while asserting it IS the victim. Believing that
    // would exclude the victim as its own sender — so it would receive nothing.
    send(
        &mut attacker,
        &format!(r#"{{"topic":"room","connectionId":"{victim_id}"}}"#),
    )
    .await;

    assert_eq!(
        next_text(&mut attacker).await,
        r#"{"topic":"room","action":"published","data":{"recipients":1}}"#,
        "the claim was ignored: the author is the socket the frame arrived on"
    );
    assert!(next_text(&mut victim).await.contains("\"topic\":\"room\""));
}

#[tokio::test]
async fn a_frame_cannot_SUBSCRIBE_another_connection_to_a_topic() {
    // The same claim aimed the other way — putting somebody else on a topic
    // they never asked for, which is both a privacy leak and a way to push
    // traffic at a connection that cannot refuse it.
    let proxy = start_proxy().await;
    let mut victim = connect(proxy).await;
    let victim_id = field(&hello(&mut victim).await, "connectionId");
    let mut attacker = connect(proxy).await;
    hello(&mut attacker).await;

    send(
        &mut attacker,
        &format!(r#"{{"topic":"room","action":"subscribe","connectionId":"{victim_id}"}}"#),
    )
    .await;
    next_text(&mut attacker).await;

    // The attacker subscribed ITSELF, whatever it claimed. Publishing from the
    // victim proves it: the attacker receives, and the victim — had it been the
    // one subscribed — would have been excluded as the sender, leaving nobody.
    send(&mut victim, r#"{"topic":"room","body":"x"}"#).await;
    assert_eq!(
        next_text(&mut victim).await,
        r#"{"topic":"room","action":"published","data":{"recipients":1}}"#,
        "the attacker is on the topic, not the connection it named"
    );
    assert!(next_text(&mut attacker).await.contains("\"body\":\"x\""));
}

#[tokio::test]
async fn a_callback_that_is_NOT_JSON_arrives_wrapped_and_a_bad_signature_is_named() {
    let proxy = start_proxy().await;
    let mut socket = connect(proxy).await;
    let hello = hello(&mut socket).await;
    let url = field(&hello, "callbackUrl");
    let (status, _) = post_typed(url.clone(), "the payload", None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(
        next_text(&mut socket).await,
        r#"{"contentType":"application/octet-stream","data":"dGhlIHBheWxvYWQ="}"#
    );
    let (status, body) = post_typed(format!("{}x", url), "{}", Some("application/json")).await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::FORBIDDEN, r#"{"error":"Invalid signature"}"#)
    );
}

/// A gatecast client's request: it offers `gatecast.json.v1` (explicit
/// protocols, docs/TYPED-STREAMS.md), beside any credential already offered.
fn offer_json(request: impl tokio_tungstenite::tungstenite::client::IntoClientRequest) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    let mut request = request.into_client_request().unwrap();
    let offered = match request.headers().get("sec-websocket-protocol").and_then(|v| v.to_str().ok()) {
        Some(existing) => format!("{existing}, gatecast.json.v1"),
        None => "gatecast.json.v1".to_string(),
    };
    request.headers_mut().insert("sec-websocket-protocol", offered.parse().unwrap());
    request
}

// ── explicit protocols (docs/TYPED-STREAMS.md) ─────────────────────────

#[tokio::test]
async fn NO_PROTOCOL_offered_is_refused_400_naming_what_the_route_serves() {
    let proxy = start_proxy().await;
    for offered in [None, Some("other"), Some("bearer.x")] {
        let mut request = Request::builder()
            .uri(format!("http://{proxy}/"))
            .header("connection", "upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
        if let Some(offered) = offered {
            request = request.header("sec-websocket-protocol", offered);
        }
        let client: hyper_util::client::legacy::Client<_, Full<Bytes>> =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build_http();
        let response = client.request(request.body(Full::new(Bytes::new())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{offered:?}");
        let body = http_body_util::BodyExt::collect(response.into_body()).await.unwrap().to_bytes();
        assert_eq!(&body[..], br#"{"error":"Offer a WebSocket subprotocol this route serves","protocols":["gatecast.json.v1"]}"#);
    }
}

#[tokio::test]
async fn a_BINARY_frame_closes_1003_and_a_frame_that_is_NOT_A_JSON_OBJECT_closes_4400() {
    let proxy = start_proxy().await;
    for (frame, code, reason) in [
        (Message::Binary(br#"{"topic":"room","action":"subscribe"}"#.to_vec()), 1003u16, "gatecast.json.v1 carries text frames"),
        (Message::Text("not json".into()), 4400, "Invalid message: not a JSON object"),
        (Message::Text("[1,2]".into()), 4400, "Invalid message: not a JSON object"),
    ] {
        let mut socket = connect(proxy).await;
        hello(&mut socket).await;
        socket.send(frame).await.unwrap();
        let closed = loop {
            match tokio::time::timeout(Duration::from_secs(5), socket.next()).await.expect("closes") {
                Some(Ok(Message::Close(Some(close)))) => break close,
                Some(Ok(_)) => continue,
                other => panic!("expected a close, got {other:?}"),
            }
        };
        assert_eq!((u16::from(closed.code), closed.reason.to_string()), (code, reason.to_string()));
    }
}
