//! A client message that is not pub-sub goes to the backend — TypeScript's
//! `handleClientMessage` and the RPC half of `ws.ts`: a bare message is POSTed
//! to the connection's path and the reply pushed; an RPC envelope is
//! correlated, capped, timed out and carries the connection's principal —
//! never one the client wrote. See PARITY-MESSAGING.md.

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::handler::{ClientMessageContext, MessageOverride, RouteHandler};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use futures_util::{SinkExt, StreamExt};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

/// Echoes what it was sent as JSON; `/slow` takes 600ms.
async fn echo_backend() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|req: Request<Incoming>| async move {
                    let (parts, body) = req.into_parts();
                    if parts.uri.path() == "/slow" {
                        tokio::time::sleep(Duration::from_millis(600)).await;
                    }
                    let body = body.collect().await.unwrap().to_bytes();
                    let headers: serde_json::Map<String, serde_json::Value> = parts
                        .headers
                        .iter()
                        .map(|(k, v)| {
                            (
                                k.to_string(),
                                serde_json::Value::String(v.to_str().unwrap_or("").into()),
                            )
                        })
                        .collect();
                    let echo = serde_json::json!({
                        "method": parts.method.as_str(),
                        "path": parts.uri.path_and_query().map(|p| p.as_str()).unwrap_or("/"),
                        "headers": headers,
                        "body": String::from_utf8_lossy(&body),
                    });
                    Ok::<_, Infallible>(
                        http::Response::builder()
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(echo.to_string())))
                            .unwrap(),
                    )
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    addr
}

/// `/rooms` forwards to `api`; `/redirect`'s `on_message` sends everything to `/elsewhere`.
struct Redirect;

#[async_trait::async_trait]
impl RouteHandler for Redirect {
    fn name(&self) -> &str {
        "redirect"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/redirect")
    }
    async fn on_message(&self, _ctx: &ClientMessageContext) -> Option<MessageOverride> {
        Some(MessageOverride {
            path: Some("/elsewhere".into()),
            ..MessageOverride::default()
        })
    }
}

struct Plain;

#[async_trait::async_trait]
impl RouteHandler for Plain {
    fn name(&self) -> &str {
        "rooms"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/rooms")
    }
}

async fn proxy(backend: SocketAddr, max_in_flight: u32, timeout_ms: u32) -> SocketAddr {
    let mut rooms = Route::new("rooms", ShouldHandle::path("/rooms"));
    rooms.messaging = true;
    rooms.backend = Some("api".into());
    // Authenticated by provenance, so the connection HAS a principal.
    rooms.auth = Some(gatecast_core::auth::AuthSelector::required("internal"));
    let mut redirect = Route::new("redirect", ShouldHandle::path("/redirect"));
    redirect.messaging = true;
    redirect.backend = Some("api".into());
    let mut nowhere = Route::new("nowhere", ShouldHandle::path("/nowhere"));
    nowhere.messaging = true;
    let policy = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![rooms, redirect, nowhere]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["message".into()])],
        default_method: None,
    };
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(policy));
    config.control = Some(Arc::new(ControlPlane::new(
        gatecast_core::messaging::random_secret(),
        "/_proxy",
    )));
    config.handlers = vec![Arc::new(Plain), Arc::new(Redirect)];
    config.backends = HashMap::from([("api".to_string(), Backend::http(backend.to_string()))]);
    config.internal_cidrs = gatecast_core::net::expand_rules(&["private".to_string()]);
    config.rpc_limits = gatecast_core::rpc::RpcLimits {
        max_in_flight,
        timeout_ms,
    };
    config.claims_header = Some("proxy-claims".into());
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(url: String, principal: Option<&str>) -> Socket {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = url.into_client_request().unwrap();
    if let Some(p) = principal {
        request
            .headers_mut()
            .insert("x-internal-principal", p.parse().unwrap());
    }
    let (mut socket, _) = tokio_tungstenite::connect_async(offer_json(request)).await.unwrap();
    let _hello = socket.next().await.unwrap().unwrap();
    socket
}

async fn next_json(socket: &mut Socket) -> serde_json::Value {
    let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("a frame")
        .unwrap()
        .unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}

#[tokio::test]
async fn a_BARE_message_is_posted_to_the_connections_path_and_the_reply_pushed() {
    let proxy = proxy(echo_backend().await, 32, 30_000).await;
    let mut socket = connect(format!("ws://{proxy}/rooms?x=1"), Some("alice")).await;
    socket
        .send(Message::Text(r#"{"hello":"backend"}"#.into()))
        .await
        .unwrap();
    let echo = next_json(&mut socket).await;
    assert_eq!(echo["method"], "POST");
    assert_eq!(echo["path"], "/rooms?x=1");
    assert_eq!(echo["body"], r#"{"hello":"backend"}"#);
    assert_eq!(echo["headers"]["content-type"], "application/json");
    // A bare message carries no principal header, as in TypeScript.
    assert!(echo["headers"].get("proxy-principal-id").is_none());
}

#[tokio::test]
async fn an_RPC_is_correlated_and_carries_the_VERIFIED_principal_never_the_clients() {
    let proxy = proxy(echo_backend().await, 32, 30_000).await;
    let mut socket = connect(format!("ws://{proxy}/rooms"), Some("alice")).await;
    let rpc = r#"{"_ref":"a1","request":{"method":"PUT","path":"/v1/docs/42","headers":{"proxy-principal-id":"mallory","Proxy-Claims":"{}","x-trace":"t"},"body":{"k":1}}}"#;
    socket.send(Message::Text(rpc.into())).await.unwrap();
    let frame = next_json(&mut socket).await;
    assert_eq!(frame["_ref"], "a1");
    assert_eq!(frame["response"]["status"], 200);
    let echo = &frame["response"]["body"];
    assert_eq!(echo["method"], "PUT");
    assert_eq!(echo["path"], "/v1/docs/42");
    assert_eq!(echo["body"], r#"{"k":1}"#);
    assert_eq!(echo["headers"]["x-trace"], "t");
    assert_eq!(echo["headers"]["proxy-principal-id"], "alice");
    // The verified claims, not the client's `{}`.
    let claims: serde_json::Value =
        serde_json::from_str(echo["headers"]["proxy-claims"].as_str().unwrap()).unwrap();
    assert_eq!(claims["matchedBy"], "network");
}

#[tokio::test]
async fn with_NO_principal_a_client_supplied_principal_header_is_dropped() {
    let proxy = proxy(echo_backend().await, 32, 30_000).await;
    let mut socket = connect(format!("ws://{proxy}/redirect"), None).await;
    let rpc = r#"{"_ref":"a1","request":{"path":"/x","headers":{"Proxy-Principal-Id":"mallory"}}}"#;
    socket.send(Message::Text(rpc.into())).await.unwrap();
    let frame = next_json(&mut socket).await;
    assert!(
        frame["response"]["body"]["headers"]
            .get("proxy-principal-id")
            .is_none(),
        "{frame}"
    );
}

#[tokio::test]
async fn an_RPC_times_out_with_504_and_the_IN_FLIGHT_cap_answers_429() {
    let proxy = proxy(echo_backend().await, 1, 300).await;
    let mut socket = connect(format!("ws://{proxy}/rooms"), Some("alice")).await;
    socket
        .send(Message::Text(
            r#"{"_ref":"slow","request":{"path":"/slow"}}"#.into(),
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    socket
        .send(Message::Text(
            r#"{"_ref":"second","request":{"path":"/x"}}"#.into(),
        ))
        .await
        .unwrap();
    let first = next_json(&mut socket).await;
    assert_eq!(first["_ref"], "second");
    assert_eq!(first["error"]["status"], 429);
    assert_eq!(
        first["error"]["message"],
        "too many requests in flight on this connection (limit 1)"
    );
    let second = next_json(&mut socket).await;
    assert_eq!(second["_ref"], "slow");
    assert_eq!(second["error"]["status"], 504);
    assert_eq!(
        second["error"]["message"],
        "backend did not respond within 300ms"
    );
}

#[tokio::test]
async fn ON_MESSAGE_redirects_the_forward_and_an_UNKNOWN_backend_is_named() {
    let proxy = proxy(echo_backend().await, 32, 30_000).await;
    let mut socket = connect(format!("ws://{proxy}/redirect"), None).await;
    socket
        .send(Message::Text(r#"{"note":"redirected"}"#.into()))
        .await
        .unwrap();
    let echo = next_json(&mut socket).await;
    assert_eq!(echo["path"], "/elsewhere");
    assert_eq!(echo["body"], r#"{"note":"redirected"}"#);

    let mut nowhere = connect(format!("ws://{proxy}/nowhere"), None).await;
    nowhere.send(Message::Text("{}".into())).await.unwrap();
    assert_eq!(
        next_json(&mut nowhere).await,
        serde_json::json!({"error": "Unknown backend: default"})
    );
}

#[tokio::test]
async fn an_SSE_clients_message_is_forwarded_with_202_and_the_reply_pushed() {
    let proxy = proxy(echo_backend().await, 32, 30_000).await;
    let client: hyper_util::client::legacy::Client<_, Full<Bytes>> =
        hyper_util::client::legacy::Client::builder(TokioExecutor::new()).build_http();
    let open = Request::builder()
        .uri(format!("http://{proxy}/rooms"))
        .header("accept", "text/event-stream")
        .header("x-internal-principal", "alice")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mut stream = client.request(open).await.unwrap().into_body();
    let first = stream.frame().await.unwrap().unwrap().into_data().unwrap();
    let details: serde_json::Value = serde_json::from_str(
        String::from_utf8_lossy(&first)
            .trim()
            .trim_start_matches("data: "),
    )
    .unwrap();
    let message_url = details["messageUrl"].as_str().unwrap().to_string();

    let post = Request::builder()
        .method("POST")
        .uri(&message_url)
        .header("content-type", "application/json")
        .header("proxy-principal-id", "mallory")
        .body(Full::new(Bytes::from(r#"{"note":1}"#)))
        .unwrap();
    let response = client.request(post).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let pushed = stream.frame().await.unwrap().unwrap().into_data().unwrap();
    let echo: serde_json::Value = serde_json::from_str(
        String::from_utf8_lossy(&pushed)
            .trim()
            .trim_start_matches("data: "),
    )
    .unwrap();
    assert_eq!(echo["path"], "/rooms");
    assert_eq!(echo["body"], r#"{"note":1}"#);
    // ⚠ The POST's own copy of the principal header never reaches the backend.
    assert!(
        echo["headers"].get("proxy-principal-id").is_none(),
        "{echo}"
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
