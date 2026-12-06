//! A connection keeps only the handshake headers the server ALLOWLISTS —
//! TypeScript's `connectionMetadata.headers`. A connection lives for hours and
//! its `ConnectionInfo` reaches every hook, so "all headers" would carry
//! cookies and tokens around for its lifetime.

#![allow(non_snake_case)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::handler::{ConnectionInfo, RouteHandler};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use futures_util::StreamExt;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

/// What each `on_connected` saw.
type Seen = Arc<Mutex<Vec<Option<Vec<(String, String)>>>>>;

struct Recorder(Seen);

#[async_trait::async_trait]
impl RouteHandler for Recorder {
    fn name(&self) -> &str {
        "live"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/")
    }
    async fn on_connected(&self, info: &ConnectionInfo) {
        self.0.lock().unwrap().push(info.headers.clone());
    }
}

async fn connected_headers(allowlist: &[&str]) -> Option<Vec<(String, String)>> {
    let mut route = Route::new("live", ShouldHandle::path("/"));
    route.messaging = true;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.control = Some(Arc::new(ControlPlane::new(
        gatecast_core::messaging::random_secret(),
        "/_proxy",
    )));
    config.handlers = vec![Arc::new(Recorder(Arc::clone(&seen)))];
    config.connection_headers = allowlist.iter().map(|h| h.to_string()).collect();
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());

    let mut request = format!("ws://{addr}/").into_client_request().unwrap();
    request
        .headers_mut()
        .insert("x-tenant", "t1".parse().unwrap());
    request
        .headers_mut()
        .insert("cookie", "session=secret".parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(offer_json(request)).await.unwrap();
    let _hello = socket.next().await;
    for _ in 0..100 {
        if let Some(headers) = seen.lock().unwrap().first() {
            return headers.clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("on_connected never ran");
}

#[tokio::test]
async fn only_ALLOWLISTED_headers_are_kept_and_none_without_a_list() {
    assert_eq!(
        connected_headers(&["x-tenant", "x-absent"]).await,
        Some(vec![("x-tenant".to_string(), "t1".to_string())])
    );
    assert_eq!(connected_headers(&[]).await, None);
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
