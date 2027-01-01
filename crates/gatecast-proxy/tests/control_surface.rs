//! Control-surface auth end to end — TypeScript's surface `auth` (which
//! replaced `publishAuth`) and the trusted `internal` surface: the gate runs
//! ahead of every control endpoint, a wrong method is 405 before it, and a
//! control path moved to another listener is refused (404) rather than
//! proxied. See PARITY-MESSAGING.md.

#![allow(non_snake_case)]

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::auth::AuthSelector;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::ControlPlane;
use gatecast_core::surfaces::SurfaceConfig;
use gatecast_proxy::handler::{start_server, ServerOptions};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, StatusCode};
use http_body_util::Full;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;

async fn listener(gate: Option<AuthSelector>, cidrs: &[&str]) -> SocketAddr {
    let mut route = Route::new("all", ShouldHandle::path("/"));
    route.messaging = true;
    let policy = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface {
            auth: gate,
            ..gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["publish".into(), "callback".into(), "message".into()])
        }],
        default_method: None,
    };
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(policy));
    config.control = Some(Arc::new(ControlPlane::new(
        gatecast_core::messaging::random_secret(),
        "/_proxy",
    )));
    config.internal_cidrs = cidrs.iter().map(|c| c.to_string()).collect();
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

async fn send(method: &str, url: String, headers: &[(&str, &str)]) -> StatusCode {
    send_body(method, url, headers, "{}").await
}

async fn send_body(method: &str, url: String, headers: &[(&str, &str)], body: &'static str) -> StatusCode {
    let mut request = Request::builder().method(method).uri(url);
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    client
        .request(request.body(Full::new(Bytes::from(body))).unwrap())
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn an_INTERNAL_surface_refuses_a_caller_without_provenance_with_403() {
    let proxy = listener(Some(AuthSelector::required("internal")), &[]).await;
    assert_eq!(
        send("POST", format!("http://{proxy}/_proxy/publish/t"), &[]).await,
        StatusCode::FORBIDDEN
    );
    // Asserting an identity proves nothing from outside.
    assert_eq!(
        send(
            "POST",
            format!("http://{proxy}/_proxy/publish/t"),
            &[("x-internal-principal", "alice")]
        )
        .await,
        StatusCode::FORBIDDEN
    );
    // A wrong method is 405 before the surface asks for anything.
    assert_eq!(
        send("GET", format!("http://{proxy}/_proxy/publish/t"), &[]).await,
        StatusCode::METHOD_NOT_ALLOWED
    );
}

#[tokio::test]
async fn a_caller_from_an_INTERNAL_network_passes_the_gate_and_may_publish() {
    let proxy = listener(Some(AuthSelector::required("internal")), &["private"]).await;
    assert_eq!(
        send("POST", format!("http://{proxy}/_proxy/publish/t"), &[]).await,
        StatusCode::ACCEPTED
    );
}

#[tokio::test]
async fn an_OPTIONAL_gate_admits_anonymously_but_connectionless_publish_still_needs_provenance() {
    let proxy = listener(Some(AuthSelector::optional(&["internal"])), &[]).await;
    assert_eq!(
        send("POST", format!("http://{proxy}/_proxy/publish/t"), &[]).await,
        StatusCode::FORBIDDEN
    );
    let open = listener(None, &[]).await;
    // No gate at all: the endpoint's own provenance check decides (where
    // TypeScript would serve it and warn at startup).
    assert_eq!(
        send("POST", format!("http://{open}/_proxy/publish/t"), &[]).await,
        StatusCode::FORBIDDEN
    );
}

/// Everything else is proxied — so a moved control path that were NOT refused
/// would reach the (dead) upstream and come back 503, not 404.
struct CatchAll;

#[async_trait::async_trait]
impl gatecast_proxy::handler::RouteHandler for CatchAll {
    fn name(&self) -> &str {
        "all"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/")
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[tokio::test]
async fn a_TRUSTED_surface_takes_publish_and_callback_and_the_main_listener_refuses_them() {
    let (main, internal) = (free_port(), free_port());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let options = ServerOptions {
        port: main,
        handlers: vec![Arc::new(CatchAll)],
        backends: std::collections::HashMap::new(),
        default_backend: Backend::http("127.0.0.1:1"),
        policy: None,
        delegate: None,
        control: Some(Arc::new(ControlPlane::new(
            gatecast_core::messaging::random_secret(),
            "/_",
        ))),
        oidc: None,
        internal_cidrs: Vec::new(),
        allowed_origins: Vec::new(),
        origin_required: false,
        // Explicit, because `publish` is only DERIVED with a transport.
        surfaces: vec![
            SurfaceConfig {
                name: "public".into(),
                proxy: true,
                endpoints: Some(vec!["message".into()]),
                ..SurfaceConfig::default()
            },
            SurfaceConfig {
                name: "internal".into(),
                port: Some(internal),
                auth: Some(AuthSelector::required("internal")),
                trusted: true,
                endpoints: Some(vec!["publish".into(), "callback".into()]),
                ..SurfaceConfig::default()
            },
        ],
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
    let server = tokio::spawn(start_server(options, async {
        let _ = stopped.await;
    }));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // Moved: refused on the main listener, never forwarded upstream.
    assert_eq!(
        send(
            "POST",
            format!("http://127.0.0.1:{main}/_/publish/t"),
            &[]
        )
        .await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(
            "POST",
            format!("http://127.0.0.1:{main}/_/callback/c/sig"),
            &[]
        )
        .await,
        StatusCode::NOT_FOUND
    );
    // Served on the trusted one, admitted by provenance.
    assert_eq!(
        send(
            "POST",
            format!("http://127.0.0.1:{internal}/_/publish/t"),
            &[]
        )
        .await,
        StatusCode::ACCEPTED
    );
    // The browser-facing endpoint stays on main; the trusted surface does not serve it.
    // A pub-sub action for an unknown connection is answered (an error reply),
    // where a relocated path would be a bare 404.
    assert_eq!(
        send_body("POST", format!("http://127.0.0.1:{main}/_/message/c"), &[], r#"{"topic":"t","action":"subscribe"}"#).await,
        StatusCode::OK
    );
    // ...and the main listener does proxy everything else.
    assert_eq!(
        send("GET", format!("http://127.0.0.1:{main}/anything"), &[]).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Proxied traffic is not served by a control-only surface.
    assert_eq!(
        send("GET", format!("http://127.0.0.1:{internal}/anything"), &[]).await,
        StatusCode::NOT_FOUND
    );

    let _ = stop.send(());
    server.await.unwrap().unwrap();
}

/// A messaging route, so a connection can be opened and its URLs read.
struct Rooms;

#[async_trait::async_trait]
impl gatecast_proxy::handler::RouteHandler for Rooms {
    fn name(&self) -> &str {
        "rooms"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/rooms")
    }
    fn messaging(&self) -> bool {
        true
    }
}

/// The first SSE frame on `url` — the connection's details.
async fn first_event(url: String) -> String {
    use http_body_util::BodyExt;
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let request = Request::builder().uri(url).header("accept", "text/event-stream").body(Full::new(Bytes::new())).unwrap();
    let mut body = client.request(request).await.unwrap().into_body();
    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame()).await.unwrap().unwrap().unwrap();
    String::from_utf8_lossy(frame.data_ref().unwrap()).into_owned()
}

#[tokio::test]
async fn ANY_number_of_surfaces_each_with_its_own_port_prefix_trust_and_auth() {
    // TypeScript's `surfaces` beyond the old main + one trusted pair: two
    // dedicated ports, plus a second prefix sharing the main one.
    let (main, ingest, hooks) = (free_port(), free_port(), free_port());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let surface = |name: &str, port: Option<u16>, prefix: &str, endpoints: &[&str]| SurfaceConfig {
        name: name.into(),
        port,
        prefix: Some(prefix.into()),
        endpoints: Some(endpoints.iter().map(|e| e.to_string()).collect()),
        ..SurfaceConfig::default()
    };
    let options = ServerOptions {
        port: main,
        handlers: vec![Arc::new(Rooms), Arc::new(CatchAll)],
        backends: std::collections::HashMap::new(),
        default_backend: Backend::http("127.0.0.1:1"),
        policy: None,
        delegate: None,
        control: Some(Arc::new(ControlPlane::new(gatecast_core::messaging::random_secret(), "/_proxy"))),
        oidc: None,
        internal_cidrs: Vec::new(),
        allowed_origins: Vec::new(),
        origin_required: false,
        surfaces: vec![
            SurfaceConfig { proxy: true, ..surface("public", None, "/_proxy", &["message"]) },
            SurfaceConfig {
                trusted: true,
                auth: Some(AuthSelector::required("internal")),
                ..surface("ingest", Some(ingest), "/_ingest", &["publish"])
            },
            surface("hooks", Some(hooks), "/_hooks/", &["callback"]),
            SurfaceConfig { auth: Some(AuthSelector::required("internal")), ..surface("ops", None, "/_ops", &["config"]) },
        ],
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
    let server = tokio::spawn(start_server(options, async {
        let _ = stopped.await;
    }));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let at = |port: u16, path: &str| format!("http://127.0.0.1:{port}{path}");

    // Each endpoint where its surface put it — and refused (never proxied)
    // from every other port.
    assert_eq!(send("POST", at(ingest, "/_ingest/publish/t"), &[]).await, StatusCode::ACCEPTED, "trusted + internal");
    assert_eq!(send("POST", at(main, "/_ingest/publish/t"), &[]).await, StatusCode::NOT_FOUND);
    assert_eq!(send("POST", at(hooks, "/_ingest/publish/t"), &[]).await, StatusCode::NOT_FOUND);
    // A control-only port hosts nothing else, whatever its shape.
    assert_eq!(send("POST", at(ingest, "/_proxy/publish/t"), &[]).await, StatusCode::NOT_FOUND);
    assert_eq!(send("GET", at(hooks, "/anything"), &[]).await, StatusCode::NOT_FOUND);
    // The callback surface: its prefix normalised, the signature checked there.
    assert_eq!(send("POST", at(hooks, "/_hooks/callback/c/sig"), &[]).await, StatusCode::FORBIDDEN);
    assert_eq!(send("POST", at(main, "/_hooks/callback/c/sig"), &[]).await, StatusCode::NOT_FOUND);
    // A second surface on the MAIN port, with its own auth: untrusted, no
    // internal network, so its gate refuses.
    assert_eq!(send("GET", at(main, "/_ops/config"), &[]).await, StatusCode::FORBIDDEN);
    // Everything else on main is proxied (to the dead upstream).
    assert_eq!(send("GET", at(main, "/anything"), &[]).await, StatusCode::SERVICE_UNAVAILABLE);

    // A connection is handed URLs naming the surfaces that serve them: the
    // callback's port and prefix, the message endpoint's.
    let details = first_event(at(main, "/rooms")).await;
    assert!(details.contains(&format!(":{hooks}/_hooks/callback/")), "{details}");
    assert!(details.contains(&format!(":{main}/_proxy/message/")), "{details}");

    let _ = stop.send(());
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_configuration_that_cannot_mean_anything_REFUSES_to_start() {
    // Two proxying surfaces: TypeScript throws, so this must not serve.
    let mut options = ServerOptions {
        port: free_port(),
        handlers: Vec::new(),
        backends: std::collections::HashMap::new(),
        default_backend: Backend::http("127.0.0.1:1"),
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
    options.surfaces = vec![
        SurfaceConfig { name: "a".into(), proxy: true, ..SurfaceConfig::default() },
        SurfaceConfig { name: "b".into(), proxy: true, ..SurfaceConfig::default() },
    ];
    let err = start_server(options, async {}).await.unwrap_err();
    assert!(err.to_string().contains("all set `proxy: true`"), "{err}");
}
