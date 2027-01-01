//! `start_server`'s listeners and options that TypeScript's `startServer`
//! has: HTTP/3 (QUIC) with `Alt-Svc`, `strip_prefix`, a STUN listener, and
//! `ConnectionInfo::subscribe` in `on_connected`.

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use gatecast_core::route::ShouldHandle;
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::handler::{start_server, ConnectionInfo, Http3Settings, RouteHandler, ServerOptions};
use gatecast_proxy::stun::StunOptions;
use gatecast_proxy::Backend;
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

/// A backend that answers with the path it was sent.
async fn start_backend() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|req: Request<Incoming>| async move {
                    let path = req.uri().path_and_query().map(|p| p.as_str().to_string()).unwrap_or_default();
                    Ok::<_, Infallible>(http::Response::new(http_body_util::Full::new(Bytes::from(format!("path={path}")))))
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    addr
}

fn free_tcp_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn free_udp_port() -> u16 {
    std::net::UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct All;

#[async_trait::async_trait]
impl RouteHandler for All {
    fn name(&self) -> &str {
        "all"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/")
    }
    fn backend(&self) -> Option<&str> {
        Some("primary")
    }
}

/// A messaging route whose `on_connected` subscribes the connection itself —
/// TypeScript's `info.subscribe(topic)`.
struct SelfSubscribing {
    added: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl RouteHandler for SelfSubscribing {
    fn name(&self) -> &str {
        "rooms"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/rooms")
    }
    fn messaging(&self) -> bool {
        true
    }
    fn hook_mask(&self) -> u8 {
        gatecast_proxy::handler::hook::CONNECTED
    }
    async fn on_connected(&self, info: &ConnectionInfo) {
        self.added.store(info.subscribe("user.alice"), Ordering::SeqCst);
    }
}

fn options(port: u16, backend: SocketAddr, handlers: Vec<Arc<dyn RouteHandler>>) -> ServerOptions {
    let mut backends = HashMap::new();
    backends.insert("primary".to_string(), Backend::http(backend.to_string()));
    ServerOptions {
        port,
        handlers,
        backends,
        default_backend: Backend::http(backend.to_string()),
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
    }
}

async fn serve(options: ServerOptions) -> SocketAddr {
    let port = options.port;
    tokio::spawn(async move {
        if let Err(why) = start_server(options, std::future::pending::<()>()).await {
            panic!("start_server: {why}");
        }
    });
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    format!("127.0.0.1:{port}").parse().unwrap()
}

async fn http_get(proxy: SocketAddr, path: &str) -> (StatusCode, String) {
    let client: hyper_util::client::legacy::Client<_, Empty<Bytes>> =
        hyper_util::client::legacy::Client::builder(TokioExecutor::new()).build(hyper_util::client::legacy::connect::HttpConnector::new());
    let response = client.request(Request::builder().uri(format!("http://{proxy}{path}")).body(Empty::new()).unwrap()).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn strip_prefix_is_removed_before_forwarding() {
    let backend = start_backend().await;
    let mut opts = options(free_tcp_port(), backend, vec![Arc::new(All)]);
    opts.strip_prefix = Some("/api".into());
    let proxy = serve(opts).await;
    assert_eq!(http_get(proxy, "/api/v1/docs?x=1").await, (StatusCode::OK, "path=/v1/docs?x=1".to_string()));
    // A path without the prefix is forwarded as it is.
    assert_eq!(http_get(proxy, "/v1/docs").await, (StatusCode::OK, "path=/v1/docs".to_string()));
}

#[tokio::test]
async fn a_STUN_listener_answers_a_binding_request_with_the_callers_address() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let backend = start_backend().await;
    let stun_port = free_udp_port();
    let mut opts = options(free_tcp_port(), backend, vec![Arc::new(All)]);
    opts.stun = Some(StunOptions { port: stun_port, host: Some("127.0.0.1".into()) });
    serve(opts).await;

    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    // A Binding request: type 0x0001, no attributes, the magic cookie, a transaction id.
    let mut request = vec![0x00, 0x01, 0x00, 0x00, 0x21, 0x12, 0xa4, 0x42];
    request.extend_from_slice(&[7; 12]);
    socket.send_to(&request, ("127.0.0.1", stun_port)).await.unwrap();
    let mut buf = [0u8; 512];
    let (len, _) = tokio::time::timeout(Duration::from_secs(3), socket.recv_from(&mut buf)).await.expect("a STUN answer").unwrap();
    let expected = gatecast_core::stun::binding_response(&request, "127.0.0.1".parse().unwrap(), socket.local_addr().unwrap().port()).unwrap();
    assert_eq!(&buf[..len], expected.as_slice());
    assert_eq!(u16::from_be_bytes([buf[0], buf[1]]), 0x0101, "a Binding success response");
}

fn test_cert() -> (String, String, rustls::pki_types::CertificateDer<'static>) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    (certified.cert.pem(), certified.key_pair.serialize_pem(), certified.cert.der().clone())
}

/// GET over TLS on TCP; the status and the `Alt-Svc` header.
async fn https_get(proxy: SocketAddr, cert: rustls::pki_types::CertificateDer<'static>) -> (StatusCode, Option<String>) {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let tls = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(tls));
    let tcp = tokio::net::TcpStream::connect(proxy).await.unwrap();
    let stream = connector.connect("localhost".try_into().unwrap(), tcp).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(conn);
    let response = sender.send_request(Request::builder().uri("/x").header("host", "localhost").body(Empty::<Bytes>::new()).unwrap()).await.unwrap();
    (response.status(), response.headers().get("alt-svc").map(|v| v.to_str().unwrap().to_string()))
}

async fn h3_get(addr: SocketAddr, cert: rustls::pki_types::CertificateDer<'static>, path: &str) -> (StatusCode, String) {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let cfg = quinn::ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap()));
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(cfg);
    let conn = endpoint.connect(addr, "localhost").unwrap().await.unwrap();
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(conn)).await.unwrap();
    let drive = tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });
    let mut stream = send_request.send_request(Request::builder().uri(format!("https://localhost{path}")).body(()).unwrap()).await.unwrap();
    stream.finish().await.unwrap();
    let response = stream.recv_response().await.unwrap();
    let status = response.status();
    let mut body = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await.unwrap() {
        use bytes::Buf;
        body.extend_from_slice(chunk.copy_to_bytes(chunk.remaining()).as_ref());
    }
    drop(send_request);
    drive.abort();
    endpoint.wait_idle().await;
    (status, String::from_utf8(body).unwrap())
}

#[tokio::test]
async fn HTTP3_is_served_on_the_advertised_port_and_advertised_on_TCP() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let backend = start_backend().await;
    let (cert, key, der) = test_cert();
    let h3_port = free_udp_port();
    let mut opts = options(free_tcp_port(), backend, vec![Arc::new(All)]);
    opts.tls = Some(gatecast_proxy::tls::TlsOptions { cert, key, client_ca: Vec::new(), client_cert: None, alpn: None });
    // `port` alone: advertised AND bound (TypeScript's `http3Port`).
    opts.http3 = Some(Http3Settings { port: Some(h3_port), alt_svc_max_age: Some(60), ..Default::default() });
    let proxy = serve(opts).await;

    let (status, alt_svc) = https_get(proxy, der.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(alt_svc.as_deref(), Some(format!("h3=\":{h3_port}\"; ma=60").as_str()));
    let (status, body) = h3_get(format!("127.0.0.1:{h3_port}").parse().unwrap(), der, "/over/quic").await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "path=/over/quic"));
}

#[tokio::test]
async fn HTTP3_binds_http3_bind_port_while_advertising_the_load_balancers_port() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let backend = start_backend().await;
    let (cert, key, der) = test_cert();
    let bind = free_udp_port();
    let mut opts = options(free_tcp_port(), backend, vec![Arc::new(All)]);
    opts.tls = Some(gatecast_proxy::tls::TlsOptions { cert, key, client_ca: Vec::new(), client_cert: None, alpn: None });
    opts.http3 = Some(Http3Settings { bind_port: Some(bind), ..Default::default() });
    let proxy = serve(opts).await;

    let (_, alt_svc) = https_get(proxy, der.clone()).await;
    assert_eq!(alt_svc.as_deref(), Some("h3=\":443\"; ma=86400"), "the default advertised port and lifetime");
    let (status, _) = h3_get(format!("127.0.0.1:{bind}").parse().unwrap(), der, "/").await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn HTTP3_without_TLS_refuses_to_start() {
    let backend = start_backend().await;
    let mut opts = options(free_tcp_port(), backend, vec![Arc::new(All)]);
    opts.http3 = Some(Http3Settings::default());
    let why = start_server(opts, std::future::pending::<()>()).await.unwrap_err();
    assert!(why.to_string().contains("HTTP/3 mandates TLS"), "{why}");
}

#[tokio::test]
async fn on_connected_subscribes_the_connection_through_its_ConnectionInfo() {
    let backend = start_backend().await;
    let added = Arc::new(AtomicBool::new(false));
    let mut opts = options(free_tcp_port(), backend, vec![Arc::new(SelfSubscribing { added: Arc::clone(&added) })]);
    opts.control = Some(Arc::new(ControlPlane::new(gatecast_core::messaging::random_secret(), "/_")));
    let proxy = serve(opts).await;

    let offer = |url: String| {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut request = url.into_client_request().unwrap();
        request.headers_mut().insert("sec-websocket-protocol", "gatecast.json.v1".parse().unwrap());
        request
    };
    let (mut alice, _) = tokio_tungstenite::connect_async(offer(format!("ws://{proxy}/rooms"))).await.unwrap();
    let _hello = alice.next().await.unwrap().unwrap();
    let (mut bob, _) = tokio_tungstenite::connect_async(offer(format!("ws://{proxy}/rooms"))).await.unwrap();
    let _hello = bob.next().await.unwrap().unwrap();
    // `on_connected` runs after the greeting, off the request path.
    for _ in 0..50 {
        if added.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(added.load(Ordering::SeqCst), "subscribe added the pattern");

    // alice never asked; her route subscribed her. bob's publish reaches her.
    bob.send(Message::text(r#"{"topic":"user.alice","data":{"n":1},"_ref":"p"}"#)).await.unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let Message::Text(text) = alice.next().await.unwrap().unwrap() else { continue };
            if text.contains("\"n\":1") {
                return text.to_string();
            }
        }
    })
    .await
    .expect("alice receives the publish on the topic her route subscribed her to");
    assert!(frame.contains("user.alice"), "{frame}");
}

#[test]
fn a_detached_ConnectionInfo_subscribes_nothing() {
    let info = ConnectionInfo::new("c1", "http://x/_/callback/c1/sig", None, None);
    assert!(!info.subscribe("t"));
    info.unsubscribe("t");
}

#[test]
fn the_bound_and_advertised_ports_follow_TypeScript() {
    let s = |port: Option<u16>, bind_port: Option<u16>| Http3Settings { port, bind_port, ..Default::default() };
    assert_eq!(s(None, None).bind_port(3000), 3000);
    assert_eq!(s(None, None).advertised_port(), 443);
    assert_eq!(s(Some(4433), None).bind_port(3000), 4433);
    assert_eq!(s(Some(4433), None).advertised_port(), 4433);
    assert_eq!(s(Some(443), Some(3000)).bind_port(8080), 3000);
    assert_eq!(s(Some(443), Some(3000)).advertised_port(), 443);
    assert_eq!(s(None, None).alt_svc_max_age(), 86_400);
}
