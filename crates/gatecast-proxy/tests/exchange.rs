//! Handing a request over as DATA (`ProxyConfig.delegate_exchange`): what the
//! receiving pipeline sees is the client's request — its head unchanged by
//! this hop, the real client address and the connection's facts — and what it
//! answers streams back, trailers and upgrades included. The JavaScript
//! receiver is tested through the native listener
//! (`packages/gatecast/test/native-listener.test.ts`).
#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::exchange::{self, Delegate, DelegateFuture, RequestHead};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig, UpstreamBody};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// What the delegate received, per request.
type Seen = Arc<Mutex<Vec<(RequestHead, usize)>>>;

/// A delegate that records the head, reads the body, and answers with a
/// streamed body and trailers — or, for an upgrade, plays Node's `ws`: writes
/// a 101 head onto a socket, then echoes.
struct Recording(Seen);

impl Delegate for Recording {
    fn exchange(&self, head: RequestHead, body: UpstreamBody, upgrade: Option<hyper::upgrade::OnUpgrade>) -> DelegateFuture {
        let seen = Arc::clone(&self.0);
        Box::pin(async move {
            let length = body.collect().await.map(|b| b.to_bytes().len()).unwrap_or(0);
            seen.lock().unwrap().push((head, length));
            if let Some(upgrade) = upgrade {
                let (near, mut far) = tokio::io::duplex(4096);
                tokio::spawn(async move {
                    far.write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: echo\r\nConnection: Upgrade\r\n\r\nready:").await.unwrap();
                    let mut buf = [0u8; 64];
                    while let Ok(n) = far.read(&mut buf).await {
                        if n == 0 || far.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
                return exchange::upgrade_over(near, upgrade).await;
            }
            let (sink, source) = gatecast_proxy::chunks::chunk_pipe(4);
            let trailers = Arc::new(Mutex::new(Some(exchange::header_map(&[("x-done".into(), "yes".into())]))));
            tokio::spawn(async move {
                sink.write(Bytes::from_static(b"from ")).await.unwrap();
                sink.write(Bytes::from_static(b"the delegate")).await.unwrap();
                sink.finish();
            });
            exchange::reply(200, &[("x-served-by".into(), "delegate".into())], source, trailers)
        })
    }
}

async fn start_backend() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|_req: Request<Incoming>| async {
                    Ok::<_, Infallible>(http::Response::builder().header("x-served-by", "backend").body(Full::new(Bytes::from_static(b"backend"))).unwrap())
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    addr
}

async fn start_proxy() -> (SocketAddr, Seen) {
    let backend = start_backend().await;
    let mut served = Route::new("served", ShouldHandle::path("/served"));
    served.backend = Some("primary".into());
    let mut hooked = Route::new("hooked", ShouldHandle::path("/hooked"));
    hooked.js_only = true;
    let set = PolicySet {
        filter: PathFilter::new(&[], &["/internal"], 404),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![served, hooked]),
        surfaces: Vec::new(),
        default_method: None,
    };
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    // `over_HTTP2_…` speaks plaintext HTTP/2 (prior knowledge), which is opt-in.
    config.h2c = true;
    config.policy = Some(Arc::new(set));
    config.backends = HashMap::from([("primary".to_string(), Backend::http(backend.to_string()))]);
    config.delegate_exchange = Some(Arc::new(Recording(Arc::clone(&seen))));
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    (addr, seen)
}

async fn send(proxy: SocketAddr, path: &str, body: &'static [u8]) -> (StatusCode, Option<String>, String) {
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let res = client
        .request(Request::post(format!("http://{proxy}{path}")).header("x-client", "c1").body(Full::new(Bytes::from_static(body))).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let who = res.headers().get("x-served-by").and_then(|v| v.to_str().ok()).map(str::to_string);
    let text = String::from_utf8_lossy(&res.into_body().collect().await.unwrap().to_bytes()).into_owned();
    (status, who, text)
}

#[tokio::test]
async fn a_HOOKED_route_is_handed_over_as_the_CLIENTS_request() {
    let (proxy, seen) = start_proxy().await;
    let (status, who, text) = send(proxy, "/hooked/x?q=1", b"twelve bytes").await;
    assert_eq!((status, who.as_deref(), text.as_str()), (StatusCode::OK, Some("delegate"), "from the delegate"));
    let seen = seen.lock().unwrap();
    let (head, length) = &seen[0];
    assert_eq!((head.method.as_str(), head.target.as_str(), *length), ("POST", "/hooked/x?q=1", 12));
    assert!(head.headers.iter().any(|(n, v)| n == "x-client" && v == "c1"));
    // ⚠ This hop added nothing: the receiving pipeline adds its own.
    assert!(!head.headers.iter().any(|(n, _)| n.starts_with("x-forwarded") || n == "forwarded"), "{:?}", head.headers);
    // ⚠ The client's address, not the listener's.
    let remote = head.connection.remote.expect("remote");
    assert!(remote.ip().is_loopback() && remote.port() != proxy.port(), "{remote}");
    assert_eq!(head.connection.protocol, "1.1");
    assert!(head.connection.tls.is_none());
    assert!(head.connection.local.is_some());
}

#[tokio::test]
async fn an_UNMATCHED_path_is_handed_over_and_a_SERVED_one_never_is() {
    let (proxy, seen) = start_proxy().await;
    assert_eq!(send(proxy, "/nowhere", b"").await.1.as_deref(), Some("delegate"));
    assert_eq!(send(proxy, "/served", b"").await.1.as_deref(), Some("backend"));
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn the_KILL_SWITCH_is_never_handed_over() {
    let (proxy, seen) = start_proxy().await;
    assert_eq!(send(proxy, "/internal/x", b"").await.0, StatusCode::NOT_FOUND);
    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn over_HTTP2_the_protocol_crosses_and_TRAILERS_come_back() {
    let (proxy, seen) = start_proxy().await;
    let client: Client<HttpConnector, Empty<Bytes>> = Client::builder(TokioExecutor::new()).http2_only(true).build(HttpConnector::new());
    let res = client.request(Request::get(format!("http://{proxy}/hooked")).body(Empty::new()).unwrap()).await.unwrap();
    let collected = res.into_body().collect().await.unwrap();
    assert_eq!(collected.trailers().and_then(|t| t.get("x-done")).map(|v| v.to_str().unwrap()), Some("yes"));
    assert_eq!(collected.to_bytes(), Bytes::from_static(b"from the delegate"));
    assert_eq!(seen.lock().unwrap()[0].0.connection.protocol, "2");
}

#[tokio::test]
async fn an_UPGRADE_is_relayed_byte_for_byte() {
    let (proxy, _) = start_proxy().await;
    let mut stream = TcpStream::connect(proxy).await.unwrap();
    stream
        .write_all(b"GET /hooked HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
        .await
        .unwrap();
    let mut got = Vec::new();
    let mut buf = [0u8; 256];
    while !String::from_utf8_lossy(&got).contains("ready:") {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "closed: {}", String::from_utf8_lossy(&got));
        got.extend_from_slice(&buf[..n]);
    }
    let text = String::from_utf8_lossy(&got).to_string();
    assert!(text.starts_with("HTTP/1.1 101"), "{text}");
    stream.write_all(b"ping").await.unwrap();
    let n = stream.read(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], b"ping");
}
