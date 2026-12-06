#![cfg(feature = "http3")]
//! HTTP/3 traffic reaching a real backend.
//!
//! The transport itself is covered in `gatecast-http3`; this is about the hop after
//! it — that an H3 request is rewritten, forwarded over TCP, and the backend's
//! answer returned to the QUIC client.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_proxy::{Backend, H3Proxy, Http3Server, ProxyConfig};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

async fn echo(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    if req.uri().path() == "/gone" {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::new()))
            .unwrap());
    }
    let path = req.uri().path().to_string();
    let host = req
        .headers()
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("<none>")
        .to_string();
    let version = format!("{:?}", req.version());
    let header = |n: &str| {
        req.headers()
            .get(n)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("<none>")
            .to_string()
    };
    let (token, delegated_for) = (header("x-dp-delegate-token"), header("x-dp-delegate-for"));
    let body = req
        .into_body()
        .collect()
        .await
        .map(|b| b.to_bytes())
        .unwrap_or_default();
    let reported = format!(
        r#"{{"path":"{path}","host":"{host}","proto":"{version}","token":"{token}","for":"{delegated_for}","body":"{}"}}"#,
        String::from_utf8_lossy(&body),
    );
    Ok(Response::builder()
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(reported)))
        .unwrap())
}

async fn start_backend() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            tokio::spawn(async move {
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), hyper::service::service_fn(echo))
                    .await;
            });
        }
    });
    addr
}

fn test_cert() -> (
    Vec<rustls::pki_types::CertificateDer<'static>>,
    rustls::pki_types::PrivateKeyDer<'static>,
) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert = certified.cert.der().clone();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
    (vec![cert], key.into())
}

async fn h3_get(
    addr: SocketAddr,
    cert: rustls::pki_types::CertificateDer<'static>,
    path: &str,
) -> (StatusCode, String) {
    h3_get_with(addr, cert, path, &[]).await
}

async fn h3_get_with(
    addr: SocketAddr,
    cert: rustls::pki_types::CertificateDer<'static>,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, String) {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let cfg = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
    ));
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(cfg);

    let conn = endpoint.connect(addr, "localhost").unwrap().await.unwrap();
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(conn))
        .await
        .unwrap();
    let drive = tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });

    let mut req = Request::builder().uri(format!("https://localhost{path}"));
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let req = req.body(()).unwrap();
    let mut stream = send_request.send_request(req).await.unwrap();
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

async fn start_h3_proxy(
    backend: SocketAddr,
) -> (SocketAddr, rustls::pki_types::CertificateDer<'static>) {
    let (certs, key) = test_cert();
    let cert_for_client = certs[0].clone();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).unwrap();
    let addr = server.local_addr();
    let proxy = H3Proxy::new(ProxyConfig::new(Backend::http(backend.to_string())));
    tokio::spawn(server.serve(Arc::new(proxy)));
    (addr, cert_for_client)
}

fn crypto() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_http3_request_reaches_the_backend() {
    crypto();
    let backend = start_backend().await;
    let (proxy, cert) = start_h3_proxy(backend).await;

    let (status, body) = h3_get(proxy, cert, "/over-h3").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains(r#""path":"/over-h3""#), "body was {body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_upstream_hop_is_http1_regardless_of_h3_inbound() {
    // The whole point of a proxy terminating H3: the backend never needs to
    // speak it. Same independence as the h2 case on the TCP listener.
    crypto();
    let backend = start_backend().await;
    let (proxy, cert) = start_h3_proxy(backend).await;

    let (_, body) = h3_get(proxy, cert, "/x").await;
    assert!(body.contains(r#""proto":"HTTP/1.1""#), "body was {body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn host_is_rewritten_to_the_backend() {
    crypto();
    let backend = start_backend().await;
    let (proxy, cert) = start_h3_proxy(backend).await;

    let (_, body) = h3_get(proxy, cert, "/x").await;
    assert!(
        body.contains(&format!(r#""host":"{backend}""#)),
        "body was {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backend_404_comes_back_as_a_404() {
    crypto();
    let backend = start_backend().await;
    let (proxy, cert) = start_h3_proxy(backend).await;

    let (status, _) = h3_get(proxy, cert, "/gone").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_backend_is_a_503_not_a_hang() {
    crypto();
    let (proxy, cert) = start_h3_proxy("127.0.0.1:1".parse().unwrap()).await;
    let (status, _) = h3_get(proxy, cert, "/x").await;
    // ⚠ 503, classified as the TCP path classifies it — the QUIC listener now
    // goes through the same `forward_upstream`, so a refused backend looks the
    // same whichever protocol the client arrived over.
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

/// POST over HTTP/3, all the way through to the backend.
async fn h3_post(
    addr: SocketAddr,
    cert: rustls::pki_types::CertificateDer<'static>,
    path: &str,
    payload: &'static str,
) -> (StatusCode, String) {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let cfg = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
    ));
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(cfg);

    let conn = endpoint.connect(addr, "localhost").unwrap().await.unwrap();
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(conn))
        .await
        .unwrap();
    let drive = tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });

    let req = Request::builder()
        .method("POST")
        .uri(format!("https://localhost{path}"))
        .body(())
        .unwrap();
    let mut stream = send_request.send_request(req).await.unwrap();
    stream.send_data(Bytes::from(payload)).await.unwrap();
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

#[tokio::test(flavor = "multi_thread")]
async fn a_post_body_reaches_the_backend_over_http3() {
    // The end-to-end version of the gatecast-http3 fix: the body has to survive the
    // QUIC stream AND the hop to the backend. It previously arrived empty at
    // both, with nothing reporting it.
    crypto();
    let backend = start_backend().await;
    let (proxy, cert) = start_h3_proxy(backend).await;

    let (status, body) = h3_post(proxy, cert, "/submit", "the real payload").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains(r#""body":"the real payload""#),
        "body was {body}"
    );
}

/// ⚠ HTTP/3 runs the SAME pipeline as TCP. It used to forward every request
/// to the default backend: no routes, no path filter (the kill switch), no
/// route auth.
#[allow(non_snake_case)]
#[tokio::test(flavor = "multi_thread")]
async fn an_http3_request_is_ROUTED_FILTERED_and_AUTHENTICATED_like_tcp() {
    use gatecast_core::paths::{AuthPathPolicy, PathFilter};
    use gatecast_core::pipeline::PolicySet;
    use gatecast_core::route::{Route, Router, ShouldHandle};
    crypto();
    let backend = start_backend().await;
    let mut api = Route::new("api", ShouldHandle::path("/api"));
    api.backend = Some("api".into());
    let mut secure = Route::new("secure", ShouldHandle::path("/secure"));
    secure.backend = Some("api".into());
    secure.auth = Some(gatecast_core::auth::AuthSelector::required("internal"));
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config
        .backends
        .insert("api".into(), Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::new(&[], &["/api/secret"], 404),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![api, secure]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    let (certs, key) = test_cert();
    let cert = certs[0].clone();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve(Arc::new(H3Proxy::new(config))));

    let (status, body) = h3_get(addr, cert.clone(), "/api/x").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains(r#""path":"/api/x""#), "{body}");
    assert_eq!(
        h3_get(addr, cert.clone(), "/api/secret").await.0,
        StatusCode::NOT_FOUND,
        "the path filter"
    );
    assert_eq!(
        h3_get(addr, cert.clone(), "/elsewhere").await,
        (
            StatusCode::NOT_FOUND,
            r#"{"error":"Not found"}"#.to_string()
        )
    );
    assert_eq!(
        h3_get(addr, cert, "/secure").await.0,
        StatusCode::UNAUTHORIZED,
        "route auth"
    );
}

/// A masked client text frame (RFC 6455 §5.3 — RFC 9220 keeps masking).
fn client_text(text: &str) -> Vec<u8> {
    let payload = text.as_bytes();
    let mask = [0x12u8, 0x34, 0x56, 0x78];
    let mut out = vec![0x81];
    if payload.len() < 126 {
        out.push(0x80 | payload.len() as u8);
    } else {
        out.push(0x80 | 126);
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    }
    out.extend_from_slice(&mask);
    out.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    out
}

/// Unmasked server text frames out of a byte buffer.
fn server_texts(buf: &mut Vec<u8>) -> Vec<String> {
    let mut out = Vec::new();
    loop {
        if buf.len() < 2 {
            return out;
        }
        let (len, start) = match buf[1] & 0x7f {
            126 if buf.len() >= 4 => (u16::from_be_bytes([buf[2], buf[3]]) as usize, 4),
            126 => return out,
            n => (n as usize, 2),
        };
        if buf.len() < start + len {
            return out;
        }
        out.push(String::from_utf8_lossy(&buf[start..start + len]).into_owned());
        buf.drain(..start + len);
    }
}

/// ⚠ WebSockets over HTTP/3 (RFC 9220): an extended CONNECT reaches the
/// listener's own WebSocket handling — messaging route, hello, pub-sub.
#[allow(non_snake_case)]
#[tokio::test(flavor = "multi_thread")]
async fn a_WEBSOCKET_over_http3_is_the_same_realtime_connection() {
    use gatecast_core::paths::{AuthPathPolicy, PathFilter};
    use gatecast_core::pipeline::PolicySet;
    use gatecast_core::route::{Route, Router, ShouldHandle};
    crypto();
    let mut rooms = Route::new("rooms", ShouldHandle::path("/rooms"));
    rooms.messaging = true;
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![rooms]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.control = Some(Arc::new(gatecast_proxy::control::ControlPlane::new(
        gatecast_core::messaging::random_secret(),
        "/_proxy",
    )));
    let (certs, key) = test_cert();
    let cert = certs[0].clone();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve(Arc::new(H3Proxy::new(config))));

    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
    )));
    let conn = endpoint.connect(addr, "localhost").unwrap().await.unwrap();
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(conn))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });

    let mut req = Request::builder()
        .method("CONNECT")
        .uri("https://localhost/rooms")
        .header("sec-websocket-protocol", "gatecast.json.v1")
        .body(())
        .unwrap();
    req.extensions_mut().insert(h3::ext::Protocol::WEBSOCKET);
    let mut stream = send_request.send_request(req).await.unwrap();
    let response = stream.recv_response().await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "RFC 9220: success is 200, not 101"
    );

    let mut buf = Vec::new();
    let mut texts = Vec::new();
    while texts.is_empty() {
        use bytes::Buf;
        let mut chunk = tokio::time::timeout(std::time::Duration::from_secs(5), stream.recv_data())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        buf.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
        texts = server_texts(&mut buf);
    }
    assert!(texts[0].contains("connectionId"), "the hello: {}", texts[0]);

    stream
        .send_data(Bytes::from(client_text(
            r#"{"topic":"room","action":"subscribe","_ref":"s"}"#,
        )))
        .await
        .unwrap();
    let mut texts = Vec::new();
    while texts.is_empty() {
        use bytes::Buf;
        let mut chunk = tokio::time::timeout(std::time::Duration::from_secs(5), stream.recv_data())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        buf.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
        texts = server_texts(&mut buf);
    }
    assert_eq!(
        texts[0],
        r#"{"topic":"room","action":"subscribed","_ref":"s"}"#
    );
}

/// A body far larger than any buffer on the path STREAMS through.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_upload_streams_through_http3() {
    crypto();
    let backend = start_backend().await;
    let (addr, cert) = start_h3_proxy(backend).await;
    let big: &'static str = Box::leak("x".repeat(3 * 1024 * 1024).into_boxed_str());
    let (status, body) = h3_post(addr, cert, "/upload", big).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains(&format!(r#""body":"{big}""#)),
        "body did not arrive whole"
    );
}
