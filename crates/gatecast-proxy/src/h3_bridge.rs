//! HTTP/3 served by a listener's OWN HTTP/1.1 pipeline.
//!
//! Every HTTP/3 request becomes an HTTP/1.1 exchange over a private in-memory
//! connection into the same server that serves TCP — so routing, the path
//! filter (the kill switch), auth, hooks, messaging, metrics and spans are the
//! TCP code, not a second copy that could drift. Where the connection leads is
//! an [`Opener`]:
//!
//! - **Rust runtime** ([`LocalOpener`]): an in-memory duplex served by this
//!   crate's own connection handler, with the QUIC client as the peer.
//! - **TypeScript runtime** (gatecast-napi): a pipe whose far end is a `Duplex`
//!   socket handed to Node's HTTP server, carrying the client's address — so
//!   the JavaScript pipeline runs as for TCP, and nothing is reachable from
//!   outside the process.
//!
//! Bodies STREAM in both directions. A WebSocket over HTTP/3 (RFC 9220:
//! extended CONNECT, `:protocol: websocket`) becomes an HTTP/1.1 `Upgrade` over
//! the same connection; on `101` the stream answers `200` and bytes are relayed
//! both ways, so each runtime's existing WebSocket code serves it unchanged.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_http3::{RecvBody, SendHalf, StreamHandler};
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use http_body_util::{BodyExt, Empty, StreamBody};
use hyper::body::Frame;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{ProxyConfig, UpstreamBody, UpstreamError};

/// A byte stream to an HTTP/1.1 server.
pub trait Io: AsyncRead + AsyncWrite + Send + Unpin + 'static {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin + 'static> Io for T {}

/// A connection being opened.
pub type Opening = Pin<Box<dyn std::future::Future<Output = std::io::Result<Box<dyn Io>>> + Send>>;

/// Opens a private connection to the pipeline, as `peer`.
pub trait Opener: Send + Sync + 'static {
    fn open(&self, peer: SocketAddr) -> Opening;
}

/// HTTP/3 → the pipeline behind an [`Opener`].
pub struct H3Bridge<O: Opener> {
    opener: Arc<O>,
}

impl<O: Opener> H3Bridge<O> {
    pub fn with_opener(opener: O) -> Self {
        H3Bridge {
            opener: Arc::new(opener),
        }
    }
}

/// The Rust runtime's HTTP/3: this listener's own pipeline.
impl H3Bridge<LocalOpener> {
    pub fn new(config: ProxyConfig) -> Self {
        Self::shared(Arc::new(config))
    }

    /// Serve HTTP/3 with the SAME configuration as a TCP listener.
    pub fn shared(config: Arc<ProxyConfig>) -> Self {
        Self::with_opener(LocalOpener::new(config))
    }
}

/// Connection-specific fields: meaningless across the hop, and FORBIDDEN in
/// an HTTP/3 message (RFC 9114 §4.2).
const CONNECTION_SPECIFIC: [&str; 7] = [
    "connection",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "upgrade",
    "te",
    "trailer",
];

fn strip(headers: &mut HeaderMap) {
    for name in CONNECTION_SPECIFIC {
        headers.remove(name);
    }
}

fn is_websocket(req: &Request<()>) -> bool {
    req.method() == http::Method::CONNECT
        && req.extensions().get::<h3::ext::Protocol>() == Some(&h3::ext::Protocol::WEBSOCKET)
}

async fn reply(send: &mut SendHalf, status: StatusCode, body: &'static str) {
    let response = Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(())
        .expect("reply builds");
    if send.response(response).await.is_ok() {
        let _ = send.data(Bytes::from_static(body.as_bytes())).await;
        let _ = send.finish().await;
    }
}

impl<O: Opener> StreamHandler for H3Bridge<O> {
    fn serve(
        self: Arc<Self>,
        req: Request<()>,
        body: RecvBody,
        send: SendHalf,
    ) -> Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(async move {
            let peer = req
                .extensions()
                .get::<gatecast_http3::RemoteAddress>()
                .map(|r| r.0)
                .unwrap_or_else(|| ([0, 0, 0, 0], 0).into());
            let mut send = send;
            let io = match self.opener.open(peer).await {
                Ok(io) => io,
                Err(err) => {
                    gatecast_core::dp_error!("gatecast-proxy: http3: no pipeline connection: {err}");
                    return reply(
                        &mut send,
                        StatusCode::BAD_GATEWAY,
                        r#"{"error":"Bad gateway"}"#,
                    )
                    .await;
                }
            };
            let (sender, conn) = match hyper::client::conn::http1::handshake(TokioIo::new(io)).await
            {
                Ok(pair) => pair,
                Err(err) => {
                    gatecast_core::dp_error!("gatecast-proxy: http3: pipeline handshake: {err}");
                    return reply(
                        &mut send,
                        StatusCode::BAD_GATEWAY,
                        r#"{"error":"Bad gateway"}"#,
                    )
                    .await;
                }
            };
            tokio::spawn(async move {
                let _ = conn.with_upgrades().await;
            });
            if is_websocket(&req) {
                websocket(req, body, send, sender).await
            } else {
                exchange(req, body, send, sender).await
            }
        })
    }
}

/// The head of the HTTP/1.1 request a HTTP/3 one becomes.
fn head(req: &Request<()>, method: http::Method) -> http::request::Builder {
    let path = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();
    let mut headers = req.headers().clone();
    strip(&mut headers);
    // HTTP/3 names the host in `:authority`; host-based routes need `Host`.
    if !headers.contains_key(http::header::HOST) {
        if let Some(authority) = req
            .uri()
            .authority()
            .and_then(|a| HeaderValue::from_str(a.as_str()).ok())
        {
            headers.insert(http::header::HOST, authority);
        }
    }
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(h) = builder.headers_mut() {
        *h = headers;
    }
    builder
}

/// An ordinary request: streamed up, streamed back.
async fn exchange(
    req: Request<()>,
    mut body: RecvBody,
    mut send: SendHalf,
    mut sender: hyper::client::conn::http1::SendRequest<UpstreamBody>,
) {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, UpstreamError>>(16);
    tokio::spawn(async move {
        loop {
            match body.data().await {
                Ok(Some(chunk)) => {
                    if tx.send(Ok(Frame::data(chunk))).await.is_err() {
                        return;
                    }
                }
                Ok(None) => return,
                Err(err) => {
                    let _ = tx.send(Err(UpstreamError(err))).await;
                    return;
                }
            }
        }
    });
    let stream = StreamBody::new(tokio_stream::wrappers::ReceiverStream::new(rx));
    let Ok(request) = head(&req, req.method().clone()).body(stream.boxed()) else {
        return reply(
            &mut send,
            StatusCode::BAD_REQUEST,
            r#"{"error":"Bad request"}"#,
        )
        .await;
    };
    let response = match sender.send_request(request).await {
        Ok(response) => response,
        Err(err) => {
            gatecast_core::dp_error!("gatecast-proxy: http3: pipeline request: {err}");
            return reply(
                &mut send,
                StatusCode::BAD_GATEWAY,
                r#"{"error":"Bad gateway"}"#,
            )
            .await;
        }
    };
    let (mut parts, mut upstream) = response.into_parts();
    strip(&mut parts.headers);
    if send
        .response(Response::from_parts(parts, ()))
        .await
        .is_err()
    {
        return;
    }
    while let Some(frame) = upstream.frame().await {
        let Ok(frame) = frame else { break };
        if let Some(data) = frame.data_ref() {
            if send.data(data.clone()).await.is_err() {
                return;
            }
        }
    }
    let _ = send.finish().await;
}

/// RFC 9220: extended CONNECT → HTTP/1.1 Upgrade; on 101, relay the bytes.
async fn websocket(
    req: Request<()>,
    mut body: RecvBody,
    mut send: SendHalf,
    mut sender: hyper::client::conn::http1::SendRequest<UpstreamBody>,
) {
    let key = gatecast_core::base64::encode(&gatecast_core::messaging::random_bytes::<16>());
    let request = head(&req, http::Method::GET)
        .header(http::header::CONNECTION, "Upgrade")
        .header(http::header::UPGRADE, "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", key)
        .body(
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        );
    let Ok(request) = request else {
        return reply(
            &mut send,
            StatusCode::BAD_REQUEST,
            r#"{"error":"Bad request"}"#,
        )
        .await;
    };
    let response = match sender.send_request(request).await {
        Ok(response) => response,
        Err(err) => {
            gatecast_core::dp_error!("gatecast-proxy: http3: websocket upgrade: {err}");
            return reply(
                &mut send,
                StatusCode::BAD_GATEWAY,
                r#"{"error":"Bad gateway"}"#,
            )
            .await;
        }
    };
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        // Refused (404, 403, …): the pipeline's answer, as an ordinary response.
        let (mut parts, mut upstream) = response.into_parts();
        strip(&mut parts.headers);
        if send
            .response(Response::from_parts(parts, ()))
            .await
            .is_err()
        {
            return;
        }
        while let Some(Ok(frame)) = upstream.frame().await {
            if let Some(data) = frame.data_ref() {
                if send.data(data.clone()).await.is_err() {
                    return;
                }
            }
        }
        let _ = send.finish().await;
        return;
    }
    // RFC 9220: success is a 2xx — the subprotocol and extensions the server
    // chose travel with it; the HTTP/1.1 handshake fields do not.
    let mut ok = Response::builder().status(StatusCode::OK);
    for name in ["sec-websocket-protocol", "sec-websocket-extensions"] {
        if let Some(v) = response.headers().get(name) {
            ok = ok.header(name, v.clone());
        }
    }
    let upgraded = match hyper::upgrade::on(response).await {
        Ok(upgraded) => upgraded,
        Err(err) => {
            gatecast_core::dp_error!("gatecast-proxy: http3: websocket upgrade: {err}");
            return reply(
                &mut send,
                StatusCode::BAD_GATEWAY,
                r#"{"error":"Bad gateway"}"#,
            )
            .await;
        }
    };
    if send
        .response(ok.body(()).expect("ok builds"))
        .await
        .is_err()
    {
        return;
    }
    let (mut from_pipeline, mut to_pipeline) = tokio::io::split(TokioIo::new(upgraded));
    let inbound = async move {
        while let Ok(Some(chunk)) = body.data().await {
            if to_pipeline.write_all(&chunk).await.is_err() {
                break;
            }
        }
        let _ = to_pipeline.shutdown().await;
    };
    let outbound = async move {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            match from_pipeline.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if send.data(Bytes::copy_from_slice(&buf[..n])).await.is_err() {
                        break;
                    }
                }
            }
        }
        let _ = send.finish().await;
    };
    tokio::join!(inbound, outbound);
}

/// The Rust runtime: an in-memory connection served by this listener's own
/// connection handler, as `peer`.
pub struct LocalOpener {
    config: Arc<ProxyConfig>,
    client: crate::HttpClient,
}

impl LocalOpener {
    pub fn new(config: Arc<ProxyConfig>) -> Self {
        let client = crate::upstream_client(
            config.upstream_roots.clone(),
            config.upstream_client_cert.clone(),
        );
        LocalOpener { config, client }
    }
}

impl Opener for LocalOpener {
    fn open(&self, peer: SocketAddr) -> Opening {
        let (near, far) = tokio::io::duplex(64 * 1024);
        crate::serve_io(
            far,
            Arc::clone(&self.config),
            self.client.clone(),
            peer,
            None,
        );
        Box::pin(async move { Ok(Box::new(near) as Box<dyn Io>) })
    }
}
