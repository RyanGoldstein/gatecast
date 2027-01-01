//! An HTTP exchange as DATA: the request head, the connection it arrived on,
//! and its body as a stream — so a request can cross from this pipeline to
//! another runtime's without being written back out as HTTP and parsed again.
//!
//! Each runtime has an HTTP module that turns wire bytes into this — hyper
//! here, Node's `http`/`http2` in TypeScript (`exchange.ts`) — and pipelines
//! hand exchanges across. The in-process native listener uses it to send what
//! it will not serve itself (a route with JavaScript hooks, or one no Rust
//! route matched) to the JavaScript pipeline.
//!
//! ⚠ **Every connection fact travels with the request**: the client's address,
//! the protocol, TLS (version, cipher, ALPN, SNI) and the client certificate
//! with whether it was verified. A delegated request is the client's request,
//! not one from the listener — a hop over loopback TCP would have made every
//! delegated caller look like `127.0.0.1` (an `internal`-auth bypass) and lost
//! its certificate.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use crate::ProxyBody;

/// TLS as the connection negotiated it.
#[derive(Debug, Clone, Default)]
pub struct TlsFacts {
    /// `TLSv1.2` / `TLSv1.3`, as Node's `getProtocol()` names them.
    pub version: Option<String>,
    /// The IANA cipher suite name, as Node's `getCipher().standardName`.
    pub cipher: Option<String>,
    pub alpn: Option<String>,
    /// The SNI host name the client asked for.
    pub server_name: Option<String>,
    /// The client's certificate chain (leaf first), DER — whether or not it
    /// was verified; `authorized` says which.
    pub peer_chain: Vec<Vec<u8>>,
    /// The chain was verified against the configured client CAs.
    pub authorized: bool,
}

/// The connection a request arrived on.
#[derive(Debug, Clone)]
pub struct ConnectionFacts {
    pub remote: Option<SocketAddr>,
    pub local: Option<SocketAddr>,
    /// `network.protocol.version`: `1.1`, `2`, `3`.
    pub protocol: &'static str,
    /// `None`: plaintext.
    pub tls: Option<TlsFacts>,
}

/// A request head, ready to cross.
#[derive(Debug, Clone)]
pub struct RequestHead {
    pub method: String,
    /// Path and query, as the client sent them.
    pub target: String,
    /// In arrival order; a repeated header is repeated pairs.
    pub headers: Vec<(String, String)>,
    pub connection: ConnectionFacts,
}

pub type DelegateFuture = Pin<Box<dyn std::future::Future<Output = http::Response<ProxyBody>> + Send>>;

/// Serves the requests this pipeline hands over.
pub trait Delegate: Send + Sync + 'static {
    /// The body streams in; the response streams out. `upgrade` is the
    /// client's connection after a `101`, for a WebSocket the delegate accepts.
    fn exchange(&self, head: RequestHead, body: crate::UpstreamBody, upgrade: Option<hyper::upgrade::OnUpgrade>) -> DelegateFuture;
}

/// What the accept loop knows about a connection, attached to each request
/// on it (a request extension: a client cannot claim it).
#[derive(Debug, Clone)]
pub(crate) struct Accepted {
    pub local: Option<SocketAddr>,
    pub tls: Option<TlsFacts>,
}

/// TLS facts from a finished handshake.
pub(crate) fn tls_facts(conn: &rustls::ServerConnection, authorized: bool) -> TlsFacts {
    let version = conn.protocol_version().map(|v| match v {
        rustls::ProtocolVersion::TLSv1_3 => "TLSv1.3".to_string(),
        rustls::ProtocolVersion::TLSv1_2 => "TLSv1.2".to_string(),
        other => format!("{other:?}"),
    });
    // rustls names TLS 1.3 suites `TLS13_…`; the IANA name is `TLS_…`.
    let cipher = conn.negotiated_cipher_suite().map(|s| {
        let name = s.suite().as_str().unwrap_or_default().to_string();
        name.strip_prefix("TLS13_").map(|rest| format!("TLS_{rest}")).unwrap_or(name)
    });
    TlsFacts {
        version,
        cipher,
        alpn: conn.alpn_protocol().map(|p| String::from_utf8_lossy(p).into_owned()),
        server_name: conn.server_name().map(str::to_string),
        peer_chain: conn.peer_certificates().map(|chain| chain.iter().map(|c| c.to_vec()).collect()).unwrap_or_default(),
        authorized,
    }
}

/// The head of `parts`, as the client sent it, with the connection's facts.
pub(crate) fn head_of(parts: &http::request::Parts, remote: Option<SocketAddr>) -> RequestHead {
    let accepted = parts.extensions.get::<Accepted>();
    RequestHead {
        method: parts.method.to_string(),
        target: parts.uri.path_and_query().map(|p| p.as_str()).unwrap_or("/").to_string(),
        headers: parts
            .headers
            .iter()
            .map(|(name, value)| (name.as_str().to_string(), String::from_utf8_lossy(value.as_bytes()).into_owned()))
            .collect(),
        connection: ConnectionFacts {
            remote,
            local: accepted.and_then(|a| a.local),
            protocol: crate::telemetry::protocol_version_of(parts),
            tls: accepted.and_then(|a| a.tls.clone()),
        },
    }
}

/// Marks a response a delegate produced, so this pipeline does not count the
/// request a second time — the delegate's pipeline records it.
#[derive(Clone, Copy)]
pub(crate) struct Delegated;

/// Hand a request to `delegate`, as the client sent it.
///
/// ⚠ An engine crossing, and measured as one (`proxy.pipeline.crossings`,
/// `proxy.pipeline.crossing.duration`): `marshal` is the delegate's
/// synchronous hand-off (building what the other engine receives and
/// queueing it), `unmarshal` is [`reply`] turning its answer back into a
/// response. What the other pipeline does in between is its own.
pub(crate) async fn hand_over(
    delegate: &Arc<dyn Delegate>,
    head: RequestHead,
    mut parts: http::request::Parts,
    body: crate::UpstreamBody,
    config: &crate::ProxyConfig,
    route: Option<usize>,
) -> http::Response<ProxyBody> {
    let upgrade = parts.extensions.remove::<hyper::upgrade::OnUpgrade>();
    // The receiving pipeline counts it in flight from here.
    if let Some(in_flight) = parts.extensions.get::<crate::telemetry::InFlight>() {
        in_flight.release();
    }
    let timed = crate::telemetry::pipeline_metrics_enabled(config.telemetry.as_ref());
    let attributes = timed.then(|| config.pipelines.table(config).handover(route));
    let started = std::time::Instant::now();
    let answer = delegate.exchange(head, body, upgrade);
    if let Some(attributes) = attributes.as_ref() {
        let instruments = crate::telemetry::instruments();
        instruments.crossing_duration.record(crate::telemetry::ms_since(started), &attributes.marshal);
        instruments.pipeline_crossings.add(1, &attributes.request);
    }
    let mut response = HANDOVER.scope(attributes, answer).await;
    response.extensions_mut().insert(Delegated);
    response
}

tokio::task_local! {
    /// The attributes of the hand-over in progress, for [`reply`].
    static HANDOVER: Option<Arc<crate::compiled::HandoverAttributes>>;
}

// ── The response, coming back ────────────────────────────────────────────

/// A response body fed chunk by chunk from the other pipeline, then its
/// trailers. A producer that aborts ends the body early: `ProxyBody`'s error
/// is hyper's, which only hyper can make.
pub struct ReplyBody {
    source: crate::chunks::ChunkSource,
    trailers: Arc<std::sync::Mutex<Option<http::HeaderMap>>>,
    done: bool,
}

impl http_body::Body for ReplyBody {
    type Data = bytes::Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<bytes::Bytes>, Self::Error>>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        match self.source.poll_next(cx) {
            std::task::Poll::Ready(Some(chunk)) => std::task::Poll::Ready(Some(Ok(http_body::Frame::data(chunk)))),
            std::task::Poll::Ready(None) => {
                self.done = true;
                let trailers = if self.source.aborted() { None } else { self.trailers.lock().ok().and_then(|mut t| t.take()) };
                std::task::Poll::Ready(trailers.map(|t| Ok(http_body::Frame::trailers(t))))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// A response from a status, header pairs and a body still arriving.
pub fn reply(
    status: u16,
    headers: &[(String, String)],
    source: crate::chunks::ChunkSource,
    trailers: Arc<std::sync::Mutex<Option<http::HeaderMap>>>,
) -> http::Response<ProxyBody> {
    use http_body_util::BodyExt;
    let started = std::time::Instant::now();
    let mut builder = http::Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(name.as_str(), value.as_str());
    }
    let body = ReplyBody { source, trailers, done: false }.map_err(|never| match never {}).boxed();
    let response = builder.body(body).unwrap_or_else(|_| crate::error_response(http::StatusCode::BAD_GATEWAY, "invalid response from the delegate"));
    // Inside a hand-over (`hand_over`), the crossing back.
    let _ = HANDOVER.try_with(|attributes| {
        if let Some(attributes) = attributes {
            let instruments = crate::telemetry::instruments();
            instruments.crossing_duration.record(crate::telemetry::ms_since(started), &attributes.unmarshal);
            instruments.pipeline_crossings.add(1, &attributes.response);
        }
    });
    response
}

/// A `502` from the delegate side: it refused, failed, or never answered.
pub fn unavailable(message: &str) -> http::Response<ProxyBody> {
    crate::error_response(http::StatusCode::BAD_GATEWAY, message)
}

/// Header pairs → a trailer map; pairs that are not valid header text are dropped.
pub fn header_map(pairs: &[(String, String)]) -> http::HeaderMap {
    let mut map = http::HeaderMap::new();
    for (name, value) in pairs {
        if let (Ok(name), Ok(value)) = (http::HeaderName::from_bytes(name.as_bytes()), http::HeaderValue::from_str(value)) {
            map.append(name, value);
        }
    }
    map
}

/// The longest response head read from a delegate's upgrade socket.
const MAX_UPGRADE_HEAD: usize = 64 * 1024;

/// An upgrade request handed over as BYTES: the delegate's WebSocket code
/// (Node's `ws`) writes its `101` head and then frames onto a socket, so the
/// head is parsed here and the rest relayed. `io` is this end of that socket.
/// A refusal (any status but 101) comes back as an ordinary response.
pub async fn upgrade_over<I>(mut io: I, upgrade: hyper::upgrade::OnUpgrade) -> http::Response<ProxyBody>
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    use http_body_util::{BodyExt, Full};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = Vec::with_capacity(1024);
    let (status, headers, consumed) = loop {
        let mut chunk = [0u8; 4096];
        let n = match io.read(&mut chunk).await {
            Ok(0) | Err(_) => return crate::error_response(http::StatusCode::BAD_GATEWAY, "the delegate closed the upgrade"),
            Ok(n) => n,
        };
        buf.extend_from_slice(&chunk[..n]);
        let mut slots = [httparse::EMPTY_HEADER; 64];
        let mut parsed = httparse::Response::new(&mut slots);
        match parsed.parse(&buf) {
            Ok(httparse::Status::Complete(len)) => {
                let headers: Vec<(String, String)> = parsed
                    .headers
                    .iter()
                    .map(|h| (h.name.to_string(), String::from_utf8_lossy(h.value).into_owned()))
                    .collect();
                break (parsed.code.unwrap_or(502), headers, len);
            }
            Ok(httparse::Status::Partial) if buf.len() < MAX_UPGRADE_HEAD => continue,
            _ => return crate::error_response(http::StatusCode::BAD_GATEWAY, "invalid upgrade response from the delegate"),
        }
    };
    let leftover = buf.split_off(consumed);
    let mut builder = http::Response::builder().status(status);
    for (name, value) in &headers {
        builder = builder.header(name.as_str(), value.as_str());
    }
    if status != 101 {
        // A refusal: what was written after the head, to the end, is its body.
        let mut rest = leftover;
        let _ = io.read_to_end(&mut rest).await;
        return builder
            .body(Full::new(bytes::Bytes::from(rest)).map_err(|never| match never {}).boxed())
            .unwrap_or_else(|_| crate::error_response(http::StatusCode::BAD_GATEWAY, "invalid upgrade response from the delegate"));
    }
    tokio::spawn(async move {
        let Ok(upgraded) = upgrade.await else { return };
        let mut client = hyper_util::rt::TokioIo::new(upgraded);
        if !leftover.is_empty() && client.write_all(&leftover).await.is_err() {
            return;
        }
        let _ = tokio::io::copy_bidirectional(&mut client, &mut io).await;
    });
    builder
        .body(http_body_util::Empty::new().map_err(|never| match never {}).boxed())
        .unwrap_or_else(|_| crate::error_response(http::StatusCode::BAD_GATEWAY, "invalid upgrade response from the delegate"))
}
