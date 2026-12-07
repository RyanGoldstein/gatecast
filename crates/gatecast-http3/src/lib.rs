//! HTTP/3 over QUIC.
//!
//! This is the capability that has no JavaScript equivalent, and the reason it
//! is worth crossing into Rust at all. The Class A accelerators lost to napi
//! marshalling overhead because the boundary was crossed per operation; an H3
//! listener crosses it **once per connection**, and more to the point Node has
//! no HTTP/3 to be faster than. `node:quic` exists only in builds compiled with
//! `--experimental-quic`, and even there it exposes raw QUIC streams: no QPACK,
//! no H3 framing, no `Alt-Svc`.
//!
//! Scope: a listener that accepts QUIC connections, speaks HTTP/3 on them, and
//! hands each request to a callback. Wiring it to the proxy pipeline is the
//! data-plane track; this crate exists to prove the stack works and to pin the
//! shape of the seam.

pub mod client;
pub use client::{ClientError, ClientOptions, Http3Client};

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use http::{Request, Response, StatusCode};

/// A response body: complete, or delivered in pieces.
///
/// Streaming is not an optimisation here. A buffered body holds every frame
/// until the upstream finishes, which for an SSE stream is **never** — the
/// client keeps an open connection and receives nothing. Same bug 30-4 fixed on
/// the TCP listener.
///
/// A channel rather than a `Stream` so the crate needs no futures machinery, and
/// because a producer task writing into a sender is the shape the proxy already
/// has.
pub enum ReplyBody {
    Complete(Bytes),
    Stream(tokio::sync::mpsc::Receiver<Bytes>),
}

/// What a handler returns.
pub struct Reply {
    pub status: StatusCode,
    pub body: ReplyBody,
    pub content_type: &'static str,
}

impl Reply {
    pub fn json(body: impl Into<Bytes>) -> Self {
        Reply {
            status: StatusCode::OK,
            body: ReplyBody::Complete(body.into()),
            content_type: "application/json",
        }
    }
    pub fn text(body: impl Into<Bytes>) -> Self {
        Reply {
            status: StatusCode::OK,
            body: ReplyBody::Complete(body.into()),
            content_type: "text/plain",
        }
    }
    pub fn status(status: StatusCode) -> Self {
        Reply {
            status,
            body: ReplyBody::Complete(Bytes::new()),
            content_type: "text/plain",
        }
    }
    /// A response whose body arrives over time — SSE, or a large download.
    pub fn stream(
        status: StatusCode,
        content_type: &'static str,
        rx: tokio::sync::mpsc::Receiver<Bytes>,
    ) -> Self {
        Reply {
            status,
            body: ReplyBody::Stream(rx),
            content_type,
        }
    }
}

/// Handles one request. `Send + Sync + 'static` because it is shared across every
/// connection task the endpoint spawns.
///
/// **Async**, because the useful handler forwards to a backend and that is I/O.
/// Returning a boxed future rather than taking an `async fn` keeps the trait
/// object-safe, which is what lets one `Arc<dyn Handler>` serve every connection.
/// The client's address, attached to every request as an extension — the
/// QUIC peer, which a client cannot choose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteAddress(pub std::net::SocketAddr);

pub trait Handler: Send + Sync + 'static {
    /// `body` carries the request payload, already read off the request stream.
    ///
    /// Collected rather than passed through as a stream: `h3` delivers the body
    /// on the same stream the response is written to, so handing both to a
    /// handler means handing it the stream itself and tying this trait to `h3`'s
    /// types. Client-streaming needs that and is noted as remaining; every
    /// unary call — which is all a REST-shaped API has — is served by this.
    fn handle(&self, req: Request<()>, body: Bytes) -> Pin<Box<dyn Future<Output = Reply> + Send>>;
}

impl<F, Fut> Handler for F
where
    F: Fn(Request<()>, Bytes) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Reply> + Send + 'static,
{
    fn handle(&self, req: Request<()>, body: Bytes) -> Pin<Box<dyn Future<Output = Reply> + Send>> {
        Box::pin(self(req, body))
    }
}

// ── QUIC-LB connection IDs (AWS Network Load Balancer) ───────────────

/// Connection IDs an AWS Network Load Balancer can route by (its QUIC and
/// TCP_QUIC listeners, docs/HTTP3.md "Behind an AWS NLB"): each one 17 bytes —
/// the first octet (config rotation in its top 3 bits, the length of the rest,
/// 16, in the low 5, as the QUIC-LB draft lays it out), the target's 8-byte
/// server ID, 8 random bytes. ⚠ The NLB drops a non-Initial long-header packet
/// whose destination connection ID is not exactly 17 bytes, so the length is
/// not a preference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuicLb {
    pub server_id: [u8; 8],
    /// 0–6 (7 is QUIC-LB's "unroutable"). Default 0.
    pub config_rotation: u8,
}

impl QuicLb {
    /// The length of every connection ID issued.
    pub const CID_LEN: usize = 17;

    /// The server ID as the AWS Load Balancer Controller injects it
    /// (`AWS_LBC_QUIC_SERVER_ID`, base64 of the 8 bytes) or as the target
    /// registration API writes it (`0x` + 16 lowercase hex).
    pub fn parse_server_id(text: &str) -> Result<[u8; 8], String> {
        let text = text.trim();
        let bytes = match text.strip_prefix("0x") {
            Some(hex) if hex.len() == 16 => (0..8)
                .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16))
                .collect::<Result<Vec<u8>, _>>()
                .map_err(|_| format!("QUIC server ID {text:?}: not 16 hex digits after 0x"))?,
            Some(_) => return Err(format!("QUIC server ID {text:?}: 0x must be followed by 16 hex digits")),
            None => gatecast_core::base64::decode(text).ok_or_else(|| format!("QUIC server ID {text:?}: neither base64 nor 0x hex"))?,
        };
        <[u8; 8]>::try_from(bytes.as_slice()).map_err(|_| format!("QUIC server ID {text:?}: {} bytes, not 8", bytes.len()))
    }

    pub fn new(server_id: [u8; 8], config_rotation: u8) -> Result<Self, String> {
        if config_rotation > 6 {
            return Err(format!("QUIC-LB config rotation {config_rotation}: 0–6 (7 means unroutable)"));
        }
        Ok(QuicLb { server_id, config_rotation })
    }

    /// The first octet of every connection ID.
    pub fn first_octet(&self) -> u8 {
        (self.config_rotation << 5) | (Self::CID_LEN as u8 - 1)
    }

    /// One connection ID: the first octet, the server ID, `nonce`.
    pub fn connection_id(&self, nonce: [u8; 8]) -> [u8; 17] {
        let mut cid = [0u8; 17];
        cid[0] = self.first_octet();
        cid[1..9].copy_from_slice(&self.server_id);
        cid[9..].copy_from_slice(&nonce);
        cid
    }
}

struct QuicLbGenerator(QuicLb);

impl quinn::ConnectionIdGenerator for QuicLbGenerator {
    fn generate_cid(&mut self) -> quinn::ConnectionId {
        let mut nonce = [0u8; 8];
        // The process's TLS randomness: connection IDs must not be predictable (RFC 9000 §5.1).
        rustls::crypto::ring::default_provider()
            .secure_random
            .fill(&mut nonce)
            .expect("the system's random source");
        quinn::ConnectionId::new(&self.0.connection_id(nonce))
    }

    fn cid_len(&self) -> usize {
        QuicLb::CID_LEN
    }

    fn cid_lifetime(&self) -> Option<std::time::Duration> {
        None
    }
}

/// How a listener binds, beyond its address and certificate.
#[derive(Debug, Clone, Copy, Default)]
pub struct Http3Options {
    /// Issue connection IDs an AWS NLB routes by. Without it, quinn's own (random, 8 bytes).
    pub quic_lb: Option<QuicLb>,
}

fn endpoint_config(options: &Http3Options) -> quinn::EndpointConfig {
    let mut config = quinn::EndpointConfig::default();
    if let Some(lb) = options.quic_lb {
        config.cid_generator(move || Box::new(QuicLbGenerator(lb)));
    }
    config
}

/// Replaces a running listener's certificate — cert-manager's renewal — for
/// the handshakes that follow; connections already open keep theirs.
#[derive(Clone)]
pub struct CertificateHandle {
    endpoint: quinn::Endpoint,
}

impl CertificateHandle {
    pub fn set(
        &self,
        certs: Vec<rustls::pki_types::CertificateDer<'static>>,
        key: rustls::pki_types::PrivateKeyDer<'static>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.endpoint.set_server_config(Some(server_config(certs, key)?));
        Ok(())
    }
}

/// A bound HTTP/3 listener.
pub struct Http3Server {
    endpoint: quinn::Endpoint,
    local_addr: SocketAddr,
}

impl Http3Server {
    /// Bind a QUIC endpoint speaking HTTP/3.
    ///
    /// `certs`/`key` are required, not optional: **HTTP/3 mandates TLS**. There
    /// is no plaintext mode to fall back to, which is why adopting H3 moves TLS
    /// termination into the proxy rather than leaving it at the ingress.
    pub fn bind(
        addr: SocketAddr,
        certs: Vec<rustls::pki_types::CertificateDer<'static>>,
        key: rustls::pki_types::PrivateKeyDer<'static>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::bind_with(addr, certs, key, Http3Options::default())
    }

    /// [`bind`](Self::bind) with options (QUIC-LB connection IDs).
    pub fn bind_with(
        addr: SocketAddr,
        certs: Vec<rustls::pki_types::CertificateDer<'static>>,
        key: rustls::pki_types::PrivateKeyDer<'static>,
        options: Http3Options,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config = server_config(certs, key)?;
        let socket = std::net::UdpSocket::bind(addr)?;
        let runtime = quinn::default_runtime().ok_or("no async runtime for QUIC")?;
        let endpoint = quinn::Endpoint::new(endpoint_config(&options), Some(config), socket, runtime)?;
        let local_addr = endpoint.local_addr()?;
        Ok(Http3Server {
            endpoint,
            local_addr,
        })
    }

    /// Bind `port` on every address, IPv6 and IPv4: `[::]` dual-stack (IPv4
    /// clients arrive as `::ffff:a.b.c.d`), or `0.0.0.0` where the host has no
    /// IPv6. Binding `0.0.0.0` alone left a client that resolves the host to
    /// IPv6 first (`localhost` → `::1`, dual-stack networks) with nothing on
    /// UDP, so it never left TCP.
    pub fn bind_any(
        port: u16,
        certs: Vec<rustls::pki_types::CertificateDer<'static>>,
        key: rustls::pki_types::PrivateKeyDer<'static>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::bind_any_with(port, certs, key, Http3Options::default())
    }

    /// [`bind_any`](Self::bind_any) with options (QUIC-LB connection IDs).
    pub fn bind_any_with(
        port: u16,
        certs: Vec<rustls::pki_types::CertificateDer<'static>>,
        key: rustls::pki_types::PrivateKeyDer<'static>,
        options: Http3Options,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config = server_config(certs, key)?;
        let socket = match dual_stack_socket(port) {
            Ok(socket) => socket,
            // No IPv6 on this host: IPv4 only. Any other failure (the port in
            // use, no permission) is the caller's to see, not to paper over.
            Err(err) if ipv6_unavailable(&err) => std::net::UdpSocket::bind((std::net::Ipv4Addr::UNSPECIFIED, port))?,
            Err(err) => return Err(err.into()),
        };
        let runtime = quinn::default_runtime().ok_or("no async runtime for QUIC")?;
        let endpoint = quinn::Endpoint::new(endpoint_config(&options), Some(config), socket, runtime)?;
        let local_addr = endpoint.local_addr()?;
        Ok(Http3Server {
            endpoint,
            local_addr,
        })
    }
}

fn server_config(
    certs: Vec<rustls::pki_types::CertificateDer<'static>>,
    key: rustls::pki_types::PrivateKeyDer<'static>,
) -> Result<quinn::ServerConfig, Box<dyn std::error::Error + Send + Sync>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;

    // Without this the handshake fails with no_application_protocol: a
    // client offering only "h3" finds nothing in common. It is the single
    // easiest thing to leave out and the error does not name it.
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let quic_tls = quinn::crypto::rustls::QuicServerConfig::try_from(tls)?;
    Ok(quinn::ServerConfig::with_crypto(Arc::new(quic_tls)))
}

/// `[::]:port` with IPV6_V6ONLY off, so one socket takes IPv4 too — set
/// explicitly, since the OS default varies (Linux `bindv6only`, BSD sysctls).
fn dual_stack_socket(port: u16) -> std::io::Result<std::net::UdpSocket> {
    let socket = socket2::Socket::new(socket2::Domain::IPV6, socket2::Type::DGRAM, Some(socket2::Protocol::UDP))?;
    socket.set_only_v6(false)?;
    socket.bind(&std::net::SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, port)).into())?;
    Ok(socket.into())
}

fn ipv6_unavailable(err: &std::io::Error) -> bool {
    matches!(err.kind(), std::io::ErrorKind::AddrNotAvailable | std::io::ErrorKind::Unsupported)
        || err.raw_os_error().is_some_and(|code| code == libc_eafnosupport())
}

/// EAFNOSUPPORT (WSAEAFNOSUPPORT on Windows).
const fn libc_eafnosupport() -> i32 {
    if cfg!(any(target_os = "linux", target_os = "android")) {
        97
    } else if cfg!(windows) {
        10047
    } else {
        47
    }
}

impl Http3Server {

    /// The address actually bound — resolves port 0 to the assigned port.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// A handle that replaces the certificate while the listener serves.
    pub fn certificate_handle(&self) -> CertificateHandle {
        CertificateHandle { endpoint: self.endpoint.clone() }
    }

    /// Accept connections until the endpoint closes, serving each concurrently.
    pub async fn serve<H: StreamHandler>(self, handler: Arc<H>) {
        self.serve_with_shutdown(
            handler,
            std::future::pending::<()>(),
            DrainOptions::default(),
        )
        .await;
    }

    /// Serve until `shutdown` resolves, then drain rather than sever.
    ///
    /// ⚠ This existed only as `serve()`, which never returns — so the QUIC
    /// listener could not be stopped at all. `gatecast-server` spawned it and drained
    /// only the TCP server on SIGTERM, which meant every rollout cut HTTP/3
    /// connections mid-request while carefully draining HTTP/1.1 beside them.
    ///
    /// The QUIC drain is not the TCP one, and the difference matters:
    ///
    ///  1. **Keep accepting** for `pre_stop`. Kubernetes removes the pod from
    ///     its endpoints and signals CONCURRENTLY, so a QUIC handshake routed
    ///     here microseconds earlier still arrives after the signal.
    ///  2. **Stop accepting**, tell every connection to go away (HTTP/3
    ///     GOAWAY, RFC 9114 §5.2: no new requests), then `wait_idle()` — which
    ///     returns once every connection has closed, letting in-flight requests
    ///     finish. ⚠ Without the GOAWAY an IDLE connection (a browser keeps
    ///     one) stays open, and the drain always lasted its full timeout —
    ///     where TCP's graceful shutdown closes idle connections at once.
    ///  3. **`close()`** only after the timeout, and with an explicit code, so
    ///     a client that is still going is told the peer went away rather than
    ///     left to time out. A connection abandoned without a CONNECTION_CLOSE
    ///     costs the client an idle-timeout wait before it retries.
    pub async fn serve_with_shutdown<H: StreamHandler>(
        self,
        handler: Arc<H>,
        shutdown: impl std::future::Future<Output = ()> + Send,
        drain: DrainOptions,
    ) {
        let endpoint = self.endpoint;
        tokio::pin!(shutdown);
        let (draining, drain_signal) = tokio::sync::watch::channel(false);

        let mut stop_accepting_at: Option<tokio::time::Instant> = None;
        loop {
            let incoming = match stop_accepting_at {
                Some(deadline) => tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => break,
                    incoming = endpoint.accept() => incoming,
                },
                None => tokio::select! {
                    _ = &mut shutdown => {
                        if drain.pre_stop.is_zero() { break; }
                        // ⚠ A DEADLINE, not a sleep. Sleeping here would stop
                        // accepting during the very window whose purpose is to
                        // keep accepting.
                        stop_accepting_at =
                            Some(tokio::time::Instant::now() + drain.pre_stop);
                        continue;
                    }
                    incoming = endpoint.accept() => incoming,
                },
            };

            let Some(incoming) = incoming else { break };
            let handler = Arc::clone(&handler);
            let drain_signal = drain_signal.clone();
            tokio::spawn(async move {
                match incoming.await {
                    Ok(conn) => {
                        if let Err(err) = serve_connection(conn, handler, drain_signal).await {
                            // One bad connection must never take the listener
                            // down — a peer can always send nonsense.
                            gatecast_core::dp_error!("gatecast-http3: connection ended: {err}");
                        }
                    }
                    Err(err) => gatecast_core::dp_error!("gatecast-http3: handshake failed: {err}"),
                }
            });
        }

        // Every connection: no new requests (GOAWAY); in-flight ones finish.
        let _ = draining.send(true);
        // In-flight requests finish, bounded — a wedged connection must not
        // hold a rollout open indefinitely.
        let _ = tokio::time::timeout(drain.drain_timeout, endpoint.wait_idle()).await;
        endpoint.close(0u32.into(), b"shutting down");
    }
}

/// How long a QUIC listener keeps accepting, and then waits, on shutdown.
#[derive(Debug, Clone, Copy)]
pub struct DrainOptions {
    /// Keep accepting this long after the signal, while endpoints propagate.
    pub pre_stop: std::time::Duration,
    /// Then wait at most this long for in-flight requests.
    pub drain_timeout: std::time::Duration,
}

impl Default for DrainOptions {
    fn default() -> Self {
        // ⚠ Matches `gatecast_proxy::DrainOptions` so both listeners in one process
        // drain on the same schedule; a grace period sized for one of them is
        // wrong for the other.
        DrainOptions {
            pre_stop: std::time::Duration::from_secs(5),
            drain_timeout: std::time::Duration::from_secs(15),
        }
    }
}

async fn serve_connection<H: StreamHandler>(
    conn: quinn::Connection,
    handler: Arc<H>,
    mut draining: tokio::sync::watch::Receiver<bool>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let remote = conn.remote_address();
    // To close it ourselves once drained (below).
    let quic = conn.clone();
    // Requests being served on this connection, and a wake-up when one ends.
    let in_flight = Arc::new((std::sync::atomic::AtomicUsize::new(0), tokio::sync::Notify::new()));
    // Extended CONNECT advertised (SETTINGS_ENABLE_CONNECT_PROTOCOL), which
    // is what lets a client open a WebSocket over HTTP/3 (RFC 9220).
    let mut h3_conn = h3::server::builder()
        .enable_extended_connect(true)
        .build(h3_quinn::Connection::new(conn))
        .await?;

    let mut told_to_go = false;
    loop {
        // Draining: GOAWAY once (no new requests), then — once the requests
        // in flight have finished — close the connection ourselves (RFC 9114
        // §5.2). ⚠ `accept` alone would wait for the CLIENT to close, which an
        // idle browser connection never does.
        let accepted = if told_to_go {
            tokio::select! {
                accepted = h3_conn.accept() => accepted,
                _ = all_done(&in_flight) => {
                    // ⚠ Not at once: a request "done" has QUEUED its last
                    // bytes, and `close` discards what is not yet
                    // acknowledged — the response just written could be lost.
                    // The client closes now if it will (as browsers do on
                    // GOAWAY); otherwise a few round trips lets the data land.
                    let linger = (quic.rtt() * 3 + std::time::Duration::from_millis(100))
                        .min(std::time::Duration::from_secs(2));
                    tokio::select! {
                        _ = quic.closed() => {}
                        _ = tokio::time::sleep(linger) => quic.close(0x100u32.into(), b""),
                    }
                    return Ok(());
                }
            }
        } else {
            tokio::select! {
                accepted = h3_conn.accept() => accepted,
                // Only `true` is ever sent, so any change means draining (a
                // closed channel too: the listener has stopped).
                _ = draining.changed() => {
                    told_to_go = true;
                    // ⚠ 1, not 0: GOAWAY carries the first stream id NOT
                    // processed (RFC 9114 §5.2), and `shutdown(n)` sends the
                    // last accepted + n. With 0 a request already being
                    // served was announced as refused, and the client
                    // abandoned it.
                    h3_conn.shutdown(1).await?;
                    continue;
                }
            }
        };
        match accepted {
            Ok(Some(resolver)) => {
                let handler = Arc::clone(&handler);
                in_flight.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let ended = InFlightGuard(Arc::clone(&in_flight));
                tokio::spawn(async move {
                    let _ended = ended;
                    let (mut req, stream) = match resolver.resolve_request().await {
                        Ok(pair) => pair,
                        Err(err) => {
                            gatecast_core::dp_error!("gatecast-http3: could not resolve request: {err}");
                            return;
                        }
                    };
                    req.extensions_mut().insert(RemoteAddress(remote));
                    // ⚠ SPLIT, so the request body streams while the response
                    // is written — and a WebSocket can read and write at once.
                    let (send, recv) = stream.split();
                    handler
                        .serve(req, RecvBody { inner: recv }, SendHalf { inner: send })
                        .await;
                });
            }
            // The peer closed cleanly.
            Ok(None) => return Ok(()),
            Err(err) => return Err(err.into()),
        }
    }
}

/// Counts a request out of its connection when its task ends, however it ends.
struct InFlightGuard(Arc<(std::sync::atomic::AtomicUsize, tokio::sync::Notify)>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0 .0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        self.0 .1.notify_waiters();
    }
}

/// Resolves once no request is in flight on the connection.
async fn all_done(in_flight: &(std::sync::atomic::AtomicUsize, tokio::sync::Notify)) {
    loop {
        // Registered BEFORE the check (`enable`), so an end between the two
        // still wakes it.
        let ended = in_flight.1.notified();
        tokio::pin!(ended);
        ended.as_mut().enable();
        if in_flight.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            return;
        }
        ended.await;
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A request's body, as it arrives.
pub struct RecvBody {
    inner: h3::server::RequestStream<h3_quinn::RecvStream, Bytes>,
}

impl RecvBody {
    /// The next chunk; `None` once the client has finished sending.
    pub async fn data(&mut self) -> Result<Option<Bytes>, BoxError> {
        use bytes::Buf;
        match self.inner.recv_data().await? {
            Some(mut chunk) => Ok(Some(chunk.copy_to_bytes(chunk.remaining()))),
            None => Ok(None),
        }
    }
}

/// Where a request's response is written.
pub struct SendHalf {
    inner: h3::server::RequestStream<h3_quinn::SendStream<Bytes>, Bytes>,
}

impl SendHalf {
    pub async fn response(&mut self, response: http::Response<()>) -> Result<(), BoxError> {
        Ok(self.inner.send_response(response).await?)
    }

    pub async fn data(&mut self, chunk: Bytes) -> Result<(), BoxError> {
        Ok(self.inner.send_data(chunk).await?)
    }

    /// ⚠ Without it the client waits for a body that never ends.
    pub async fn finish(&mut self) -> Result<(), BoxError> {
        Ok(self.inner.finish().await?)
    }
}

/// Serves one request with its stream: the head, a streaming body, and the
/// half the response (or, after an extended CONNECT, a WebSocket) is written to.
pub trait StreamHandler: Send + Sync + 'static {
    fn serve(
        self: Arc<Self>,
        req: Request<()>,
        body: RecvBody,
        send: SendHalf,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

/// A buffered [`Handler`] serves as a stream handler: the body is collected,
/// the reply written — the behaviour every unary handler had before.
impl<H: Handler> StreamHandler for H {
    fn serve(
        self: Arc<Self>,
        req: Request<()>,
        mut body: RecvBody,
        mut send: SendHalf,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let pending = async move {
            let mut collected = bytes::BytesMut::new();
            loop {
                match body.data().await {
                    Ok(Some(chunk)) => collected.extend_from_slice(&chunk),
                    Ok(None) => break,
                    Err(err) => {
                        gatecast_core::dp_error!("gatecast-http3: recv_data: {err}");
                        return None;
                    }
                }
            }
            Some((req, collected.freeze()))
        };
        Box::pin(async move {
            let Some((req, collected)) = pending.await else {
                return;
            };
            let reply = self.handle(req, collected).await;
            let mut builder = Response::builder()
                .status(reply.status)
                .header("content-type", reply.content_type);
            // Only a complete body has a known length.
            if let ReplyBody::Complete(ref bytes) = reply.body {
                builder = builder.header("content-length", bytes.len().to_string());
            }
            if let Err(err) = send
                .response(builder.body(()).expect("response builder"))
                .await
            {
                gatecast_core::dp_error!("gatecast-http3: send_response: {err}");
                return;
            }
            match reply.body {
                ReplyBody::Complete(bytes) => {
                    if !bytes.is_empty() {
                        if let Err(err) = send.data(bytes).await {
                            gatecast_core::dp_error!("gatecast-http3: send_data: {err}");
                            return;
                        }
                    }
                }
                ReplyBody::Stream(mut rx) => {
                    while let Some(chunk) = rx.recv().await {
                        if let Err(err) = send.data(chunk).await {
                            gatecast_core::dp_error!("gatecast-http3: send_data: {err}");
                            return;
                        }
                    }
                }
            }
            let _ = send.finish().await;
        })
    }
}
