//! An HTTP/3 client, for forwarding to backends that speak it.
//!
//! # Why a pool, and what it is actually for
//!
//! The win from HTTP/3 upstream is NOT the first request — that pays a QUIC
//! handshake like any other. It is every request after it: one connection
//! carries many concurrent streams with no head-of-line blocking between them,
//! so a proxy fanning requests at one backend stops queueing them behind each
//! other the way it does on a single HTTP/1.1 connection.
//!
//! That only happens if the connection is REUSED. A client that reconnected per
//! request would be strictly worse than the HTTP/1.1 path it replaced: same
//! round trips, plus a TLS handshake, plus a boundary crossing. So the pool is
//! the feature, not an optimisation of it.
//!
//! # ⚠ Scope
//!
//! Unary requests: a whole request body in, a whole response body out. That is
//! what a REST-shaped API is, and it matches the listener's own documented
//! scope in this crate. Streaming a response back as it arrives is the obvious
//! next step and is NOT done — a caller that needs it should stay on the
//! HTTP/1.1 path, which streams today.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes};
use h3::client::SendRequest;
use http::{Request, Response};
use tokio::sync::Mutex;

/// What went wrong, in terms the caller can act on.
#[derive(Debug)]
pub enum ClientError {
    /// The QUIC handshake did not complete — wrong port, no listener, bad certificate.
    Connect(String),
    /// Connected, but the exchange failed or the peer went away mid-request.
    Request(String),
    /// Exceeded `request_timeout`.
    Timeout,
    /// The authority could not be parsed or resolved.
    Address(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Connect(why) => write!(f, "connect: {why}"),
            ClientError::Request(why) => write!(f, "request: {why}"),
            ClientError::Timeout => write!(f, "timed out"),
            ClientError::Address(why) => write!(f, "address: {why}"),
        }
    }
}

impl std::error::Error for ClientError {}

/// How the client behaves. Every bound is explicit — a proxy that waits
/// forever on an upstream turns one slow backend into an outage.
#[derive(Debug, Clone, Copy)]
pub struct ClientOptions {
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
}

impl Default for ClientOptions {
    fn default() -> Self {
        ClientOptions {
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
        }
    }
}

struct Pooled {
    send: SendRequest<h3_quinn::OpenStreams, Bytes>,
    /// Kept so the connection's driver task is cancelled when this is dropped.
    _driver: tokio::task::JoinHandle<()>,
}

/// A pooled HTTP/3 client.
pub struct Http3Client {
    /// ⚠ TWO endpoints, one per address family, because QUIC runs on a UDP
    /// socket and a socket bound to `0.0.0.0` cannot send to an IPv6 peer —
    /// quinn rejects it as `invalid remote address` rather than failing at the
    /// network. A single IPv4 endpoint made every backend whose name resolves
    /// to IPv6 unreachable, `localhost` included, and in a cluster that is DNS's
    /// choice rather than ours.
    ///
    /// Lazily created: a deployment that never sees one family never binds a
    /// socket for it.
    endpoints: Mutex<HashMap<bool, quinn::Endpoint>>,
    client_config: quinn::ClientConfig,
    options: ClientOptions,
    /// How many QUIC handshakes this client has completed.
    ///
    /// ⚠ Exposed because it is the ONLY honest measure of whether pooling
    /// works. A test asserting the pool's SIZE passed against a client that
    /// reconnected on every request and overwrote the entry each time — same
    /// size, four times the latency. What matters is how many handshakes
    /// happened, so that is what is counted.
    handshakes: std::sync::atomic::AtomicUsize,
    /// One entry per authority. ⚠ A `tokio::Mutex`, not a `std` one: the
    /// critical section awaits a handshake on a miss, and holding a blocking
    /// lock across an await stalls every other task on the runtime.
    pool: Mutex<HashMap<String, Pooled>>,
}

impl Http3Client {
    /// Build a client trusting the given roots.
    ///
    /// ⚠ `roots` is required rather than defaulted to the system store. A proxy
    /// deciding for itself which CAs to trust for upstream traffic is a
    /// decision that belongs to whoever deployed it — and silently trusting the
    /// public web PKI for an in-cluster backend is the wrong default in both
    /// directions.
    pub fn new(
        roots: rustls::RootCertStore,
        options: ClientOptions,
    ) -> Result<Self, ClientError> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut tls = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        // Without this the handshake fails with no_application_protocol, and
        // the error names neither side.
        tls.alpn_protocols = vec![b"h3".to_vec()];

        let quic = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
            .map_err(|err| ClientError::Connect(format!("tls config: {err}")))?;

        Ok(Http3Client {
            endpoints: Mutex::new(HashMap::new()),
            client_config: quinn::ClientConfig::new(Arc::new(quic)),
            options,
            handshakes: std::sync::atomic::AtomicUsize::new(0),
            pool: Mutex::new(HashMap::new()),
        })
    }

    /// Send one request, reusing a pooled connection when there is a live one.
    ///
    /// ⚠ Retries ONCE on a pooled connection that turns out to be dead, and
    /// only then. A QUIC connection can be closed by the peer, time out, or be
    /// killed by a NAT rebinding between requests, and the failure surfaces at
    /// `send_request` rather than at the socket — so a pool that never retried
    /// would return a spurious error the first time any backend restarted.
    /// Retrying more than once would turn a genuinely broken upstream into a
    /// retry storm.
    pub async fn request(
        &self,
        authority: &str,
        req: Request<()>,
        body: Bytes,
    ) -> Result<(Response<()>, Bytes), ClientError> {
        match self.attempt(authority, clone_request(&req), body.clone()).await {
            Ok(response) => Ok(response),
            Err(ClientError::Request(_)) => {
                // Drop the entry and rebuild it — see above.
                self.pool.lock().await.remove(authority);
                self.attempt(authority, req, body).await
            }
            Err(other) => Err(other),
        }
    }

    async fn attempt(
        &self,
        authority: &str,
        req: Request<()>,
        body: Bytes,
    ) -> Result<(Response<()>, Bytes), ClientError> {
        let mut send = self.connection_for(authority).await?;

        let exchange = async {
            let mut stream = send
                .send_request(req)
                .await
                .map_err(|err| ClientError::Request(format!("send: {err}")))?;

            if !body.is_empty() {
                stream
                    .send_data(body)
                    .await
                    .map_err(|err| ClientError::Request(format!("body: {err}")))?;
            }
            stream
                .finish()
                .await
                .map_err(|err| ClientError::Request(format!("finish: {err}")))?;

            let response = stream
                .recv_response()
                .await
                .map_err(|err| ClientError::Request(format!("response: {err}")))?;

            let mut collected = Vec::new();
            while let Some(mut chunk) = stream
                .recv_data()
                .await
                .map_err(|err| ClientError::Request(format!("read: {err}")))?
            {
                collected.extend_from_slice(chunk.copy_to_bytes(chunk.remaining()).as_ref());
            }
            Ok((response, Bytes::from(collected)))
        };

        match tokio::time::timeout(self.options.request_timeout, exchange).await {
            Ok(result) => result,
            Err(_) => Err(ClientError::Timeout),
        }
    }

    /// A live `SendRequest` for an authority, from the pool or newly connected.
    async fn connection_for(
        &self,
        authority: &str,
    ) -> Result<SendRequest<h3_quinn::OpenStreams, Bytes>, ClientError> {
        let mut pool = self.pool.lock().await;
        if let Some(existing) = pool.get(authority) {
            // ⚠ Cloned, not borrowed. `SendRequest` multiplexes: several
            // concurrent requests share one connection, which is the entire
            // reason for HTTP/3 here. Handing out an exclusive handle would
            // serialise them and give back the head-of-line blocking we came
            // to avoid.
            return Ok(existing.send.clone());
        }

        let addresses = resolve(authority)?;
        let server_name = authority
            .rsplit_once(':')
            .map(|(host, _)| host)
            .unwrap_or(authority)
            .trim_matches(|c| c == '[' || c == ']')
            .to_string();

        // ⚠ Try EVERY resolved address, not just the first.
        //
        // A name routinely resolves to both families, and only one of them may
        // have something listening — `localhost` is the everyday example, where
        // `::1` comes first and a server bound to `127.0.0.1` is not on it. A
        // client taking `.next()` and stopping reports a timeout for a backend
        // that is up, and which address the resolver happens to return first is
        // not something a deployment controls.
        //
        // Sequential rather than concurrent (real Happy Eyeballs races them):
        // the failure here is fast — no listener answers a QUIC Initial — and
        // racing sockets would complicate shutdown for a case measured in the
        // tens of milliseconds.
        let mut last: Option<ClientError> = None;
        let mut conn = None;
        for addr in addresses {
            let endpoint = self.endpoint_for(addr.is_ipv6()).await?;
            let connecting = match endpoint.connect(addr, &server_name) {
                Ok(connecting) => connecting,
                Err(err) => {
                    last = Some(ClientError::Connect(format!("{authority} via {addr}: {err}")));
                    continue;
                }
            };
            match tokio::time::timeout(self.options.connect_timeout, connecting).await {
                Ok(Ok(established)) => {
                    conn = Some(established);
                    break;
                }
                Ok(Err(err)) => {
                    last = Some(ClientError::Connect(format!("{authority} via {addr}: {err}")));
                }
                Err(_) => last = Some(ClientError::Timeout),
            }
        }
        let Some(conn) = conn else {
            return Err(last.unwrap_or_else(|| {
                ClientError::Address(format!("{authority}: resolved to nothing"))
            }));
        };

        let (mut driver, send) = h3::client::new(h3_quinn::Connection::new(conn))
            .await
            .map_err(|err| ClientError::Connect(format!("h3: {err}")))?;
        self.handshakes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        // ⚠ The driver must keep running for the connection to work at all — it
        // is what processes control streams and settings. Dropping this handle
        // aborts it, which is exactly what should happen when the pool entry is
        // evicted, and is why it is stored rather than detached.
        let driver_task = tokio::spawn(async move {
            let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
        });

        pool.insert(
            authority.to_string(),
            Pooled { send: send.clone(), _driver: driver_task },
        );
        Ok(send)
    }

    /// The client endpoint for an address family, binding one on first use.
    async fn endpoint_for(&self, ipv6: bool) -> Result<quinn::Endpoint, ClientError> {
        let mut endpoints = self.endpoints.lock().await;
        if let Some(existing) = endpoints.get(&ipv6) {
            return Ok(existing.clone());
        }
        let bind: std::net::SocketAddr =
            if ipv6 { "[::]:0".parse().unwrap() } else { "0.0.0.0:0".parse().unwrap() };
        let mut endpoint = quinn::Endpoint::client(bind)
            .map_err(|err| ClientError::Connect(format!("bind {bind}: {err}")))?;
        endpoint.set_default_client_config(self.client_config.clone());
        endpoints.insert(ipv6, endpoint.clone());
        Ok(endpoint)
    }

    /// Forget every pooled connection, closing them.
    pub async fn clear(&self) {
        self.pool.lock().await.clear();
    }

    /// How many authorities are currently pooled — for tests and telemetry.
    pub async fn pooled(&self) -> usize {
        self.pool.lock().await.len()
    }

    /// QUIC handshakes completed since this client was built.
    ///
    /// ⚠ The number that proves pooling. `pooled()` counts entries and cannot
    /// distinguish a reused connection from a replaced one.
    pub fn handshakes(&self) -> usize {
        self.handshakes.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// `host:port` → every address it resolves to, in resolver order.
fn resolve(authority: &str) -> Result<Vec<std::net::SocketAddr>, ClientError> {
    use std::net::ToSocketAddrs;
    let addresses: Vec<_> = authority
        .to_socket_addrs()
        .map_err(|err| ClientError::Address(format!("{authority}: {err}")))?
        .collect();
    if addresses.is_empty() {
        return Err(ClientError::Address(format!("{authority}: resolved to nothing")));
    }
    Ok(addresses)
}

/// `Request<()>` is not `Clone`; the retry path needs a second copy.
fn clone_request(req: &Request<()>) -> Request<()> {
    let mut out = Request::builder().method(req.method().clone()).uri(req.uri().clone());
    if let Some(headers) = out.headers_mut() {
        *headers = req.headers().clone();
    }
    out.body(()).expect("cloned request builds")
}
