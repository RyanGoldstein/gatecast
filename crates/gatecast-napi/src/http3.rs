//! The QUIC listener, startable from Node — and served by Node's pipeline.
//!
//! An HTTP/3 request arrives in Rust; the routes, path policy, auth and hooks
//! are JavaScript. Each request therefore becomes an HTTP/1.1 exchange over a
//! private in-memory PIPE (`gatecast_proxy::h3_bridge`): Rust holds one end, and
//! JavaScript receives the other through `onConnection(pipe, remoteAddress,
//! remotePort)`, wraps it in a `Duplex` socket carrying that address, and hands
//! it to its own HTTP server (`server.emit('connection', socket)`). Node's own
//! HTTP stack then builds the request — the pipeline runs exactly as for TCP.
//!
//! - **The client's address** is the QUIC peer, passed as an argument: no
//!   header to forge, no token, no listener anyone else could reach.
//! - **Bodies stream** both ways; `write()` resolves only once Rust has taken
//!   the chunk, so an awaiting writer is throttled (the backpressure).
//! - **WebSockets over HTTP/3** (RFC 9220) arrive as an HTTP/1.1 `Upgrade` on
//!   the same pipe, so the server's `upgrade` handling serves them.
//!
//! It previously forwarded every request straight to the first backend,
//! bypassing all of the above.

use std::sync::Arc;

use napi::bindgen_prelude::*;
use napi::threadsafe_function::{
    ErrorStrategy, ThreadSafeCallContext, ThreadsafeFunction, ThreadsafeFunctionCallMode,
};
use napi_derive::napi;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::sync::{Mutex, Notify};

/// Options for [`Http3Listener::start`].
#[napi(object)]
pub struct Http3ListenerOptions {
    /// UDP port to bind. `0` asks the OS for one, readable afterwards via `port`.
    pub port: u16,
    /// PEM certificate chain. ⚠ Required: HTTP/3 mandates TLS, there is no
    /// plaintext QUIC to fall back to.
    pub cert: String,
    /// PEM private key (PKCS#8).
    pub key: String,
    /// Keep accepting this long after `stop()`, while endpoints propagate.
    pub pre_stop_ms: Option<u32>,
    /// Then wait at most this long for in-flight requests.
    pub drain_timeout_ms: Option<u32>,
    /// Behind an AWS NLB's QUIC listener: this target's server ID, as the
    /// Load Balancer Controller injects it (`AWS_LBC_QUIC_SERVER_ID`, base64)
    /// or as `0x` + 16 hex. Every connection ID then carries it
    /// (`gatecast_http3::QuicLb`). Absent: quinn's own connection IDs.
    pub quic_server_id: Option<String>,
    /// The QUIC-LB config rotation (0–6) in each connection ID's first octet. Default 0.
    pub quic_config_rotation: Option<u32>,
}

/// The QUIC-LB connection IDs a server ID asks for, or none.
pub(crate) fn quic_lb(server_id: Option<&str>, rotation: Option<u32>) -> Result<Option<gatecast_http3::QuicLb>> {
    let Some(id) = server_id else { return Ok(None) };
    let server_id = gatecast_http3::QuicLb::parse_server_id(id).map_err(Error::from_reason)?;
    let rotation = u8::try_from(rotation.unwrap_or(0)).unwrap_or(u8::MAX);
    Ok(Some(gatecast_http3::QuicLb::new(server_id, rotation).map_err(Error::from_reason)?))
}

type PemPair = (Vec<rustls::pki_types::CertificateDer<'static>>, rustls::pki_types::PrivateKeyDer<'static>);

/// A PEM certificate chain and key, or an error naming which is unusable.
pub(crate) fn parse_pem(cert: &str, key: &str) -> Result<PemPair> {
    let certs = rustls_pemfile::certs(&mut cert.as_bytes())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|err| Error::from_reason(format!("cert: {err}")))?;
    if certs.is_empty() {
        return Err(Error::from_reason("cert: no certificates found in PEM"));
    }
    let key = rustls_pemfile::private_key(&mut key.as_bytes())
        .map_err(|err| Error::from_reason(format!("key: {err}")))?
        .ok_or_else(|| Error::from_reason("key: no private key found in PEM"))?;
    Ok((certs, key))
}

/// One HTTP/3 request's private connection, as JavaScript holds it.
#[napi]
pub struct Http3Pipe {
    reader: Arc<Mutex<ReadHalf<DuplexStream>>>,
    writer: Arc<Mutex<WriteHalf<DuplexStream>>>,
}

#[napi]
impl Http3Pipe {
    /// The next bytes Rust sent; `null` at end of stream.
    #[napi]
    pub async fn read(&self) -> Result<Option<Buffer>> {
        let mut buf = vec![0u8; 64 * 1024];
        let n = self
            .reader
            .lock()
            .await
            .read(&mut buf)
            .await
            .map_err(|e| Error::from_reason(e.to_string()))?;
        if n == 0 {
            return Ok(None);
        }
        buf.truncate(n);
        Ok(Some(buf.into()))
    }

    /// Send bytes to Rust. ⚠ Await it: it resolves once Rust has taken them,
    /// which is the backpressure.
    #[napi]
    pub async fn write(&self, chunk: Buffer) -> Result<()> {
        let bytes = chunk.to_vec();
        self.writer
            .lock()
            .await
            .write_all(&bytes)
            .await
            .map_err(|e| Error::from_reason(e.to_string()))
    }

    /// No more bytes from JavaScript.
    #[napi]
    pub async fn end(&self) -> Result<()> {
        self.writer
            .lock()
            .await
            .shutdown()
            .await
            .map_err(|e| Error::from_reason(e.to_string()))
    }
}

/// A new connection for JavaScript: the pipe and the QUIC client's address.
struct Connection {
    pipe: Http3Pipe,
    peer: std::net::SocketAddr,
}

/// Opens a pipe by asking JavaScript to serve its far end.
struct JsOpener {
    on_connection: ThreadsafeFunction<Connection, ErrorStrategy::Fatal>,
}

impl gatecast_proxy::h3_bridge::Opener for JsOpener {
    fn open(&self, peer: std::net::SocketAddr) -> gatecast_proxy::h3_bridge::Opening {
        let (near, far) = tokio::io::duplex(64 * 1024);
        let (reader, writer) = tokio::io::split(far);
        let pipe = Http3Pipe {
            reader: Arc::new(Mutex::new(reader)),
            writer: Arc::new(Mutex::new(writer)),
        };
        let status = self.on_connection.call(
            Connection { pipe, peer },
            ThreadsafeFunctionCallMode::NonBlocking,
        );
        Box::pin(async move {
            if status != napi::Status::Ok {
                return Err(std::io::Error::other(format!(
                    "JavaScript refused the connection: {status:?}"
                )));
            }
            Ok(Box::new(near) as Box<dyn gatecast_proxy::h3_bridge::Io>)
        })
    }
}

/// A running QUIC listener.
#[napi]
pub struct Http3Listener {
    port: u16,
    shutdown: Arc<Notify>,
    /// ⚠ Kept to RELEASE on stop: a thread-safe function is a libuv handle,
    /// and a referenced one holds the Node event loop open (see `HookBridge`).
    on_connection: ThreadsafeFunction<Connection, ErrorStrategy::Fatal>,
    certificates: gatecast_http3::CertificateHandle,
}

#[napi]
impl Http3Listener {
    /// Bind and start serving HTTP/3 into `onConnection(pipe, remoteAddress,
    /// remotePort)`.
    ///
    /// ⚠ Binds SYNCHRONOUSLY: a port clash or unusable certificate is an
    /// error the caller can act on at startup. A QUIC listener that failed to
    /// bind moments later would look like it was running while every client
    /// silently fell back to TCP.
    #[napi(factory)]
    pub fn start(
        options: Http3ListenerOptions,
        on_connection: JsFunction,
    ) -> Result<Http3Listener> {
        // rustls refuses to build a config until a provider is installed.
        let _ = rustls::crypto::ring::default_provider().install_default();

        let (certs, key) = parse_pem(&options.cert, &options.key)?;
        let quic_lb = quic_lb(options.quic_server_id.as_deref(), options.quic_config_rotation)?;

        let on_connection: ThreadsafeFunction<Connection, ErrorStrategy::Fatal> = on_connection
            .create_threadsafe_function(0, |ctx: ThreadSafeCallContext<Connection>| {
                let Connection { pipe, peer } = ctx.value;
                let pipe = pipe
                    .into_instance(ctx.env)?
                    .as_object(ctx.env)
                    .into_unknown();
                let address = ctx
                    .env
                    .create_string(&peer.ip().to_string())?
                    .into_unknown();
                let port = ctx
                    .env
                    .create_uint32(u32::from(peer.port()))?
                    .into_unknown();
                Ok(vec![pipe, address, port])
            })?;

        let port = options.port;
        let server = gatecast_http3::Http3Server::bind_any_with(port, certs, key, gatecast_http3::Http3Options { quic_lb })
            .map_err(|err| Error::from_reason(format!("bind udp/{port}: {err}")))?;
        let port = server.local_addr().port();
        let certificates = server.certificate_handle();

        let drain = gatecast_http3::DrainOptions {
            pre_stop: std::time::Duration::from_millis(u64::from(
                options.pre_stop_ms.unwrap_or(5_000),
            )),
            drain_timeout: std::time::Duration::from_millis(u64::from(
                options.drain_timeout_ms.unwrap_or(15_000),
            )),
        };
        let shutdown = Arc::new(Notify::new());
        let signal = Arc::clone(&shutdown);
        let bridge = gatecast_proxy::h3_bridge::H3Bridge::with_opener(JsOpener {
            on_connection: on_connection.clone(),
        });
        napi::bindgen_prelude::spawn(async move {
            server
                .serve_with_shutdown(
                    Arc::new(bridge),
                    async move { signal.notified().await },
                    drain,
                )
                .await;
        });
        Ok(Http3Listener {
            port,
            shutdown,
            on_connection,
            certificates,
        })
    }

    /// Serve new handshakes with this certificate (a renewal); connections
    /// already open keep theirs. An unusable certificate is an error and the
    /// old one stays.
    #[napi]
    pub fn set_certificate(&self, cert: String, key: String) -> Result<()> {
        let (certs, key) = parse_pem(&cert, &key)?;
        self.certificates.set(certs, key).map_err(|err| Error::from_reason(err.to_string()))
    }

    /// The bound UDP port. Meaningful when `0` was requested.
    ///
    /// ⚠ This is the port the socket is on, NOT necessarily the port to put in
    /// `Alt-Svc`: that one is what a client can reach, which behind a load
    /// balancer is a different number entirely.
    #[napi(getter)]
    pub fn port(&self) -> u32 {
        u32::from(self.port)
    }

    /// Begin shutting down.
    ///
    /// ⚠ Returns IMMEDIATELY; the drain runs on. Idempotent, because a cleanup
    /// path that throws on a second call turns tidy shutdown code into a crash.
    #[napi]
    pub fn stop(&mut self, env: Env) -> Result<()> {
        self.shutdown.notify_waiters();
        // Let the process exit once the drain is done.
        self.on_connection.unref(&env)
    }
}
