//! Requests the in-process native listener hands to JavaScript, as DATA
//! (`gatecast_proxy::exchange`): each one arrives in JavaScript as an
//! [`Exchange`] — the head and every connection fact as plain values, the body
//! to pull, and either a reply to fill (an ordinary request) or, for an
//! upgrade, a byte pipe (Node's `ws` writes its `101` and frames onto a
//! socket). JavaScript builds a real `IncomingMessage` from it and runs its
//! pipeline unchanged (`packages/gatecast/src/exchange.ts`).

use std::sync::{Arc, Mutex};

use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ErrorStrategy, ThreadSafeCallContext, ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi::JsFunction;
use napi_derive::napi;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};

use crate::forwarder::HeaderPair;

/// TLS as the connection negotiated it — Node's `TLSSocket` vocabulary.
#[napi(object)]
#[derive(Clone)]
pub struct ExchangeTls {
    /// `TLSv1.2` / `TLSv1.3` (`getProtocol()`).
    pub version: Option<String>,
    /// IANA name (`getCipher().standardName`).
    pub cipher: Option<String>,
    pub alpn_protocol: Option<String>,
    pub servername: Option<String>,
    /// The client's chain, leaf first, DER.
    pub peer_chain: Vec<Buffer>,
    /// Verified against the configured client CAs (`authorized`).
    pub authorized: bool,
}

/// The connection a request arrived on.
#[napi(object)]
#[derive(Clone)]
pub struct ExchangeConnection {
    pub remote_address: Option<String>,
    pub remote_port: Option<u32>,
    pub local_address: Option<String>,
    pub local_port: Option<u32>,
    /// `1.1`, `2`, `3`.
    pub protocol: String,
    pub tls: Option<ExchangeTls>,
}

/// A request head as JavaScript reads it.
#[napi(object)]
#[derive(Clone)]
pub struct ExchangeHead {
    pub method: String,
    /// Path and query, as the client sent them.
    pub target: String,
    pub headers: Vec<HeaderPair>,
    pub connection: ExchangeConnection,
    /// An upgrade: answer on `pipe*`, not `respond`.
    pub upgrade: bool,
}

fn head_to_js(head: &gatecast_proxy::exchange::RequestHead, upgrade: bool) -> ExchangeHead {
    let c = &head.connection;
    ExchangeHead {
        method: head.method.clone(),
        target: head.target.clone(),
        headers: head.headers.iter().map(|(name, value)| HeaderPair { name: name.clone(), value: value.clone() }).collect(),
        connection: ExchangeConnection {
            remote_address: c.remote.map(|a| a.ip().to_string()),
            remote_port: c.remote.map(|a| u32::from(a.port())),
            local_address: c.local.map(|a| a.ip().to_string()),
            local_port: c.local.map(|a| u32::from(a.port())),
            protocol: c.protocol.to_string(),
            tls: c.tls.as_ref().map(|t| ExchangeTls {
                version: t.version.clone(),
                cipher: t.cipher.clone(),
                alpn_protocol: t.alpn.clone(),
                servername: t.server_name.clone(),
                peer_chain: t.peer_chain.iter().map(|der| Buffer::from(der.clone())).collect(),
                authorized: t.authorized,
            }),
        },
        upgrade,
    }
}

type Head = (u16, Vec<(String, String)>);

/// One handed-over request, as JavaScript holds it.
#[napi]
pub struct Exchange {
    // Rust values only: a `Buffer` cannot be held across an await.
    head: gatecast_proxy::exchange::RequestHead,
    upgrade: bool,
    body: tokio::sync::Mutex<gatecast_proxy::chunks::ChunkSource>,
    respond: Mutex<Option<tokio::sync::oneshot::Sender<Head>>>,
    sink: Mutex<Option<gatecast_proxy::chunks::ChunkSink>>,
    trailers: Arc<Mutex<Option<http::HeaderMap>>>,
    pipe_reader: Option<Arc<tokio::sync::Mutex<ReadHalf<DuplexStream>>>>,
    pipe_writer: Option<Arc<tokio::sync::Mutex<WriteHalf<DuplexStream>>>>,
}

#[napi]
impl Exchange {
    /// The request line, headers and connection facts.
    #[napi(getter)]
    pub fn head(&self) -> ExchangeHead {
        head_to_js(&self.head, self.upgrade)
    }

    /// The next request body chunk; `null` at the end.
    #[napi]
    pub async fn next(&self) -> Option<Buffer> {
        self.body.lock().await.next().await.map(|b| Buffer::from(b.to_vec()))
    }

    /// Send the status and headers. Once.
    #[napi]
    pub fn respond(&self, status: u32, headers: Vec<HeaderPair>) -> Result<()> {
        let sender = self.respond.lock().map_err(|_| Error::from_reason("poisoned"))?.take();
        let sender = sender.ok_or_else(|| Error::from_reason("respond: already sent, or an upgrade"))?;
        let status = u16::try_from(status).map_err(|_| Error::from_reason("status"))?;
        let _ = sender.send((status, headers.into_iter().map(|h| (h.name, h.value)).collect()));
        Ok(())
    }

    /// A body chunk. ⚠ Await it: it resolves once Rust took the chunk — the
    /// backpressure.
    #[napi]
    pub async fn write(&self, chunk: Buffer) -> Result<()> {
        let sink = self.sink.lock().map_err(|_| Error::from_reason("poisoned"))?.clone();
        let sink = sink.ok_or_else(|| Error::from_reason("write after end"))?;
        sink.write(bytes::Bytes::from(chunk.to_vec())).await.map_err(|_| Error::from_reason("client closed"))
    }

    /// Trailers, sent after the body.
    #[napi]
    pub fn trailers(&self, pairs: Vec<HeaderPair>) -> Result<()> {
        let map = gatecast_proxy::exchange::header_map(&pairs.into_iter().map(|h| (h.name, h.value)).collect::<Vec<_>>());
        *self.trailers.lock().map_err(|_| Error::from_reason("poisoned"))? = Some(map);
        Ok(())
    }

    /// The body is complete.
    #[napi]
    pub fn end(&self) -> Result<()> {
        self.sink.lock().map_err(|_| Error::from_reason("poisoned"))?.take();
        Ok(())
    }

    /// The body will not complete: the client's response ends early.
    #[napi]
    pub fn abort(&self) -> Result<()> {
        if let Some(sink) = self.sink.lock().map_err(|_| Error::from_reason("poisoned"))?.take() {
            sink.abort();
        }
        Ok(())
    }

    /// Upgrade only: the next bytes from the client; `null` at the end.
    #[napi]
    pub async fn pipe_read(&self) -> Result<Option<Buffer>> {
        let reader = self.pipe_reader.as_ref().ok_or_else(|| Error::from_reason("not an upgrade"))?;
        let mut buf = vec![0u8; 64 * 1024];
        let n = reader.lock().await.read(&mut buf).await.map_err(|e| Error::from_reason(e.to_string()))?;
        if n == 0 {
            return Ok(None);
        }
        buf.truncate(n);
        Ok(Some(buf.into()))
    }

    /// Upgrade only: bytes to the client — the `101` head first. ⚠ Await it.
    #[napi]
    pub async fn pipe_write(&self, chunk: Buffer) -> Result<()> {
        let writer = self.pipe_writer.as_ref().ok_or_else(|| Error::from_reason("not an upgrade"))?;
        writer.lock().await.write_all(&chunk).await.map_err(|e| Error::from_reason(e.to_string()))
    }

    /// Upgrade only: no more bytes to the client.
    #[napi]
    pub async fn pipe_end(&self) -> Result<()> {
        let writer = self.pipe_writer.as_ref().ok_or_else(|| Error::from_reason("not an upgrade"))?;
        writer.lock().await.shutdown().await.map_err(|e| Error::from_reason(e.to_string()))
    }
}

/// A JavaScript function that serves handed-over requests, wrapped once,
/// synchronously, so the async `NativeListener.start` can take it by `id` —
/// a `JsFunction` cannot cross an await.
#[napi]
pub struct ExchangeHandler {
    id: u32,
}

static HANDLERS: std::sync::OnceLock<Mutex<std::collections::HashMap<u32, Arc<JsDelegate>>>> = std::sync::OnceLock::new();
static NEXT_HANDLER: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1);

fn handlers() -> &'static Mutex<std::collections::HashMap<u32, Arc<JsDelegate>>> {
    HANDLERS.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

#[napi]
impl ExchangeHandler {
    /// `onExchange(exchange)` is called once per handed-over request;
    /// `onRequestDone(done)`, if given, once per request the listener served
    /// itself — so the host's metrics count it (see `RequestDone`).
    #[napi(constructor)]
    pub fn new(on_exchange: JsFunction, on_request_done: Option<JsFunction>) -> Result<Self> {
        let id = NEXT_HANDLER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut delegate = JsDelegate::new(on_exchange)?;
        if let Some(function) = on_request_done {
            let tsfn: ThreadsafeFunction<RequestDone, ErrorStrategy::Fatal> = function
                .create_threadsafe_function(0, |ctx: ThreadSafeCallContext<RequestDone>| Ok(vec![ctx.value]))?;
            delegate.on_done = Mutex::new(Some(tsfn));
        }
        let delegate = Arc::new(delegate);
        handlers().lock().map_err(|_| Error::from_reason("poisoned"))?.insert(id, delegate);
        Ok(ExchangeHandler { id })
    }

    #[napi(getter)]
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Release the function. ⚠ A thread-safe function holds the Node event
    /// loop open until released; call once the listener has stopped.
    #[napi]
    pub fn release(&self) {
        if let Ok(mut map) = handlers().lock() {
            if let Some(delegate) = map.remove(&self.id) {
                // Released in place: a listener still holding the delegate
                // answers 502 from now on rather than calling a dead function.
                if let Some(function) = delegate.on_exchange.lock().ok().and_then(|mut f| f.take()) {
                    let _ = function.abort();
                }
                if let Some(function) = delegate.on_done.lock().ok().and_then(|mut f| f.take()) {
                    let _ = function.abort();
                }
            }
        }
    }
}

/// The handler registered under `id`.
pub(crate) fn handler(id: u32) -> Option<Arc<JsDelegate>> {
    handlers().lock().ok()?.get(&id).cloned()
}

/// Hands each request to a JavaScript function as an [`Exchange`].
pub(crate) struct JsDelegate {
    on_exchange: Mutex<Option<ThreadsafeFunction<Exchange, ErrorStrategy::Fatal>>>,
    on_done: Mutex<Option<ThreadsafeFunction<RequestDone, ErrorStrategy::Fatal>>>,
}

/// A request the native listener served itself, for the host's metrics.
#[napi(object)]
pub struct RequestDone {
    pub route_type: String,
    pub method: String,
    pub status: u32,
    /// `1.1`, `2`, `3`.
    pub protocol: String,
    pub duration_ms: f64,
    pub bytes_out: Option<f64>,
}

impl JsDelegate {
    /// The observer for `ProxyConfig.request_observer`, when JavaScript gave one.
    pub(crate) fn observer(self: &Arc<Self>) -> Option<gatecast_proxy::telemetry::RequestObserver> {
        self.on_done.lock().ok()?.as_ref()?;
        let delegate = Arc::clone(self);
        Some(Arc::new(move |done: gatecast_proxy::telemetry::RequestDone| {
            if let Some(function) = delegate.on_done.lock().ok().and_then(|f| f.clone()) {
                function.call(
                    RequestDone {
                        route_type: done.route_type.to_string(),
                        method: done.method,
                        status: u32::from(done.status),
                        protocol: done.protocol.to_string(),
                        duration_ms: done.duration_ms,
                        bytes_out: done.bytes_out.map(|b| b as f64),
                    },
                    ThreadsafeFunctionCallMode::NonBlocking,
                );
            }
        }))
    }
}

impl JsDelegate {
    pub(crate) fn new(on_exchange: JsFunction) -> Result<Self> {
        let on_exchange: ThreadsafeFunction<Exchange, ErrorStrategy::Fatal> = on_exchange
            .create_threadsafe_function(0, |ctx: ThreadSafeCallContext<Exchange>| {
                Ok(vec![ctx.value.into_instance(ctx.env)?.as_object(ctx.env).into_unknown()])
            })?;
        Ok(JsDelegate { on_exchange: Mutex::new(Some(on_exchange)), on_done: Mutex::new(None) })
    }
}

/// Pull a request body into a chunk pipe JavaScript reads with `next()`.
fn pump(mut body: gatecast_proxy::UpstreamBody) -> gatecast_proxy::chunks::ChunkSource {
    use http_body_util::BodyExt;
    let (sink, source) = gatecast_proxy::chunks::chunk_pipe(gatecast_proxy::chunks::CHUNK_DEPTH);
    tokio::spawn(async move {
        while let Some(frame) = body.frame().await {
            match frame {
                Ok(frame) => {
                    if let Ok(data) = frame.into_data() {
                        if sink.write(data).await.is_err() {
                            return;
                        }
                    }
                }
                Err(_) => {
                    sink.abort();
                    return;
                }
            }
        }
    });
    source
}

impl gatecast_proxy::exchange::Delegate for JsDelegate {
    fn exchange(
        &self,
        head: gatecast_proxy::exchange::RequestHead,
        body: gatecast_proxy::UpstreamBody,
        upgrade: Option<hyper::upgrade::OnUpgrade>,
    ) -> gatecast_proxy::exchange::DelegateFuture {
        // An upgrade the client actually asked for: bytes, as Node's `ws` writes them.
        let wants_upgrade = upgrade.is_some()
            && head.headers.iter().any(|(n, v)| n.eq_ignore_ascii_case("connection") && v.to_ascii_lowercase().contains("upgrade"));
        let (respond_tx, respond_rx) = tokio::sync::oneshot::channel::<Head>();
        let (sink, source) = gatecast_proxy::chunks::chunk_pipe(gatecast_proxy::chunks::CHUNK_DEPTH);
        let trailers = Arc::new(Mutex::new(None));
        let (pipe_near, pipe_reader, pipe_writer) = if wants_upgrade {
            let (near, far) = tokio::io::duplex(64 * 1024);
            let (reader, writer) = tokio::io::split(far);
            (Some(near), Some(Arc::new(tokio::sync::Mutex::new(reader))), Some(Arc::new(tokio::sync::Mutex::new(writer))))
        } else {
            (None, None, None)
        };
        let exchange = Exchange {
            head,
            upgrade: wants_upgrade,
            body: tokio::sync::Mutex::new(pump(body)),
            respond: Mutex::new((!wants_upgrade).then_some(respond_tx)),
            sink: Mutex::new((!wants_upgrade).then_some(sink)),
            trailers: Arc::clone(&trailers),
            pipe_reader,
            pipe_writer,
        };
        let status = match self.on_exchange.lock().ok().and_then(|f| f.clone()) {
            Some(function) => function.call(exchange, ThreadsafeFunctionCallMode::NonBlocking),
            None => napi::Status::Closing,
        };
        Box::pin(async move {
            if status != napi::Status::Ok {
                return gatecast_proxy::exchange::unavailable("the JavaScript pipeline refused the request");
            }
            if let (Some(near), Some(upgrade)) = (pipe_near, upgrade) {
                return gatecast_proxy::exchange::upgrade_over(near, upgrade).await;
            }
            match respond_rx.await {
                Ok((status, headers)) => gatecast_proxy::exchange::reply(status, &headers, source, trailers),
                // Dropped without an answer: the JavaScript side failed.
                Err(_) => gatecast_proxy::exchange::unavailable("the JavaScript pipeline did not answer"),
            }
        })
    }
}
