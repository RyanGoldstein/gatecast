//! The `forward` stage as a NATIVE module in a TypeScript pipeline.
//!
//! ⚠ This is the crossing the chunk bridge exists for. The listener is Node's,
//! the hooks are JavaScript, and the request goes upstream from Rust — with
//! the body STREAMED across the boundary in both directions rather than
//! buffered on either side:
//!
//! ```text
//!   Node req ──chunks──▶ ChunkSink ──mpsc(8)──▶ PipeBody ──▶ hyper client ──▶ backend
//!   Node res ◀──next()── ResponseSource ◀──mpsc(8)── pump ◀── hyper body ◀── backend
//! ```
//!
//! Both channels are bounded, so a slow backend throttles the Node producer
//! (its `write()` promise does not resolve) and a slow client throttles the
//! Rust pump (its `send` does not complete) — backpressure end to end, with no
//! request held whole in memory anywhere.
//!
//! What crosses is the CONTEXT, not the socket: method, path, headers, the
//! chosen backend by NAME and the verified principal. Everything the
//! TypeScript stages decided arrives here as data, and `forward_upstream` —
//! the same function the Rust listener calls — does the rest. That is how a
//! request forwarded natively under a JavaScript listener looks identical to
//! one forwarded by the Rust listener: there is one forwarder.

use std::sync::{Arc, Mutex};

use http_body_util::BodyExt;
use napi::bindgen_prelude::*;
use napi_derive::napi;

use crate::chunks::ChunkSink;

/// How the native forwarder is configured — the subset of `ProxyConfig` a
/// TypeScript server owns.
#[napi(object)]
pub struct NativeForwarderOptions {
    /// JSON object of backend name → URL (`http://` or `https://`).
    pub backends: String,
    /// PEM bundle of CAs that sign upstream certificates. Without it, only the
    /// public web PKI is trusted — wrong for anything in-cluster.
    pub upstream_ca_pem: Option<String>,
    /// The proxy's own certificate chain (PEM) for backends requiring mTLS —
    /// with `upstream_client_key_pem`. The TypeScript `upstreamTls.clientCert`.
    pub upstream_client_cert_pem: Option<String>,
    pub upstream_client_key_pem: Option<String>,
    /// `both` (default), `standard`, `legacy` or `none` — see `forwarded.rs`.
    pub forwarded: Option<String>,
    /// The header the verified caller's id is asserted in.
    pub principal_header: Option<String>,
    /// Also send the verified claims (JSON) in this header — `principalHeader.claimsName`.
    pub claims_header: Option<String>,
    /// PEM bundle for the HTTP/3 upstream client. Present = upgrade backends
    /// that advertise `h3`, discovered from their responses.
    pub http3_ca_pem: Option<String>,
    /// Backends never to upgrade, whatever they advertise.
    pub http3_opt_out: Option<Vec<String>>,
}

/// One header, as a pair — repeated headers are repeated pairs.
#[napi(object)]
#[derive(Clone)]
pub struct HeaderPair {
    pub name: String,
    pub value: String,
}

/// Everything the pipeline decided about a request, as data.
#[napi(object)]
pub struct ForwardHead {
    pub method: String,
    /// Path and query, as the backend should see it.
    pub path: String,
    pub headers: Vec<HeaderPair>,
    /// The backend by configured NAME. Discovery is keyed by it.
    pub backend: String,
    pub principal_id: Option<String>,
    pub principal_claims: Option<String>,
    /// The request's declared length, when the client sent one. Reported
    /// upstream as `Content-Length` rather than converted to chunked.
    pub content_length: Option<f64>,
    /// A BUFFERED body — a hook read or replaced it — sent whole instead of
    /// over the pipe. ⚠ This is what makes a retry possible: the Rust forwarder
    /// retries only a body it can send again. With it set, `sink()` is unused.
    pub body: Option<Buffer>,
}

/// The response head; the body is read separately through `ForwardCall::body`.
#[napi(object)]
pub struct ForwardResponse {
    pub status: u16,
    pub headers: Vec<HeaderPair>,
}

#[napi]
pub struct NativeForwarder {
    config: Arc<gatecast_proxy::ProxyConfig>,
    client: gatecast_proxy::HttpClient,
}

#[napi]
impl NativeForwarder {
    #[napi(factory)]
    pub fn create(options: NativeForwarderOptions) -> Result<NativeForwarder> {
        let _ = rustls::crypto::ring::default_provider().install_default();

        let mut backends = std::collections::HashMap::new();
        for (name, url) in gatecast_core::config::parse_backends(&options.backends)
            .map_err(|err| Error::from_reason(format!("backends: {err}")))?
        {
            backends.insert(name, gatecast_proxy::Backend::parse(&url));
        }
        let first = backends
            .get("default")
            .or_else(|| backends.values().next())
            .cloned()
            .ok_or_else(|| Error::from_reason("backends: at least one backend is required"))?;

        let mut config = gatecast_proxy::ProxyConfig::new(first);
        config.backends = backends;
        config.upstream_roots = match options.upstream_ca_pem.as_deref() {
            Some(pem) => Some(roots_from_pem(pem, "upstreamCaPem")?),
            None => None,
        };
        config.upstream_client_cert = match (options.upstream_client_cert_pem.as_deref(), options.upstream_client_key_pem.as_deref()) {
            (Some(cert), Some(key)) => Some(client_cert_from_pem(cert, key)?),
            (None, None) => None,
            _ => {
                return Err(Error::from_reason(
                    "upstreamClientCertPem and upstreamClientKeyPem must be given together",
                ))
            }
        };
        if let Some(mode) = options.forwarded.as_deref() {
            config.forwarded = gatecast_core::forwarded::ForwardedMode::parse(mode).ok_or_else(|| {
                Error::from_reason(format!("forwarded: {mode:?} is not both, standard, legacy or none"))
            })?;
        }
        if let Some(name) = options.principal_header {
            http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|err| Error::from_reason(format!("principalHeader: {err}")))?;
            config.principal_header = name;
        }
        if let Some(name) = options.claims_header {
            http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|err| Error::from_reason(format!("claimsHeader: {err}")))?;
            config.claims_header = Some(name);
        }
        if let Some(pem) = options.http3_ca_pem.as_deref() {
            let roots = roots_from_pem(pem, "http3CaPem")?;
            let client = gatecast_http3::Http3Client::new(
                roots,
                gatecast_http3::ClientOptions {
                    connect_timeout: std::time::Duration::from_secs(5),
                    request_timeout: std::time::Duration::from_secs(30),
                },
            )
            .map_err(|err| Error::from_reason(format!("http3 client: {err}")))?;
            config.http3 = Some(Arc::new(client));
        }
        // ⚠ Discovery is on whenever the forwarder is, as in the TypeScript
        // server: recording what backends advertise costs a header read and
        // makes "which backends WOULD upgrade" answerable before anything acts.
        config.upstream_alt_svc = Some(Arc::new(Mutex::new(
            gatecast_core::altsvc::UpstreamAltSvc::new(options.http3_opt_out.unwrap_or_default()),
        )));

        let client = gatecast_proxy::upstream_client(config.upstream_roots.clone(), config.upstream_client_cert.clone());
        Ok(NativeForwarder { config: Arc::new(config), client })
    }

    /// Begin forwarding. The request body goes in through `ForwardCall::sink`;
    /// the response comes back through `ForwardCall::response` and `body`.
    ///
    /// ⚠ Returns synchronously and refuses an unknown backend HERE, before
    /// anything is spawned — the TypeScript stage answers "Unknown backend"
    /// itself and never reaches this, but a forwarder that would happily
    /// forward to nowhere is not one to rely on that.
    #[napi]
    pub fn forward(&self, head: ForwardHead) -> Result<ForwardCall> {
        let backend = self
            .config
            .backends
            .get(&head.backend)
            .cloned()
            .ok_or_else(|| Error::from_reason(format!("unknown backend: {}", head.backend)))?;

        let mut builder = http::Request::builder().method(head.method.as_str()).uri(head.path.as_str());
        for pair in &head.headers {
            builder = builder.header(pair.name.as_str(), pair.value.as_str());
        }
        let (parts, ()) = builder
            .body(())
            .map_err(|err| Error::from_reason(format!("request head: {err}")))?
            .into_parts();

        let principal = head.principal_id.map(|id| gatecast_proxy::module::Principal {
            id,
            claims: head.principal_claims.unwrap_or_else(|| "{}".to_string()),
            ..Default::default()
        });
        let declared = head.content_length.map(|n| n as u64);

        let (sink, source) = gatecast_proxy::chunks::chunk_pipe(gatecast_proxy::chunks::CHUNK_DEPTH);
        let body = match head.body {
            Some(buffered) => gatecast_proxy::UpstreamRequestBody::Buffered(bytes::Bytes::from(buffered.to_vec())),
            None => gatecast_proxy::UpstreamRequestBody::Streamed(
                gatecast_proxy::chunks::PipeBody::new(source, declared).boxed(),
            ),
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let config = Arc::clone(&self.config);
        let client = self.client.clone();
        let name = head.backend;
        tokio::spawn(async move {
            let response = gatecast_proxy::forward_upstream(
                parts,
                body,
                &backend,
                Some(&name),
                principal.as_ref(),
                &config,
                &client,
            )
            .await;
            // A dropped receiver means the caller went away; nothing to do.
            let _ = tx.send(response);
        });

        Ok(ForwardCall {
            sink: Mutex::new(Some(sink)),
            outcome: tokio::sync::Mutex::new(Some(rx)),
            body: Mutex::new(None),
        })
    }

    /// Stop upgrading a backend to HTTP/3 — the reconfigure endpoint's
    /// override, applied to the discovery state the native forwarder owns.
    #[napi]
    pub fn opt_out(&self, backend: String) {
        if let Some(known) = self.config.upstream_alt_svc.as_ref() {
            if let Ok(mut known) = known.lock() {
                known.opt_out(&backend);
            }
        }
    }

    /// Undo `opt_out`.
    #[napi]
    pub fn allow(&self, backend: String) {
        if let Some(known) = self.config.upstream_alt_svc.as_ref() {
            if let Ok(mut known) = known.lock() {
                known.allow(&backend);
            }
        }
    }

    /// Retries the native forwarder has made, process-wide — for the host to
    /// fold into its own `forward.retries` instrument.
    #[napi(getter)]
    pub fn retries(&self) -> f64 {
        gatecast_proxy::FORWARD_RETRIES.load(std::sync::atomic::Ordering::Relaxed) as f64
    }

    /// Backends currently known to speak HTTP/3.
    #[napi]
    pub fn live_backends(&self) -> Vec<String> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        self.config
            .upstream_alt_svc
            .as_ref()
            .and_then(|known| known.lock().ok().map(|mut k| k.live_backends(now)))
            .unwrap_or_default()
    }
}

/// One request in flight.
#[napi]
pub struct ForwardCall {
    sink: Mutex<Option<gatecast_proxy::chunks::ChunkSink>>,
    outcome: tokio::sync::Mutex<Option<tokio::sync::oneshot::Receiver<http::Response<gatecast_proxy::ProxyBody>>>>,
    body: Mutex<Option<gatecast_proxy::ProxyBody>>,
}

#[napi]
impl ForwardCall {
    /// The request body's sink. Taken ONCE; a second call is an error rather
    /// than a second writer, because two producers on one body is corruption.
    #[napi]
    pub fn sink(&self) -> Result<ChunkSink> {
        let sink = self
            .sink
            .lock()
            .map_err(|_| Error::from_reason("sink poisoned"))?
            .take()
            .ok_or_else(|| Error::from_reason("sink already taken"))?;
        Ok(ChunkSink::wrap(sink))
    }

    /// The response head, once the backend answers (or the forwarder gives up).
    ///
    /// ⚠ Resolves as soon as the HEAD arrives — the body is still streaming
    /// from upstream, exactly as with Node's `IncomingMessage`. Read it with
    /// `body()`.
    #[napi]
    pub async fn response(&self) -> Result<ForwardResponse> {
        let receiver = {
            let mut guard = self.outcome.lock().await;
            guard.take().ok_or_else(|| Error::from_reason("response already taken"))?
        };
        let response = receiver
            .await
            .map_err(|_| Error::from_reason("forwarder task ended without a response"))?;
        let (parts, body) = response.into_parts();
        let headers = parts
            .headers
            .iter()
            .filter_map(|(name, value)| {
                value.to_str().ok().map(|text| HeaderPair { name: name.as_str().to_string(), value: text.to_string() })
            })
            .collect();
        *self.body.lock().map_err(|_| Error::from_reason("body poisoned"))? = Some(body);
        Ok(ForwardResponse { status: parts.status.as_u16(), headers })
    }

    /// The response body, pulled chunk by chunk. Available after `response()`.
    #[napi]
    pub fn body(&self) -> Result<ResponseSource> {
        let body = self
            .body
            .lock()
            .map_err(|_| Error::from_reason("body poisoned"))?
            .take()
            .ok_or_else(|| Error::from_reason("body not available: await response() first, and take it once"))?;
        Ok(ResponseSource::pump(body))
    }
}

/// The JavaScript end of a response body: `next()` until it returns `null`.
///
/// ⚠ PULL, not push. Node reads when it wants the next chunk, and the pump
/// behind this blocks on a bounded channel until it does — so a client that
/// stops reading stops the upstream, rather than filling the proxy's memory.
#[napi]
pub struct ResponseSource {
    source: tokio::sync::Mutex<gatecast_proxy::chunks::ChunkSource>,
    failed: Arc<Mutex<Option<String>>>,
}

impl ResponseSource {
    fn pump(mut body: gatecast_proxy::ProxyBody) -> ResponseSource {
        let (sink, source) = gatecast_proxy::chunks::chunk_pipe(gatecast_proxy::chunks::CHUNK_DEPTH);
        let failed = Arc::new(Mutex::new(None));
        let failure = Arc::clone(&failed);
        tokio::spawn(async move {
            while let Some(frame) = body.frame().await {
                match frame {
                    Ok(frame) => {
                        if let Ok(data) = frame.into_data() {
                            if sink.write(data).await.is_err() {
                                // The reader went away — a client disconnect.
                                // Stop pulling from upstream; dropping the
                                // body closes that side too.
                                return;
                            }
                        }
                    }
                    Err(err) => {
                        if let Ok(mut slot) = failure.lock() {
                            *slot = Some(err.to_string());
                        }
                        sink.abort();
                        return;
                    }
                }
            }
            sink.finish();
        });
        ResponseSource { source: tokio::sync::Mutex::new(source), failed }
    }
}

#[napi]
impl ResponseSource {
    /// The next chunk, or `null` at the end. Rejects if the upstream body
    /// failed mid-stream, so a truncated response is an error and not a
    /// shorter success.
    #[napi]
    pub async fn next(&self) -> Result<Option<Buffer>> {
        let chunk = {
            let mut source = self.source.lock().await;
            source.next().await
        };
        match chunk {
            Some(bytes) => Ok(Some(Buffer::from(bytes.to_vec()))),
            None => {
                let failed = self.failed.lock().ok().and_then(|slot| slot.clone());
                match failed {
                    Some(why) => Err(Error::from_reason(format!("upstream body failed: {why}"))),
                    None => Ok(None),
                }
            }
        }
    }
}

fn roots_from_pem(pem: &str, field: &str) -> Result<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();
    let mut added = 0usize;
    for cert in rustls_pemfile::certs(&mut pem.as_bytes()) {
        let cert = cert.map_err(|err| Error::from_reason(format!("{field}: {err}")))?;
        roots.add(cert).map_err(|err| Error::from_reason(format!("{field}: {err}")))?;
        added += 1;
    }
    if added == 0 {
        return Err(Error::from_reason(format!(
            "{field} contained no certificates — every upstream would fail certificate \
             validation, which looks like a network fault rather than a config one"
        )));
    }
    Ok(roots)
}

fn client_cert_from_pem(cert_pem: &str, key_pem: &str) -> Result<gatecast_proxy::UpstreamClientCert> {
    let certs = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|err| Error::from_reason(format!("upstreamClientCertPem: {err}")))?;
    if certs.is_empty() {
        return Err(Error::from_reason("upstreamClientCertPem contained no certificates"));
    }
    let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())
        .map_err(|err| Error::from_reason(format!("upstreamClientKeyPem: {err}")))?
        .ok_or_else(|| Error::from_reason("upstreamClientKeyPem contained no private key"))?;
    Ok(gatecast_proxy::UpstreamClientCert { certs, key })
}
