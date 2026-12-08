//! A Rust listener hosted inside the Node process.
//!
//! The in-process half of "switch pipelines freely": Node starts this, it owns
//! the public socket, and routes it cannot fully serve are handed to the
//! JavaScript listener on a private port.
//!
//! ## ⚠ Purely additive
//!
//! Nothing here changes how the JavaScript pipeline behaves. A process that
//! never constructs a `NativeListener` is byte-for-byte the process it was
//! before, which is the condition under which this was asked for — and the
//! reason `gatecast-proxy` grew `serve_until` rather than having `serve` changed.
//!
//! ## Why delegation is an address, not a callback
//!
//! A hooked route could be handed back through `HookBridge`, which increment 17
//! measured at 11.5–26µs — cheaper than a localhost HTTP hop. But a *whole
//! request* is not a hook: it needs headers, a streaming body, trailers, status
//! and a streaming response back, plus WebSocket upgrades. Marshalling all of
//! that across the boundary reimplements HTTP on top of a function call, and
//! every feature added to the proxy afterwards has to be added twice.
//!
//! Forwarding to the JavaScript listener costs more per delegated request and
//! reuses the entire existing pipeline unchanged — including the parts nobody
//! has written yet. ⚠ The cost lands only on routes that declare hooks; routes
//! that declare none never leave Rust, which is where the gain was always
//! supposed to come from.

use std::sync::Arc;

use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::sync::Notify;

/// What the embedded listener serves, and where it sends what it cannot.
#[napi(object)]
pub struct NativeListenerOptions {
    /// TCP port. `0` binds an ephemeral port — read it back from `port()`.
    pub port: u32,
    /// `host:port` of the JavaScript listener, for routes needing hooks.
    ///
    /// ⚠ Also the fallback for any route the Rust router declines. A listener
    /// that dropped unmatched requests would turn "the port moved" into
    /// "traffic vanished".
    pub delegate: String,
    /// An `ExchangeHandler`'s `id`: hand what this listener will not serve to
    /// JavaScript as DATA — every connection fact included — instead of
    /// forwarding it to `delegate` over TCP (see `exchange.rs`).
    pub exchange_handler: Option<u32>,
    /// A `NativeTelemetry`'s `id`: record what this listener serves itself
    /// there, for the host's SDK. Absent: recorded nowhere.
    pub telemetry: Option<u32>,
    /// TLS on the listener: PEM certificate chain and key (inline or paths).
    /// Rotated files are picked up without a restart.
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    /// CAs that may issue client certificates (each PEM or a path).
    pub tls_client_ca: Option<Vec<String>>,
    /// `none` | `optional` | `required`. Default: optional with a CA, else none.
    pub tls_client_cert: Option<String>,
    /// ALPN. Default `h2`, `http/1.1`.
    pub tls_alpn: Option<Vec<String>>,
    /// Serve HTTP/3 (QUIC) on this UDP port too, with `tlsCert`/`tlsKey`,
    /// through the SAME pipeline: what Rust serves on TCP it serves here, and
    /// the rest is handed over as data, as TCP is. `0` binds an ephemeral port
    /// (`http3Port()`). ⚠ Advertising it (`altSvcPort`) is separate: the port a
    /// client can reach may differ behind a load balancer.
    pub http3_port: Option<u32>,
    /// Behind an AWS NLB's QUIC listener: the target's QUIC server ID (base64,
    /// as `AWS_LBC_QUIC_SERVER_ID`, or `0x` + 16 hex). ⇄ `Http3Listener`'s.
    pub quic_server_id: Option<String>,
    /// The QUIC-LB config rotation (0–6). Default 0.
    pub quic_config_rotation: Option<u32>,
    /// Headers set on every response this listener serves itself — the
    /// TypeScript `responseHeaders`.
    pub response_headers: Option<Vec<crate::forwarder::HeaderPair>>,
    /// `both` (default) | `standard` | `legacy` | `none`.
    pub forwarded: Option<String>,
    /// Advertise HTTP/3 on this UDP port (`Alt-Svc`), for `maxAge` seconds.
    pub alt_svc_port: Option<u16>,
    pub alt_svc_max_age: Option<u32>,
    /// JSON array of routes — `gatecast_core::config::parse_routes`.
    pub routes: Option<String>,
    /// JSON object of named backends.
    pub backends: Option<String>,
    /// Comma-separated path rules.
    pub allow_paths: Option<String>,
    pub deny_paths: Option<String>,
    pub auth_paths: Option<String>,
    pub public_paths: Option<String>,
    /// Server-wide auth scheme for routes naming none.
    pub default_auth: Option<String>,
    /// The built-in auth methods' settings, TypeScript's `authConfig` (JSON).
    /// ⚠ The caller hands over every route needing a method that
    /// `nativeAuthMethods` did not list for these same settings.
    pub auth_config: Option<String>,
    /// Routes' `graphql` guards: JSON `{ <route name>: <option> }`, run in
    /// Rust as TypeScript runs them (`docs/GRAPHQL.md`).
    pub graphql: Option<String>,
    /// TypeScript's `principalHeader`: the header carrying the verified
    /// principal (default `proxy-principal-id`) and, when set, its claims.
    /// ⚠ Both are stripped from EVERY inbound request, so a renamed header
    /// must be named here or a client could send its own identity.
    pub principal_header: Option<String>,
    pub claims_header: Option<String>,
    /// TypeScript's `stripPrefix`: removed from the path hooks and backends see.
    pub strip_prefix: Option<String>,
    /// The session handoff path (`docs/SESSION.md`): handed over, since the
    /// signer is a JavaScript callback.
    pub session_path: Option<String>,
    /// The session cookie, stripped from every forwarded `Cookie` header.
    pub session_cookie: Option<String>,
    /// `clientAddress.trustedProxies`, comma-separated (unexpanded).
    pub client_trusted_proxies: Option<String>,
    /// `clientAddress.header`: `x-forwarded-for` (default) or `forwarded`.
    pub client_header: Option<String>,
    /// `timeouts.headersMs` / `timeouts.backendHeadersMs`; 0 waits forever.
    pub header_timeout_ms: Option<f64>,
    pub backend_timeout_ms: Option<f64>,
    /// `maxHeaderBytes`. Default 16 KiB.
    pub max_header_bytes: Option<u32>,
    /// `h2c`: HTTP/2 with prior knowledge on a plaintext listener. Default false.
    /// Named explicitly: napi-rs would camel-case it to `h2C`.
    #[napi(js_name = "h2c")]
    pub h2c: Option<bool>,
    /// `websocket.maxMessageBytes`. Default 8 MiB.
    pub ws_max_message_bytes: Option<u32>,
    /// `limits` (`docs/LIMITS.md` §2, §3), as JSON.
    pub limits: Option<String>,
    /// Server-wide `{ allowCidrs, denyCidrs }` (§6), as JSON.
    pub ip_lists: Option<String>,
    /// The pub-sub Redis, for `limits.store: "redis"`.
    pub limits_redis_url: Option<String>,
    pub limits_redis_key_prefix: Option<String>,
    /// `upstreamTls.clientCert`: the proxy's own certificate for https
    /// backends, its key, and the CAs trusted for backends (all PEM).
    pub upstream_client_cert_pem: Option<String>,
    pub upstream_client_key_pem: Option<String>,
    pub upstream_ca_pem: Option<String>,
    /// `upstreamTls.forward`: headers carrying the caller's VERIFIED
    /// certificate. ⚠ Stripped from every request, set only from a verified one.
    pub forward_subject_header: Option<String>,
    pub forward_issuer_header: Option<String>,
    pub forward_fingerprint_header: Option<String>,
    /// Control endpoints this listener hosts, comma-separated.
    pub control_endpoints: Option<String>,
    pub control_prefix: Option<String>,
    /// Status for a path the filter refuses. Default 404, so a disabled path
    /// looks absent rather than advertising that it exists and is withheld.
    pub disabled_path_status: Option<u16>,
    /// Milliseconds to keep accepting after `stop()`, while the orchestrator
    /// stops routing traffic here. ⚠ Default 5000. Zero refuses connections
    /// that were routed microseconds before the signal — see `DrainOptions`.
    pub pre_stop_ms: Option<u32>,
    /// Milliseconds to wait for in-flight connections once accepting stops.
    /// Default 15000.
    pub drain_timeout_ms: Option<u32>,
}

/// A running Rust listener.
#[napi]
pub struct NativeListener {
    port: u16,
    http3_port: Option<u16>,
    shutdown: Arc<Notify>,
    /// Set and notified when serving has ended — the drain included.
    closed: Arc<(std::sync::atomic::AtomicBool, Notify)>,
}

#[napi]
impl NativeListener {
    /// Bind and start serving.
    ///
    /// ⚠ Binds synchronously rather than in the background, so a port clash is
    /// an error the caller can act on at startup — a listener that failed to
    /// bind five milliseconds after `start()` returned would look like it was
    /// running and silently serve nothing.
    #[napi(factory)]
    pub async fn start(options: NativeListenerOptions) -> Result<NativeListener> {
        let delegate = gatecast_proxy::Backend::parse(&options.delegate.clone());
        let mut config = gatecast_proxy::ProxyConfig::new(delegate.clone());
        config.delegate = Some(delegate);
        if let (Some(cert), Some(key)) = (options.tls_cert.clone(), options.tls_key.clone()) {
            use gatecast_proxy::tls::ClientCertMode;
            let client_cert = match options.tls_client_cert.as_deref() {
                None => None,
                Some("none") => Some(ClientCertMode::None),
                Some("optional") => Some(ClientCertMode::Optional),
                Some("required") => Some(ClientCertMode::Required),
                Some(other) => return Err(Error::from_reason(format!("tlsClientCert: {other:?} (none | optional | required)"))),
            };
            let reloading = gatecast_proxy::tls::ReloadingTls::new(gatecast_proxy::tls::TlsOptions {
                cert,
                key,
                client_ca: options.tls_client_ca.clone().unwrap_or_default(),
                client_cert,
                alpn: options.tls_alpn.clone(),
            })
            .map_err(|why| Error::from_reason(format!("tls: {why}")))?;
            let built = reloading.current();
            reloading.watch(gatecast_proxy::tls::RELOAD_INTERVAL);
            config.tls_reload = Some(reloading);
            config.tls = Some(built.config);
            config.client_certs = built.client_certs;
        } else if options.tls_cert.is_some() || options.tls_key.is_some() {
            return Err(Error::from_reason("tlsCert and tlsKey are set together"));
        }
        for pair in options.response_headers.clone().unwrap_or_default() {
            let name = http::HeaderName::from_bytes(pair.name.as_bytes()).map_err(|e| Error::from_reason(format!("responseHeaders: {e}")))?;
            let value = http::HeaderValue::from_str(&pair.value).map_err(|e| Error::from_reason(format!("responseHeaders: {e}")))?;
            config.response_headers.push((name, value));
        }
        if let Some(mode) = options.forwarded.as_deref() {
            config.forwarded = gatecast_core::forwarded::ForwardedMode::parse(mode)
                .ok_or_else(|| Error::from_reason(format!("forwarded: {mode:?} (both | standard | legacy | none)")))?;
        }
        config.advertise_h3_port = options.alt_svc_port;
        if let Some(age) = options.alt_svc_max_age {
            config.alt_svc_max_age = age;
        }
        if let Some(id) = options.telemetry {
            let telemetry = crate::telemetry_bridge::telemetry(id).ok_or_else(|| Error::from_reason("telemetry: unknown or released"))?;
            config.telemetry = Some(Arc::new(telemetry.override_for()));
        }
        if let Some(id) = options.exchange_handler {
            let handler = crate::exchange::handler(id).ok_or_else(|| Error::from_reason("exchangeHandler: unknown or released"))?;
            config.delegate_exchange = Some(handler);
        }

        if let Some(routes) = options.routes.as_deref() {
            let parsed = gatecast_core::config::parse_routes(routes)
                .map_err(|err| Error::from_reason(format!("routes: {err}")))?;

            let allow = split(options.allow_paths.as_deref());
            let deny = split(options.deny_paths.as_deref());
            let require = split(options.auth_paths.as_deref());
            let public = split(options.public_paths.as_deref());
            let filter = gatecast_core::paths::PathFilter::new(
                &refs(&allow),
                &refs(&deny),
                options.disabled_path_status.unwrap_or(404),
            );
            let auth_paths =
                gatecast_core::paths::AuthPathPolicy::new(&refs(&require), &refs(&public));

            config.policy = Some(Arc::new(gatecast_core::pipeline::PolicySet {
                filter,
                auth_paths,
                router: gatecast_core::route::Router::new(parsed),
                surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main(
                    options.control_prefix.as_deref().unwrap_or(gatecast_core::surfaces::DEFAULT_PREFIX),
                    split(options.control_endpoints.as_deref()),
                )],
                default_method: options.default_auth.clone(),
            }));
        }

        if let Some(json) = options.graphql.as_deref() {
            let routes: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(json).map_err(|e| Error::from_reason(format!("graphql: {e}")))?;
            for (name, option) in routes {
                let policy = gatecast_core::graphql::GuardPolicy::from_json(&option)
                    .map_err(|why| Error::from_reason(format!("graphql: route {name:?}: {why}")))?;
                config.graphql.insert(name, Arc::new(policy));
            }
        }
        if let Some(json) = options.auth_config.as_deref() {
            gatecast_proxy::auth_config::AuthPluginConfig::from_json(json).apply(&mut config);
        }
        if let Some(name) = options.principal_header.clone().filter(|n| !n.is_empty()) {
            config.principal_header = name.to_ascii_lowercase();
        }
        config.strip_prefix = options.strip_prefix.clone().unwrap_or_default();
        config.session_handover_path = options.session_path.clone().filter(|p| !p.is_empty());
        config.session_cookie = options.session_cookie.clone().filter(|c| !c.is_empty());
        let header = match options.client_header.as_deref() {
            None => gatecast_core::client_address::ClientHeader::default(),
            Some(h) => gatecast_core::client_address::ClientHeader::parse(h)
                .ok_or_else(|| napi::Error::from_reason(format!("clientHeader: {h:?} is not x-forwarded-for or forwarded")))?,
        };
        config.header_timeout = duration_ms(options.header_timeout_ms, gatecast_proxy::DEFAULT_HEADER_TIMEOUT);
        config.backend_timeout = duration_ms(options.backend_timeout_ms, gatecast_proxy::DEFAULT_BACKEND_TIMEOUT);
        config.max_header_bytes = options.max_header_bytes.map_or(gatecast_proxy::DEFAULT_MAX_HEADER_BYTES, |b| b as usize);
        config.h2c = options.h2c.unwrap_or(false);
        if let Some(limits) = options.limits.as_deref() {
            let value: serde_json::Value = serde_json::from_str(limits).map_err(|e| napi::Error::from_reason(format!("limits: {e}")))?;
            let (limiter, caps, store) = gatecast_core::rate_limit::limits_from_json(&value).map_err(napi::Error::from_reason)?;
            let redis = options.limits_redis_url.as_deref().map(|url| (url, options.limits_redis_key_prefix.as_deref()));
            config.limiter = gatecast_proxy::rate_store::build(limiter, store, redis).map_err(napi::Error::from_reason)?;
            config.connection_caps = std::sync::Arc::new(caps);
        }
        if let Some(lists) = options.ip_lists.as_deref() {
            let value: serde_json::Value = serde_json::from_str(lists).map_err(|e| napi::Error::from_reason(format!("ipLists: {e}")))?;
            config.ip_list = gatecast_core::ip_list::IpList::from_json(value.as_object().ok_or_else(|| napi::Error::from_reason("ipLists must be an object"))?, "server")
                .map_err(napi::Error::from_reason)?;
        }
        if let Some(max) = options.ws_max_message_bytes {
            config.ws_limits.max_message = max as usize;
        }
        config.client_address = gatecast_core::client_address::ClientAddressConfig::new(
            &gatecast_core::net::parse_rules(options.client_trusted_proxies.as_deref()),
            header,
        )
        .map_err(napi::Error::from_reason)?;
        if let Some(pem) = options.upstream_ca_pem.as_deref() {
            config.upstream_roots = Some(crate::forwarder::roots_from_pem(pem, "upstreamCaPem")?);
        }
        config.upstream_client_cert = match (options.upstream_client_cert_pem.as_deref(), options.upstream_client_key_pem.as_deref()) {
            (Some(cert), Some(key)) => Some(crate::forwarder::client_cert_from_pem(cert, key)?),
            (None, None) => None,
            _ => return Err(Error::from_reason("upstreamClientCertPem and upstreamClientKeyPem are set together")),
        };
        let forward = gatecast_proxy::ForwardClientCert {
            subject_header: options.forward_subject_header.clone(),
            issuer_header: options.forward_issuer_header.clone(),
            fingerprint_header: options.forward_fingerprint_header.clone(),
        };
        if forward.subject_header.is_some() || forward.issuer_header.is_some() || forward.fingerprint_header.is_some() {
            config.forward_client_cert = Some(forward);
        }
        config.claims_header = options.claims_header.clone().filter(|n| !n.is_empty()).map(|n| n.to_ascii_lowercase());

        if let Some(backends) = options.backends.as_deref() {
            for (name, authority) in gatecast_core::config::parse_backends(backends)
                .map_err(|err| Error::from_reason(format!("backends: {err}")))?
            {
                config.backends.insert(name, gatecast_proxy::Backend::parse(&authority));
            }
        }

        // QUIC first, synchronously, so a UDP port clash fails `start()`
        // rather than leaving TCP serving while every client silently falls
        // back from HTTP/3.
        let quic = match options.http3_port {
            None => None,
            Some(requested) => {
                let udp_port = u16::try_from(requested).map_err(|err| Error::from_reason(format!("http3Port: {err}")))?;
                let (Some(cert), Some(key)) = (options.tls_cert.as_deref(), options.tls_key.as_deref()) else {
                    return Err(Error::from_reason("http3Port needs tlsCert and tlsKey: HTTP/3 has no plaintext form"));
                };
                let _ = rustls::crypto::ring::default_provider().install_default();
                let cert = gatecast_proxy::tls::read_pem(cert).map_err(|why| Error::from_reason(format!("tlsCert: {why}")))?;
                let key = gatecast_proxy::tls::read_pem(key).map_err(|why| Error::from_reason(format!("tlsKey: {why}")))?;
                let certs = rustls_pemfile::certs(&mut cert.as_bytes())
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|err| Error::from_reason(format!("tlsCert: {err}")))?;
                let key = rustls_pemfile::private_key(&mut key.as_bytes())
                    .map_err(|err| Error::from_reason(format!("tlsKey: {err}")))?
                    .ok_or_else(|| Error::from_reason("tlsKey: no private key found in PEM"))?;
                let quic_lb = crate::http3::quic_lb(options.quic_server_id.as_deref(), options.quic_config_rotation)?;
                Some(
                    gatecast_http3::Http3Server::bind_any_with(udp_port, certs, key, gatecast_http3::Http3Options { quic_lb })
                        .map_err(|err| Error::from_reason(format!("bind udp/{udp_port}: {err}")))?,
                )
            }
        };
        let http3_port = quic.as_ref().map(|q| q.local_addr().port());
        // A renewal reaches QUIC too: the TCP config's reload hands it the new pair.
        if let (Some(quic), Some(reloading)) = (quic.as_ref(), config.tls_reload.as_ref()) {
            let certificates = quic.certificate_handle();
            reloading.follow(Box::new(move |cert, key| {
                let (certs, key) = crate::http3::parse_pem(cert, key).map_err(|e| e.reason.clone())?;
                certificates.set(certs, key).map_err(|e| e.to_string())
            }));
        }

        let tcp_port = u16::try_from(options.port).map_err(|err| Error::from_reason(format!("port: {err}")))?;
        // ONE configuration for TCP and QUIC: the same routes, auth, hand-over
        // and telemetry on both, as gatecast-server shares it.
        let config = Arc::new(config);
        let server = gatecast_proxy::HttpServer::bind_any_shared(tcp_port, Arc::clone(&config))
            .await
            .map_err(|err| Error::from_reason(format!("bind tcp/{tcp_port}: {err}")))?;
        let port = server.local_addr().port();

        let drain = gatecast_proxy::DrainOptions {
            pre_stop: std::time::Duration::from_millis(u64::from(
                options.pre_stop_ms.unwrap_or(5_000),
            )),
            drain_timeout: std::time::Duration::from_millis(u64::from(
                options.drain_timeout_ms.unwrap_or(15_000),
            )),
        };
        let shutdown = Arc::new(Notify::new());
        let signal = Arc::clone(&shutdown);
        // Spawned on napi's tokio runtime, which lives as long as the process —
        // so the listener survives this function returning, and `stop()` is the
        // only thing that ends it.
        let closed = Arc::new((std::sync::atomic::AtomicBool::new(false), Notify::new()));
        let done = Arc::clone(&closed);
        let quic_signal = Arc::clone(&shutdown);
        let quic_drain = gatecast_http3::DrainOptions { pre_stop: drain.pre_stop, drain_timeout: drain.drain_timeout };
        tokio::spawn(async move {
            // Both protocols drain on one signal and `closed()` waits for both:
            // graceful on one and abrupt on the other is how HTTP/3 clients
            // lost requests at shutdown in gatecast-server.
            let tcp = server.serve_with_drain(async move { signal.notified().await }, drain);
            let h3 = async move {
                if let Some(quic) = quic {
                    quic.serve_with_shutdown(
                        Arc::new(gatecast_proxy::H3Proxy::shared(config)),
                        async move { quic_signal.notified().await },
                        quic_drain,
                    )
                    .await;
                }
            };
            tokio::join!(tcp, h3);
            done.0.store(true, std::sync::atomic::Ordering::SeqCst);
            done.1.notify_waiters();
        });

        Ok(NativeListener { port, http3_port, shutdown, closed })
    }

    /// The bound port. Meaningful when `0` was requested.
    #[napi(getter)]
    pub fn port(&self) -> u32 {
        u32::from(self.port)
    }

    /// The bound UDP port of the HTTP/3 listener, when `http3Port` was given.
    #[napi(getter)]
    pub fn http3_port(&self) -> Option<u32> {
        self.http3_port.map(u32::from)
    }

    /// Begin shutting down.
    ///
    /// ⚠ Returns IMMEDIATELY; the drain runs on. The socket stays bound for
    /// `pre_stop_ms` and in-flight connections are then given
    /// `drain_timeout_ms` to finish, so a caller that exits the process as soon
    /// as this returns has skipped the drain it just asked for.
    ///
    /// Idempotent, because a shutdown path that throws on a second call turns
    /// tidy cleanup code into a crash.
    #[napi]
    pub fn stop(&self) {
        self.shutdown.notify_waiters();
    }

    /// Resolves once serving has ended: after `stop()`, the pre-stop window
    /// and the drain of in-flight connections — handed-over requests included.
    #[napi]
    pub async fn closed(&self) {
        let closed = Arc::clone(&self.closed);
        loop {
            let notified = closed.1.notified();
            if closed.0.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

/// Comma-separated, empty entries dropped.
///
/// ⚠ Empty means unset, matching `gatecast-server`: a rendered config carries a key
/// for every declared knob, so an unconfigured one arrives as `""` — and
/// treating that as a value is how `PUBSUB_PLUGIN=""` once silently disabled
/// every transport.
fn split(value: Option<&str>) -> Vec<String> {
    gatecast_core::config::split_list(value)
}

fn refs(values: &[String]) -> Vec<&str> {
    values.iter().map(String::as_str).collect()
}

/// The built-in auth methods Rust can perform with these settings
/// (TypeScript's `authConfig`, JSON) — exactly as the TypeScript plugins would.
/// A route needing any other method is not served by the native listener.
#[napi]
pub fn native_auth_methods(auth_config: String) -> Vec<String> {
    gatecast_proxy::auth_config::AuthPluginConfig::from_json(&auth_config).servable()
}

/// A millisecond option: unset is `default`, 0 (or less) is no limit.
pub(crate) fn duration_ms(ms: Option<f64>, default: std::time::Duration) -> Option<std::time::Duration> {
    match ms {
        None => Some(default),
        Some(ms) if ms <= 0.0 || !ms.is_finite() => None,
        Some(ms) => Some(std::time::Duration::from_millis(ms as u64)),
    }
}
