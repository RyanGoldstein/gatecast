//! A reverse proxy in Rust: HTTP/1.1 and HTTP/2 over TCP, HTTP/3 over QUIC.
//!
//! This is the "standalone Rust service" half of the port — no Node, no N-API,
//! no JavaScript hooks. It exists so the Rust path can be run and measured as a
//! whole rather than judged from microbenchmarks of its parts, which is where
//! the earlier conclusions went wrong in both directions: napi lost to a regex
//! cache on Class A stages, and HTTP/3 turned out to be a capability rather than
//! a speed contest.
//!
//! Deliberately NOT included yet: lifecycle hooks, pub-sub, connection
//! registry, auth. Those are what the JavaScript implementation is for, and
//! bridging them is a separate decision.

/// Install `ring` as rustls's process-wide provider, once.
///
/// ⚠ Every TLS client and server here builds on the process default. With
/// only `ring` compiled in, rustls picks it on its own; a build that ALSO
/// links `aws-lc-rs` (any AWS SDK — the `transport-sns`/`transport-kinesis`
/// features) has two, and rustls then refuses to choose — a panic on the first
/// TLS connection. Idempotent; a provider installed by the host wins.
pub fn ensure_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

pub mod auth;
#[cfg(feature = "aws")]
pub mod aws;
pub mod auth_config;
pub mod chunks;
pub mod client_message;
pub mod cluster;
pub mod compiled;
pub mod leadership;
pub mod presence;
pub mod control;
#[cfg(feature = "http3")]
pub mod h3_bridge;
pub mod exchange;
pub mod functions;
pub mod gossip;
pub mod graphql;
pub(crate) mod grpc_upstream;
pub mod registry;
pub mod replay;
pub mod log;
pub mod handler;
pub mod jwks;
pub mod module;
pub mod plugin;
pub mod mtls;
#[cfg(feature = "otel")]
pub mod otel;
pub mod pubsub;
pub mod rate_store;
pub mod ready;
pub mod route_options;
pub mod served;
pub mod session;
pub mod stages;
pub mod stun;
pub mod telemetry;
pub mod tls;
pub mod transcode;
pub mod upstream_tap;
pub mod websocket;

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use http::{HeaderValue, Request, Response, StatusCode, Uri};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;
use tokio_stream::StreamExt;

#[cfg(feature = "http3")]
pub use gatecast_http3::{Http3Server, Reply};

/// The upstream HTTP/3 client. Without the `http3` feature this is an empty
/// type that can never be constructed, so `ProxyConfig::http3` is always `None`
/// and every caller compiles unchanged.
#[cfg(feature = "http3")]
pub type Http3Client = gatecast_http3::Http3Client;
#[cfg(not(feature = "http3"))]
pub enum Http3Client {}

/// Where requests are forwarded.
#[derive(Clone, Debug)]
pub struct Backend {
    pub scheme: String,
    pub authority: String,
}

impl Backend {
    pub fn http(authority: impl Into<String>) -> Self {
        Backend {
            scheme: "http".into(),
            authority: authority.into(),
        }
    }

    /// A backend reached over TLS.
    ///
    /// ⚠ This existed as a settable `scheme` field with no constructor that
    /// produced anything but `http`, while the forwarding client was built on
    /// `HttpConnector` — which refuses an https URI outright. So the type
    /// invited a value the client could not serve, and the failure arrived per
    /// request as `invalid URL, scheme must be http`, which names neither the
    /// backend nor the configuration that set it.
    pub fn https(authority: impl Into<String>) -> Self {
        Backend {
            scheme: "https".into(),
            authority: authority.into(),
        }
    }

    /// Parse `http://host:port` or a bare `host:port` (which means http).
    ///
    /// ⚠ The bare form defaults to http rather than being refused: every
    /// existing configuration uses it, and an in-cluster backend addressed by
    /// service name is the common case.
    pub fn parse(value: &str) -> Self {
        match value.split_once("://") {
            Some(("https", authority)) => Backend::https(authority.trim_end_matches('/')),
            Some(("http", authority)) => Backend::http(authority.trim_end_matches('/')),
            _ => Backend::http(value),
        }
    }

    /// `host[:port]` as a URL's `host` gives it: the scheme's default port omitted.
    pub(crate) fn host(&self) -> &str {
        let default = if self.scheme == "https" { ":443" } else { ":80" };
        self.authority.strip_suffix(default).unwrap_or(&self.authority)
    }

    /// `scheme://host[:port]`, as a URL's `origin` gives it.
    pub(crate) fn origin(&self) -> String {
        format!("{}://{}", self.scheme, self.host())
    }

    /// Rewrite an inbound URI to point at this backend, preserving path+query.
    fn rewrite(&self, uri: &Uri) -> Result<Uri, http::Error> {
        let path_and_query = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/");
        Uri::builder()
            .scheme(self.scheme.as_str())
            .authority(self.authority.as_str())
            .path_and_query(path_and_query)
            .build()
    }
}

#[derive(Clone)]
pub struct ProxyConfig {
    pub backend: Backend,
    /// CAs the proxy accepts from BACKENDS over TLS.
    ///
    /// ⚠ `None` means the public web PKI, which does not sign in-cluster
    /// certificates — so a mesh backend over https is unreachable until this is
    /// set. Separate from any inbound client-CA store: who may issue
    /// certificates to callers and who may issue them to upstreams are
    /// different questions, and one store for both is how a private mesh CA
    /// ends up trusted for public traffic.
    pub upstream_roots: Option<rustls::RootCertStore>,
    /// Terminate TLS on the listening socket.
    ///
    /// ⚠ `None` means plaintext, which is what this listener could ONLY do
    /// until now — TLS existed for HTTP/3 (where it is mandatory) and nowhere
    /// else. So `ENGINE_LISTENER=native` silently dropped TLS termination,
    /// which is not a degraded version of serving HTTPS, it is serving
    /// something else on the same port.
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// What the proxy has learned about its backends' HTTP/3 support.
    ///
    /// ⚠ `None` means discovery is off. A `Mutex` because this is shared
    /// mutable state behind an `Arc<ProxyConfig>` — the whole point is that
    /// what one response taught us applies to the next.
    pub upstream_alt_svc: Option<Arc<std::sync::Mutex<gatecast_core::altsvc::UpstreamAltSvc>>>,
    /// The HTTP/3 client used to forward to a backend that advertised it.
    ///
    /// ⚠ `None` means the upgrade never happens however many backends
    /// advertise — discovery still records what it learned, so "which backends
    /// WOULD upgrade" stays answerable without acting on the answer.
    pub http3: Option<Arc<Http3Client>>,
    /// Which forwarding headers to emit — see `gatecast_core::forwarded`.
    ///
    /// ⚠ Defaults to BOTH, matching the TypeScript. Emitting only `Forwarded`
    /// would be correct and would break the backends that read the `X-` trio.
    pub forwarded: gatecast_core::forwarded::ForwardedMode,
    /// Routing, path policy and auth-path rules.
    ///
    /// `None` keeps the original single-backend behaviour: forward everything,
    /// decide nothing. That is what the HTTP/3 round-trip tests use, and it is
    /// the honest default for a proxy asked to do no policy.
    pub policy: Option<Arc<gatecast_core::pipeline::PolicySet>>,
    /// Backends a route may name. The `backend` field above is the fallback for
    /// a route naming none.
    pub backends: std::collections::HashMap<String, Backend>,
    /// Backends that are functions in this process, by name
    /// (`functions::BackendFunction`): client messages naming one call it
    /// instead of a URL. A name may not also be in `backends`. ⇄ TypeScript
    /// `ServerOptions.functions`.
    pub functions: std::collections::HashMap<String, functions::BackendFunction>,
    /// Live connections and the control endpoints that reach them.
    ///
    /// `None` means the control endpoints answer 501 — which is the honest
    /// answer when there is nowhere to deliver to. Authorising a delivery and
    /// then dropping it would be the silently-lossy failure this port refuses
    /// to build.
    pub control: Option<Arc<crate::control::ControlPlane>>,
    /// Peer networks treated as internal. Empty trusts nothing by network.
    pub internal_cidrs: Vec<String>,
    /// Webhook intake (`gatecast_core::webhooks`): third-party POSTs under its
    /// path, answered 202 and published to its topic. Needs `control`.
    pub webhooks: Option<Arc<gatecast_core::webhooks::WebhookIntake>>,
    /// Route handlers written in Rust, indexed by the router's route index.
    ///
    /// ⚠ Empty is the ordinary case and means "no Rust hooks" — every existing
    /// caller (`gatecast-server`, `NativeListener`, the tests) constructs a config
    /// without them and behaves exactly as before. A handler here is what makes
    /// a hooked route servable WITHOUT delegation.
    pub handlers: Vec<std::sync::Arc<dyn crate::handler::RouteHandler>>,
    /// Where to send requests this pipeline will not serve itself.
    ///
    /// ⚠ Reached by exactly two decisions, and pointedly NOT by a third:
    ///
    /// - `Delegate` — the route declares JavaScript hooks.
    /// - `NotFound` — no Rust route matched. The JavaScript side may still have
    ///   one: its `shouldHandle` can be a predicate or a regex, neither of
    ///   which `gatecast-core` accepts, so "no Rust route" does not mean "no route".
    /// - ⚠ **`Refused` never delegates.** A denied path is a kill switch, and
    ///   forwarding it to a pipeline that might serve it would defeat the one
    ///   control an operator reaches for during an incident.
    ///
    /// `None` restores the standalone behaviour: refuse what cannot be served.
    pub delegate: Option<Backend>,
    /// Hand delegated requests over as DATA instead of forwarding them to
    /// `delegate` — the in-process native listener's JavaScript pipeline.
    /// Takes precedence over `delegate`. See [`exchange`].
    pub delegate_exchange: Option<Arc<dyn exchange::Delegate>>,
    /// Record to these instead of the global providers, for every request
    /// this listener serves (`telemetry::TelemetryOverride`).
    pub telemetry: Option<Arc<crate::telemetry::TelemetryOverride>>,
    /// Every route's module array, COMPILED once — when the listener binds
    /// (or on the first request), and again on a reconfigure, which swaps the
    /// table whole. Never set by hand: a clone starts empty and compiles its
    /// own, since a clone is usually about to be changed.
    pub pipelines: crate::compiled::CompiledPipelines,
    /// How a credential is found and checked. `None` means a route requiring
    /// authentication is refused rather than served.
    pub oidc: Option<crate::auth::OidcSettings>,
    /// The key supply. Shared across requests so its cache and single-flight
    /// actually apply.
    pub jwks: Arc<crate::jwks::JwksCache>,
    /// Per-connection WebSocket caps.
    ///
    /// ⚠ DIVERGES from the TypeScript pipeline, deliberately. The `ws` package
    /// defaults to a 100 MiB payload; this defaults to 1 MiB per frame and
    /// 8 MiB per message, because a frame cap is the only thing standing
    /// between one connection and the process's memory. A route that really
    /// sends larger messages has to raise this — which is the point of it being
    /// configuration rather than a constant nobody can see.
    pub ws_limits: gatecast_core::ws::WsLimits,
    /// Which page origins may open a realtime connection or send an SSE
    /// client's message — TypeScript's `allowedOrigins` / `originRequired`.
    /// Inactive (any origin) unless rules are given.
    pub origin_policy: gatecast_core::origins::OriginPolicy,
    /// This listener is declared unreachable from the public internet.
    ///
    /// A whole-surface statement, and the strongest of the two provenance
    /// signals: it does not depend on reading anything the caller sent.
    pub surface_trusted: bool,
    /// The PROXYING surface's name — recorded in an internal principal's
    /// claims, as TypeScript's `ConnectionMetadata.surface`. Control endpoints
    /// carry their own surface (name, trust, `auth`) in `policy.surfaces`.
    pub surface_name: String,
    /// Surfaces bound to OTHER ports. Their control paths are refused here
    /// (404) rather than proxied — forwarding one would hand control-plane
    /// traffic to an upstream backend (TypeScript's `isControlPathElsewhere`).
    pub elsewhere: Vec<gatecast_core::surfaces::ResolvedSurface>,
    /// This listener serves proxied traffic. `false` on a port that only
    /// hosts control endpoints: anything else is 404 (TypeScript's
    /// `refuseRelocated`). Default true.
    pub serves_proxy: bool,
    /// TypeScript's `callbackBaseUrl`: where OTHER pods reach this one
    /// (the host application sets `http://$POD_IP:$PORT`). Unset: the request's own base.
    pub callback_base_url: Option<String>,
    /// The port of a dedicated surface hosting `callback`, when it is not
    /// this listener — callback URLs must name it.
    pub callback_port: Option<u16>,
    /// Likewise for `message`: a connection's message URL names its port.
    pub message_port: Option<u16>,
    /// The `internal` method's header names — TypeScript's `InternalAuthConfig`.
    pub internal_auth: crate::auth::InternalAuthConfig,
    /// Request/response over a connection: in-flight cap and timeout —
    /// TypeScript's `rpc` option.
    pub rpc_limits: gatecast_core::rpc::RpcLimits,
    /// How a TLS client certificate becomes an identity — set with `tls`
    /// from [`tls::server_tls`].
    pub client_certs: crate::tls::ClientCertCheck,
    /// The `mtls` auth method — TypeScript's `MtlsConfig`.
    pub mtls: crate::auth::MtlsSettings,
    /// The `signed` auth method — TypeScript's `SignedConfig`. `None` refuses it.
    pub signed: Option<crate::auth::SignedSettings>,
    /// The session handoff endpoint (`docs/SESSION.md`) — TypeScript's
    /// `session` option. `None`: not served.
    pub session: Option<Arc<crate::session::SessionConfig>>,
    /// A cookie removed from every forwarded `Cookie` header: the session
    /// cookie, which the backend never sees.
    pub session_cookie: Option<String>,
    /// A session endpoint served by the receiving pipeline (`delegate_exchange`):
    /// its path is handed over whatever route would match it.
    pub session_handover_path: Option<String>,
    /// Who the client is behind trusted proxies (`docs/LIMITS.md` §1) — for
    /// limits, IP lists and logs, ⚠ never for auth. Default: the socket peer.
    pub client_address: gatecast_core::client_address::ClientAddressConfig,
    /// Longest wait for a backend's response headers, from when the request
    /// starts — TypeScript's `timeouts.backendHeadersMs`. Past it: 504, not
    /// retried. `None`: wait forever. Default 60 s.
    pub backend_timeout: Option<std::time::Duration>,
    /// How often an idle SSE stream gets a `: keepalive` comment — TypeScript's
    /// `timeouts.sseKeepAliveMs`. `None`: never. Default 25 s, under CloudFront's
    /// origin read timeout (at most 60 s).
    pub sse_keep_alive: Option<std::time::Duration>,
    /// Longest wait for a client's request headers (slowloris) — TypeScript's
    /// `timeouts.headersMs`. HTTP/1.1. `None`: wait forever. Default 10 s.
    pub header_timeout: Option<std::time::Duration>,
    /// Largest request head (request line and headers) — TypeScript's
    /// `maxHeaderBytes`. HTTP/1.1; larger is 431. Default 16 KiB, Node's.
    pub max_header_bytes: usize,
    /// HTTP/2 with prior knowledge on the PLAINTEXT listener too — TypeScript's
    /// `h2c`. Default false: plaintext connections are HTTP/1.1 only, and
    /// HTTP/2 is offered by ALPN over TLS.
    pub h2c: bool,
    /// `limits.rate` (`docs/LIMITS.md` §2). `None`: no rate limits.
    pub limiter: Option<Arc<crate::rate_store::RateLimiter>>,
    /// `limits.connections` and `limits.subscriptionsPerConnection` (§3).
    pub connection_caps: Arc<gatecast_core::rate_limit::ConnectionCaps>,
    /// Server-wide `allowCidrs` / `denyCidrs` (`docs/LIMITS.md` §6), against
    /// the client address. Routes carry their own (`Route::ip`).
    pub ip_list: Option<gatecast_core::ip_list::IpList>,
    /// Readiness (`<prefix>/ready`): the loopback echo and the drain flag. ⇄ TypeScript `ready.ts`.
    pub ready: Arc<crate::ready::Ready>,
    /// Routes' own connection caps, by route name (`route_options`).
    pub route_caps: std::collections::HashMap<String, Arc<gatecast_core::rate_limit::ConnectionCaps>>,
    /// Routes' own session handoff, by route name (`route_options`).
    pub route_sessions: std::collections::HashMap<String, Arc<crate::session::SessionConfig>>,
    /// Compiled `transcode` options, by route name — see [`transcode`].
    pub transcodes: std::collections::HashMap<String, Arc<crate::transcode::RouteTranscode>>,
    /// The AWS credentials a route's `signAws` signs with (`docs/AWS.md`).
    /// `None`: such a route answers 502.
    #[cfg(feature = "aws")]
    pub aws_credentials: Option<Arc<crate::aws::CredentialProvider>>,
    /// Routes' `graphql` guards, by route name (`docs/GRAPHQL.md`).
    pub graphql: std::collections::HashMap<String, Arc<gatecast_core::graphql::GuardPolicy>>,
    /// Each route's plugins (`docs/PLUGINS.md`), in the order the route names
    /// them — WebAssembly components the host loaded from its plugins folder.
    /// Compiled into the route's array (`compiled.rs`).
    pub route_plugins: std::collections::HashMap<String, Vec<Arc<dyn crate::plugin::RoutePlugin>>>,
    /// Reloadable TLS: when set, each new connection takes its material (and
    /// client-certificate check) from here, so rotated certificates are
    /// served without a restart. Overrides `tls` / `client_certs`.
    pub tls_reload: Option<Arc<crate::tls::ReloadingTls>>,
    /// TypeScript's `fallback: false`: an unmatched request goes to the
    /// default backend instead of 404. Default false (the `notFound` route).
    pub fallback_to_default: bool,
    /// Runtime overrides applied through the `config` endpoint — in memory,
    /// gone on restart (`gatecast_core::reconfigure`).
    pub overrides: Arc<std::sync::Mutex<gatecast_core::reconfigure::Overrides>>,
    /// Handshake headers a connection keeps (lower-case) — TypeScript's
    /// `connectionMetadata.headers`. Empty: none.
    pub connection_headers: Vec<String>,
    /// Advertised in `Alt-Svc` so clients discover HTTP/3 and upgrade. Without
    /// it a browser has no way to learn the proxy speaks H3 at all — it will
    /// keep using HTTP/2 forever, and the QUIC listener sits idle.
    pub advertise_h3_port: Option<u16>,
    pub alt_svc_max_age: u32,
    /// Headers set on EVERY response this server sends — forwarded, answered
    /// locally, refused — replacing a same-named one. TypeScript's
    /// `responseHeaders` server option. Empty: none (the default).
    ///
    /// For facts about the running artifact that a deployment wants every answer
    /// to carry (a build stamp): not for anything request-dependent.
    pub response_headers: Vec<(http::HeaderName, HeaderValue)>,
    /// The header the forwarder asserts the verified caller's id in.
    ///
    /// ⚠ Same default as the TypeScript `DEFAULT_PRINCIPAL_HEADER`, and
    /// configurable for the same reason: a backend that already reads a
    /// different name should not need a release of the proxy to be reached.
    pub principal_header: String,
    /// Also send the verified claims, as JSON, in this header — the TypeScript
    /// `principalHeader.claimsName`. Off unless named: claims can carry personal
    /// data, and a header is written to every access log on the way.
    pub claims_header: Option<String>,
    /// The proxy's OWN certificate for backends that require mTLS — the
    /// TypeScript `upstreamTls.clientCert`. Presented to every https backend;
    /// ignored by plaintext ones, so one certificate can serve a mixed set.
    pub upstream_client_cert: Option<UpstreamClientCert>,
    /// Removed from the front of a request's path before hooks and the backend
    /// see it — TypeScript's `stripPrefix` (`gatecast_core::paths::strip_path_prefix`).
    /// Routing and path rules still see the path the client sent.
    pub strip_prefix: String,
    /// Tell backends what was verified about the caller's certificate —
    /// TypeScript's `upstreamTls.forward`.
    pub forward_client_cert: Option<ForwardClientCert>,
}

/// Header names for the caller's verified certificate. ⚠ Each named header is
/// stripped from EVERY request and set only from a certificate the TLS layer
/// verified, in Node's `getPeerCertificate()` form, so the backend can trust it.
#[derive(Debug, Clone, Default)]
pub struct ForwardClientCert {
    pub subject_header: Option<String>,
    pub issuer_header: Option<String>,
    pub fingerprint_header: Option<String>,
}

impl ForwardClientCert {
    /// Strip the named headers, then set them from `verified`. A value holding
    /// CR or LF is refused rather than rewritten (`HeaderValue` rejects it).
    pub fn apply(&self, headers: &mut http::HeaderMap, verified: Option<&gatecast_core::mtls::CertificateIdentity>) {
        let fields = [
            (&self.subject_header, verified.map(|c| gatecast_core::mtls::node_flat_name(&c.subject))),
            (&self.issuer_header, verified.map(|c| gatecast_core::mtls::node_flat_name(&c.issuer))),
            (&self.fingerprint_header, verified.map(|c| c.fingerprint.clone())),
        ];
        for (name, value) in fields {
            let Some(name) = name.as_deref() else { continue };
            let Ok(name) = http::HeaderName::from_bytes(name.to_ascii_lowercase().as_bytes()) else { continue };
            headers.remove(&name);
            if let Some(value) = value.and_then(|v| HeaderValue::from_str(&v).ok()) {
                headers.insert(name, value);
            }
        }
    }
}

/// A client certificate chain and its key, DER-encoded.
#[derive(Debug)]
pub struct UpstreamClientCert {
    pub certs: Vec<rustls::pki_types::CertificateDer<'static>>,
    pub key: rustls::pki_types::PrivateKeyDer<'static>,
}

impl Clone for UpstreamClientCert {
    // `PrivateKeyDer` deliberately does not derive `Clone`; copying key
    // material is an explicit act.
    fn clone(&self) -> Self {
        UpstreamClientCert {
            certs: self.certs.clone(),
            key: self.key.clone_key(),
        }
    }
}

impl ProxyConfig {
    pub fn new(backend: Backend) -> Self {
        ProxyConfig {
            upstream_roots: None,
            tls: None,
            upstream_alt_svc: None,
            http3: None,
            forwarded: gatecast_core::forwarded::ForwardedMode::default(),
            backend,
            policy: None,
            backends: std::collections::HashMap::new(),
            functions: std::collections::HashMap::new(),
            control: None,
            internal_cidrs: Vec::new(),
            webhooks: None,
            // Nothing is trusted by default. A surface becomes trusted only
            // because a deployment said so — never because a request looked
            // like it came from inside.
            surface_trusted: false,
            surface_name: "main".to_string(),
            elsewhere: Vec::new(),
            serves_proxy: true,
            callback_base_url: None,
            callback_port: None,
            message_port: None,
            internal_auth: crate::auth::InternalAuthConfig::default(),
            rpc_limits: gatecast_core::rpc::RpcLimits::default(),
            client_certs: crate::tls::ClientCertCheck::None,
            mtls: crate::auth::MtlsSettings::default(),
            signed: None,
            session: None,
            session_cookie: None,
            session_handover_path: None,
            client_address: Default::default(),
            backend_timeout: Some(DEFAULT_BACKEND_TIMEOUT),
            sse_keep_alive: Some(DEFAULT_SSE_KEEPALIVE),
            header_timeout: Some(DEFAULT_HEADER_TIMEOUT),
            max_header_bytes: DEFAULT_MAX_HEADER_BYTES,
            h2c: false,
            limiter: None,
            connection_caps: Default::default(),
            ip_list: None,
            ready: Arc::default(),
            route_caps: std::collections::HashMap::new(),
            route_sessions: std::collections::HashMap::new(),
            transcodes: std::collections::HashMap::new(),
            #[cfg(feature = "aws")]
            aws_credentials: None,
            graphql: std::collections::HashMap::new(),
            route_plugins: std::collections::HashMap::new(),
            overrides: Arc::default(),
            fallback_to_default: false,
            tls_reload: None,
            connection_headers: Vec::new(),
            handlers: Vec::new(),
            delegate: None,
            delegate_exchange: None,
            telemetry: None,
            pipelines: Default::default(),
            oidc: None,
            jwks: Arc::new(crate::jwks::JwksCache::new(
                gatecast_core::jwks::CachePolicy::default(),
            )),
            ws_limits: gatecast_core::ws::WsLimits::default(),
            origin_policy: gatecast_core::origins::OriginPolicy::default(),
            advertise_h3_port: None,
            alt_svc_max_age: 86_400,
            response_headers: Vec::new(),
            principal_header: crate::auth::PRINCIPAL_HEADER.to_string(),
            upstream_client_cert: None,
            strip_prefix: String::new(),
            forward_client_cert: None,
            claims_header: None,
        }
    }

    fn alt_svc(&self) -> Option<HeaderValue> {
        let port = self.advertise_h3_port?;
        HeaderValue::from_str(&format!("h3=\":{port}\"; ma={}", self.alt_svc_max_age)).ok()
    }
}

/// `Alt-Svc` on a response the route's module array answered — forwarded, a
/// module's own answer, a refusal, the forwarder's failure — and on the
/// router's no-route 404, when HTTP/3 is advertised. A response that already
/// names `alt-svc` keeps its own (a backend's, a hook's), as TypeScript's
/// `writeHead` does over the header `createProxyHandler` set. Control
/// endpoints, the session endpoint, webhooks, a realtime connection's
/// admission and the server-wide path filter and IP lists are answered before
/// any route and carry none, as in TypeScript (docs/HTTP3.md). ⇄ TypeScript
/// `createProxyHandler`.
pub(crate) fn with_alt_svc<B>(config: &ProxyConfig, mut response: Response<B>) -> Response<B> {
    if !response.headers().contains_key("alt-svc") {
        if let Some(alt_svc) = config.alt_svc() {
            response.headers_mut().insert("alt-svc", alt_svc);
        }
    }
    response
}

/// ⚠ `HttpsConnector`, not `HttpConnector`. The plain one refuses an https URI,
/// so a TLS backend was unreachable from the native forwarder while the
/// TypeScript one served it — a parity gap that only appeared once somebody
/// pointed `ENGINE_LISTENER=native` at an https upstream.
///
/// `https_or_http()` keeps plaintext working: the scheme decides per request,
/// so nothing that works today changes.
/// The error type every upstream body is boxed into.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Why an upstream request body failed.
///
/// ⚠ A CONCRETE newtype rather than `BoxError` itself, and not for style.
/// With `BoxBody<Bytes, BoxError>` the `Limited` wrapper and the hyper client
/// both convert the error through `Into<Box<dyn Error + Send + Sync>>`, and
/// rustc checks that conversion for every lifetime of the trait object —
/// which the blanket `From<T> for T` cannot satisfy, so the whole request
/// future fails with "implementation of `From` is not general enough". A
/// named type converts through `From<E: Error>` instead, which is concrete.
#[derive(Debug)]
pub struct UpstreamError(pub BoxError);

impl std::fmt::Display for UpstreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for UpstreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

impl From<hyper::Error> for UpstreamError {
    fn from(err: hyper::Error) -> Self {
        UpstreamError(Box::new(err))
    }
}

/// The request body the forwarder sends upstream.
///
/// ⚠ Boxed with its OWN error, not `hyper::Error`, because the body has two
/// sources that must be indistinguishable to the forwarder: the listener's
/// `Incoming`, and a chunk pipe fed from JavaScript when the forwarder is the
/// native module in a TypeScript pipeline (`chunks.rs`). A pipe the producer
/// ABORTS — the client hung up mid-upload — has to fail the upstream request
/// rather than end it, or a truncated body arrives looking complete; that
/// error is not a `hyper::Error` and cannot be made into one.
pub type UpstreamBody = BoxBody<Bytes, UpstreamError>;

/// The pooled upstream client every forwarder instance shares.
pub type HttpClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, UpstreamBody>;

/// Build the pooled upstream client — see [`upstream_connector`] for `roots`.
pub fn upstream_client(
    roots: Option<rustls::RootCertStore>,
    client_cert: Option<UpstreamClientCert>,
) -> HttpClient {
    Client::builder(TokioExecutor::new()).build(upstream_connector(roots, client_cert))
}

/// What went wrong upstream, in terms a caller's retry logic can act on.
///
/// ⚠ Parity with the TypeScript `classifyUpstreamError`, and for the same
/// reason: a backend that has gone away (ECONNREFUSED against a ClusterIP
/// means ZERO ready endpoints) is a different incident from one that answered
/// badly, and collapsing both into a bare 502 made them indistinguishable.
/// `retryable` says only that a retry COULD succeed; a timeout is excluded
/// because retrying a hung backend adds load to something already failing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpstreamFailure {
    pub status: StatusCode,
    pub class: &'static str,
    pub retryable: bool,
    /// The Node error code TypeScript reports for the same failure — the
    /// `code` attribute on `proxy.errors`, so a panel splits the same way on
    /// either engine. `none` when there is no equivalent.
    pub code: &'static str,
}

/// `Retry-After` for a retryable failure, in seconds. Same constant as the
/// TypeScript forwarder, deliberately short: a minimum, not a promise.
pub const RETRY_AFTER_SECONDS: u32 = 5;

/// Classify a client error by the `io::Error` at the root of its cause chain.
pub fn classify_upstream_error(err: &hyper_util::client::legacy::Error) -> UpstreamFailure {
    use std::io::ErrorKind;

    // ⚠ Two chains, not one. `Error::source()` on an `io::Error` returns the
    // INNER error's source — it skips the inner error itself — and hyper-rustls
    // wraps the TLS failure as `io::Error::other(io::Error::new(InvalidData,
    // rustls::Error))`, so walking `source()` alone sees an `Other` and stops:
    // an untrusted certificate classified as "dns". Each `io::Error` is
    // descended through `get_ref()` instead, which is where the wrapped value
    // actually lives.
    let mut kind: Option<ErrorKind> = None;
    let mut tls = false;
    let mut message = String::new();
    fn descend(
        node: &(dyn std::error::Error + 'static),
        kind: &mut Option<ErrorKind>,
        tls: &mut bool,
        message: &mut String,
    ) {
        if node.downcast_ref::<rustls::Error>().is_some() {
            *tls = true;
            return;
        }
        if let Some(io) = node.downcast_ref::<std::io::Error>() {
            *kind = Some(io.kind());
            if io.kind() == ErrorKind::InvalidData {
                *tls = true;
            }
            message.push_str(&io.to_string());
            if let Some(inner) = io.get_ref() {
                descend(inner, kind, tls, message);
            }
            return;
        }
        message.push_str(&node.to_string());
        if let Some(next) = node.source() {
            descend(next, kind, tls, message);
        }
    }
    if let Some(source) = std::error::Error::source(err) {
        descend(source, &mut kind, &mut tls, &mut message);
    }

    // ⚠ A TLS failure — an untrusted CA, a name mismatch, an expired backend
    // certificate — is a DISTINCT incident from a backend being absent, and
    // the one a certificate rotation causes. Not retryable: the next attempt
    // fails the same way. Same class as the TypeScript `classifyUpstreamError`.
    if tls {
        return UpstreamFailure {
            status: StatusCode::BAD_GATEWAY,
            class: "tls",
            retryable: false,
            code: "EPROTO",
        };
    }
    match kind {
        // No listener behind the address. On a ClusterIP: no ready endpoints.
        Some(ErrorKind::ConnectionRefused) => UpstreamFailure {
            status: StatusCode::SERVICE_UNAVAILABLE,
            class: "unavailable",
            retryable: true,
            code: "ECONNREFUSED",
        },
        // Reachable but never answered. 504, and NOT retryable.
        Some(ErrorKind::TimedOut) => UpstreamFailure {
            status: StatusCode::GATEWAY_TIMEOUT,
            class: "timeout",
            retryable: false,
            code: "ETIMEDOUT",
        },
        // Died mid-exchange. Not safe to replay blind.
        Some(ErrorKind::BrokenPipe) => UpstreamFailure {
            status: StatusCode::BAD_GATEWAY,
            class: "reset",
            retryable: false,
            code: "EPIPE",
        },
        Some(ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted) => UpstreamFailure {
            status: StatusCode::BAD_GATEWAY,
            class: "reset",
            retryable: false,
            code: "ECONNRESET",
        },
        // Any other failure to CONNECT means the request never arrived — the
        // retryable case. Name resolution reports itself only in the message.
        _ if err.is_connect() => {
            let lower = message.to_ascii_lowercase();
            let (class, code) =
                if lower.contains("dns") || lower.contains("resolve") || lower.contains("lookup") {
                    ("dns", "ENOTFOUND")
                } else {
                    ("unavailable", "ECONNREFUSED")
                };
            UpstreamFailure {
                status: StatusCode::SERVICE_UNAVAILABLE,
                class,
                retryable: true,
                code,
            }
        }
        _ => UpstreamFailure {
            status: StatusCode::BAD_GATEWAY,
            class: "unknown",
            retryable: false,
            code: "none",
        },
    }
}

/// The response for a request no backend answered. Same shape as the
/// TypeScript `failureResponse`: `{"error", "class"}` plus `Retry-After` when
/// a retry could succeed.
pub fn failure_response(err: &hyper_util::client::legacy::Error) -> Response<ProxyBody> {
    let failure = classify_upstream_error(err);
    // TypeScript's `code` is undefined where Rust says `none`.
    gatecast_core::dp_debug!(
        "[proxy] upstream failure class={} code={} -> {}",
        failure.class,
        if failure.code == "none" { "undefined" } else { failure.code },
        failure.status.as_u16()
    );
    crate::telemetry::instruments().errors.add(
        1,
        &[
            opentelemetry::KeyValue::new("source", "proxy"),
            opentelemetry::KeyValue::new("code", failure.code),
            opentelemetry::KeyValue::new("class", failure.class),
        ],
    );
    // The whole cause chain, because hyper's own Display is "client error
    // (Connect)" — which names the phase and hides the reason.
    let mut detail = err.to_string();
    let mut source = std::error::Error::source(err);
    while let Some(cause) = source {
        detail.push_str(": ");
        detail.push_str(&cause.to_string());
        source = cause.source();
    }
    let body = Full::new(Bytes::from(format!(
        "{{\"error\":{:?},\"class\":{:?}}}",
        format!("upstream unreachable: {detail}"),
        failure.class
    )))
    .map_err(|never| match never {})
    .boxed();
    let mut builder = Response::builder()
        .status(failure.status)
        .header("content-type", "application/json");
    if failure.retryable {
        builder = builder.header("retry-after", RETRY_AFTER_SECONDS.to_string());
    }
    builder.body(body).expect("failure response builds")
}

/// `ProxyConfig.backend_timeout`'s default (`docs/LIMITS.md` §4).
pub const DEFAULT_BACKEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// `ProxyConfig.sse_keep_alive`'s default. ⇄ TypeScript `DEFAULT_SSE_KEEPALIVE_MS`.
pub const DEFAULT_SSE_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(25);
/// `ProxyConfig.header_timeout`'s default.
pub const DEFAULT_HEADER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// `ProxyConfig.max_header_bytes`'s default: Node's `maxHeaderSize`.
pub const DEFAULT_MAX_HEADER_BYTES: usize = 16 * 1024;

/// The backend did not send its response headers in time.
pub(crate) struct BackendTimedOut(pub(crate) std::time::Duration);

/// A backend call, bounded by `backend_timeout`.
pub(crate) async fn within_backend_timeout<T>(
    limit: Option<std::time::Duration>,
    call: impl std::future::Future<Output = T>,
) -> Result<T, BackendTimedOut> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, call).await.map_err(|_| BackendTimedOut(limit)),
        None => Ok(call.await),
    }
}

/// 504 for a backend that did not answer in time — TypeScript's
/// `failureResponse(BackendTimeoutError)`, byte for byte. Not retryable: the
/// request may have been acted on.
fn timeout_response(BackendTimedOut(limit): BackendTimedOut) -> Response<ProxyBody> {
    gatecast_core::dp_debug!("[proxy] upstream failure class=timeout code=ETIMEDOUT -> 504");
    crate::telemetry::instruments().errors.add(
        1,
        &[
            opentelemetry::KeyValue::new("source", "proxy"),
            opentelemetry::KeyValue::new("code", "ETIMEDOUT"),
            opentelemetry::KeyValue::new("class", "timeout"),
        ],
    );
    crate::telemetry::record_refusal(crate::telemetry::Refusal::BackendTimeout);
    let body = format!(r#"{{"error":"backend did not respond within {}ms","class":"timeout"}}"#, limit.as_millis());
    Response::builder()
        .status(StatusCode::GATEWAY_TIMEOUT)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed())
        .expect("timeout response builds")
}

/// How every inbound connection is served: HTTP/1.1 limits a slow or
/// oversized request head (`docs/LIMITS.md` §4).
fn connection_builder(config: &ProxyConfig) -> auto::Builder<TokioExecutor> {
    let mut builder = auto::Builder::new(TokioExecutor::new());
    // WebSockets over HTTP/2 (RFC 8441): extended CONNECT is offered.
    builder.http2().enable_connect_protocol();
    builder
        .http1()
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(config.header_timeout)
        // hyper refuses a buffer under 8 KiB.
        .max_buf_size(config.max_header_bytes.max(8 * 1024));
    builder
}

/// The HTTP/1.1-only connection builder, with `connection_builder`'s HTTP/1.1
/// limits: a plaintext listener without `h2c`.
fn http1_builder(config: &ProxyConfig) -> hyper::server::conn::http1::Builder {
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(config.header_timeout)
        .max_buf_size(config.max_header_bytes.max(8 * 1024));
    builder
}

/// 403 for an address an IP list refuses (`docs/LIMITS.md` §6).
fn ip_refusal(
    list: &gatecast_core::ip_list::IpList,
    config: &ProxyConfig,
    peer: Option<SocketAddr>,
    parts: &http::request::Parts,
    route: Option<&str>,
) -> Option<Response<ProxyBody>> {
    let address = config.client_address.of(peer.map(|p| p.ip().to_string()).as_deref(), &parts.headers);
    if list.permits(address.as_deref()) {
        return None;
    }
    crate::telemetry::record_refusal(crate::telemetry::Refusal::IpDenied);
    log_rejection(parts, StatusCode::FORBIDDEN, gatecast_core::rejection_log::Reason::IpDenied, route);
    Some(error_response(StatusCode::FORBIDDEN, "Forbidden"))
}

/// What a request on a route is: a WebSocket upgrade, an SSE connection, or
/// a request for the pipeline — the rejection line's `kind`.
fn request_kind(headers: &http::HeaderMap) -> gatecast_core::rejection_log::Kind {
    use gatecast_core::rejection_log::Kind;
    if crate::websocket::wants_websocket(headers) {
        Kind::Ws
    } else if headers
        .get(http::header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|accept| accept.contains("text/event-stream"))
    {
        Kind::Sse
    } else {
        Kind::Http
    }
}

/// The rejection line for a request refused before the pipeline
/// (`docs/REJECTIONS.md`); its kind from its headers.
fn log_rejection(parts: &http::request::Parts, status: StatusCode, reason: gatecast_core::rejection_log::Reason, route: Option<&str>) {
    crate::log::rejected(
        status,
        gatecast_core::rejection_log::Refusal::new(reason),
        request_kind(&parts.headers),
        &parts.method,
        parts.uri.path(),
        route,
    );
}

/// The listener's request body, as the forwarder takes it.
fn upstream_body(body: Incoming) -> UpstreamBody {
    body.map_err(UpstreamError::from).boxed()
}

/// Largest control-endpoint body the proxy will hold in memory.
///
/// ⚠ These paths COLLECT: a callback or a publish is buffered whole before it
/// is dispatched, unlike proxied traffic which streams. Unbounded, one caller
/// posting a large body makes the proxy allocate it — and on the callback
/// surface that caller is a backend, so a bug upstream becomes an out-of-memory
/// here. 1 MiB is far above any real control message.
pub const MAX_CONTROL_BODY_BYTES: u64 = 1024 * 1024;

/// Collect a body, refusing one larger than [`MAX_CONTROL_BODY_BYTES`].
///
/// ⚠ Two checks, and only ONE of them is the enforcement.
///
/// `Limited` is what actually bounds this: it fails the read at the limit
/// whatever the caller declared, so a chunked body with no length is refused
/// like any other. Mutation testing confirms it — removing the hint check below
/// changes no test result.
///
/// The hint check is kept anyway, and is not dead code: it refuses a body whose
/// declared `Content-Length` is already over the limit WITHOUT reading it. The
/// difference is not whether an oversized body is refused but when — before a
/// megabyte crosses the socket, or after. That is worth a branch on a path
/// whose caller may be a misbehaving backend, and it is why no test covers it
/// in isolation: the observable outcome is identical either way.
#[allow(clippy::result_large_err)]
// ⚠ The large `Err` is the POINT: it is the ready-made refusal response, so the
// caller returns it directly instead of rebuilding one at each call site and
// getting the status or body subtly different. Boxing it to satisfy the lint
// would add an allocation on a path that only runs when a request is already
// being rejected.
async fn collect_bounded(
    body: UpstreamBody,
) -> Result<Bytes, Response<BoxBody<Bytes, hyper::Error>>> {
    use http_body::Body as _;
    use http_body_util::BodyExt;

    let hint = body.size_hint();
    if hint.lower() > MAX_CONTROL_BODY_BYTES
        || hint
            .upper()
            .is_some_and(|upper| upper > MAX_CONTROL_BODY_BYTES)
    {
        crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
        return Err(error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "body exceeds the control-endpoint limit",
        ));
    }

    let limited = http_body_util::Limited::new(body, MAX_CONTROL_BODY_BYTES as usize);
    match limited.collect().await {
        Ok(collected) => Ok(collected.to_bytes()),
        Err(_) => {
            crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
            Err(error_response(StatusCode::PAYLOAD_TOO_LARGE, "body exceeds the control-endpoint limit"))
        }
    }
}

/// Build the connector both forwarding clients use.
///
/// ⚠ `roots` is not optional in the useful case. The public web PKI does not
/// sign in-cluster certificates, so a mesh backend over TLS is unreachable with
/// the default roots — and the TypeScript forwarder has always taken a CA
/// bundle for exactly this (`upstreamTls.clientCert.ca`). Passing `None` keeps
/// the webpki roots, which is right for a backend on the public internet and
/// wrong for everything inside a cluster.
fn upstream_connector(
    roots: Option<rustls::RootCertStore>,
    client_cert: Option<UpstreamClientCert>,
) -> hyper_rustls::HttpsConnector<HttpConnector> {
    upstream_connector_for(roots, client_cert, false)
}

/// The upstream connector; `http2`: offer only `h2` over TLS (native gRPC to
/// a backend, `grpc_upstream`), else HTTP/1.1.
pub(crate) fn upstream_connector_for(
    roots: Option<rustls::RootCertStore>,
    client_cert: Option<UpstreamClientCert>,
    http2: bool,
) -> hyper_rustls::HttpsConnector<HttpConnector> {
    let builder = hyper_rustls::HttpsConnectorBuilder::new();
    // ⚠ A client certificate needs an explicit `ClientConfig`, so the webpki
    // roots are loaded by hand for that case rather than through the
    // connector's shortcut — otherwise "has a client cert" would silently mean
    // "trusts nothing".
    let builder = match (roots, client_cert) {
        (None, None) => {
            ensure_crypto_provider();
            builder.with_webpki_roots()
        }
        (roots, client_cert) => {
            let roots = roots.unwrap_or_else(|| rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            });
            ensure_crypto_provider();
            let config = rustls::ClientConfig::builder().with_root_certificates(roots);
            let config = match client_cert {
                Some(UpstreamClientCert { certs, key }) => config
                    .with_client_auth_cert(certs, key)
                    // A key that does not match its certificate is a config
                    // error surfaced at startup by the caller; here it degrades
                    // to no client auth rather than panicking a request path.
                    .unwrap_or_else(|err| {
                        gatecast_core::dp_error!("gatecast-proxy: upstream client certificate rejected: {err}");
                        rustls::ClientConfig::builder()
                            .with_root_certificates(rustls::RootCertStore::empty())
                            .with_no_client_auth()
                    }),
                None => config.with_no_client_auth(),
            };
            builder.with_tls_config(config)
        }
    };
    // ⚠ Both, and in that order. An https backend gets TLS; an http one is
    // still plaintext. Forcing `https_only` would break every in-cluster
    // backend addressed by service name.
    let builder = builder.https_or_http();
    if http2 {
        builder.enable_http2().build()
    } else {
        builder.enable_http1().build()
    }
}

/// The response body the proxy hands back.
///
/// Boxed rather than concrete because the two sources differ: an upstream reply
/// is a `hyper::body::Incoming` that must be **passed through frame by frame**,
/// while a proxy-generated error is a complete `Full<Bytes>`. Collecting the
/// upstream one to unify them is what made SSE impossible — see `forward`.
pub type ProxyBody = BoxBody<Bytes, hyper::Error>;

/// Forward one request and return the backend's response.
/// One request, measured — TypeScript's request handler: `route_type`,
/// `proxy.http.in_flight`, inbound bytes, and a SERVER span
/// `proxy.http.request` continuing any inbound `traceparent`, active for
/// everything the request does. The rest is recorded when the response body
/// is done (`telemetry::RequestRecord`). A WebSocket upgrade is not an HTTP
/// request here, as in TypeScript's separate `upgrade` handler.
pub(crate) async fn serve(
    req: Request<UpstreamBody>,
    config: Arc<ProxyConfig>,
    client: HttpClient,
    peer: Option<std::net::SocketAddr>,
) -> Result<Response<ProxyBody>, hyper::Error> {
    // `response_headers` on every answer, whichever path produced it — the one
    // place every HTTP response (HTTP/1, /2 and, through serve_io, /3) leaves by.
    let stamp = config.response_headers.clone();
    let asked_upgrade = req.version() == http::Version::HTTP_11 && req.headers().contains_key(http::header::UPGRADE);
    // A WebSocket over HTTP/2 (RFC 8441) takes the HTTP/1.1 upgrade's path.
    let mut req = req;
    let over_h2 = crate::websocket::is_h2_websocket(&req);
    if over_h2 {
        crate::websocket::reshape_h2(&mut req);
    }
    let mut response = serve_request(req, config, client, peer).await?;
    // A WebSocket proxied to a backend answers 101; on HTTP/2 the stream opens
    // with 200 and carries no connection-level headers (RFC 8441).
    if over_h2 && response.status() == StatusCode::SWITCHING_PROTOCOLS {
        *response.status_mut() = StatusCode::OK;
        for name in ["connection", "upgrade", "sec-websocket-accept"] {
            response.headers_mut().remove(name);
        }
    }
    for (name, value) in stamp {
        response.headers_mut().insert(name, value);
    }
    // A refused upgrade ends its connection, as TypeScript's `rejectUpgrade`
    // destroys the socket. Kept open, a client that never closes it (`ws` after
    // `unexpected-response` does not) holds a drain for its whole timeout.
    if asked_upgrade && response.status() != StatusCode::SWITCHING_PROTOCOLS {
        response.headers_mut().insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
    }
    Ok(response)
}

async fn serve_request(
    req: Request<UpstreamBody>,
    config: Arc<ProxyConfig>,
    client: HttpClient,
    peer: Option<std::net::SocketAddr>,
) -> Result<Response<ProxyBody>, hyper::Error> {
    use opentelemetry::trace::{FutureExt, SpanKind, TraceContextExt, Tracer};
    use opentelemetry::KeyValue;
    if crate::websocket::wants_websocket(req.headers()) {
        gatecast_core::dp_debug!("[server] WS upgrade {}", req.uri().path_and_query().map_or("/", |p| p.as_str()));
        return forward(req, config, client, peer).await;
    }
    let url = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();
    let method = req.method().to_string();
    let protocol = crate::telemetry::protocol_version(&req);
    let is_sse = req
        .headers()
        .get(http::header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/event-stream"));
    let route_type = match config.policy.as_ref() {
        Some(p) => gatecast_core::telemetry::classify_route(&url, is_sse, &p.surfaces),
        None => gatecast_core::telemetry::route_type(&url, is_sse, gatecast_core::surfaces::DEFAULT_PREFIX, &[]),
    };
    gatecast_core::dp_debug!("[server] {method} {url} route_type={route_type}");
    let instruments = crate::telemetry::instruments();
    // Released when the request ends, or at a hand-over (`exchange::hand_over`).
    let in_flight = crate::telemetry::InFlight::begin(route_type);
    let bytes_in = crate::telemetry::content_length(req.headers());
    let mut req = req;
    req.extensions_mut().insert(in_flight.clone());

    let header = |name: &str| {
        req.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let parent = crate::telemetry::extract(
        header("traceparent").as_deref(),
        header("tracestate").as_deref(),
    );
    let tracer = crate::telemetry::tracer();
    let mut attributes = vec![
        KeyValue::new("http.method", method.clone()),
        KeyValue::new("http.url", url.clone()),
        KeyValue::new("http.route_type", route_type),
        KeyValue::new("network.protocol.version", protocol),
    ];
    // The client behind trusted proxies (OpenTelemetry `client.address`).
    if let Some(client_address) = config.client_address.of(peer.map(|p| p.ip().to_string()).as_deref(), req.headers()) {
        attributes.push(KeyValue::new("client.address", client_address));
    }
    let span = tracer
        .span_builder("proxy.http.request")
        .with_kind(SpanKind::Server)
        .with_attributes(attributes)
        .start_with_context(&tracer, &parent);
    let cx = parent.with_span(span);
    let mut record = crate::telemetry::RequestRecord {
        counted: true,
        in_flight,
        bytes_in,
        telemetry: config.telemetry.clone(),
        route_type,
        protocol,
        method,
        started: std::time::Instant::now(),
        status: 500,
        content_length: None,
        cx: cx.clone(),
        url,
        upstream: None,
    };
    match forward(req, config, client, peer).with_context(cx).await {
        Ok(mut response) => {
            record.status = response.status().as_u16();
            record.upstream = response.extensions_mut().remove::<crate::stages::AnsweredBy>().map(|a| a.0);
            record.content_length = crate::telemetry::content_length(response.headers());
            // Handed over: the receiving pipeline counts it.
            record.counted = response.extensions().get::<exchange::Delegated>().is_none();
            Ok(response.map(|body| {
                crate::telemetry::Measured {
                    inner: body,
                    _record: record,
                }
                .boxed()
            }))
        }
        Err(err) => {
            instruments
                .errors
                .add(1, &[KeyValue::new("source", "server")]);
            Err(err)
        }
    }
}

/// Serve one routed request without a socket — what `benches/request_path.rs`
/// measures. Not API: hidden, and free to change.
#[doc(hidden)]
pub async fn serve_routed_for_bench(
    req: Request<UpstreamBody>,
    config: Arc<ProxyConfig>,
    client: HttpClient,
    peer: Option<std::net::SocketAddr>,
) -> Result<Response<ProxyBody>, hyper::Error> {
    forward(req, config, client, peer).await
}

async fn forward(
    req: Request<UpstreamBody>,
    config: Arc<ProxyConfig>,
    client: HttpClient,
    peer: Option<std::net::SocketAddr>,
) -> Result<Response<ProxyBody>, hyper::Error> {
    let (mut parts, body) = req.into_parts();
    // The head as the CLIENT sent it, for a hand-over: before this hop adds
    // its forwarding headers, which the receiving pipeline adds itself.
    let original_head = config.delegate_exchange.as_ref().map(|_| exchange::head_of(&parts, peer));

    // ⚠ LISTENER facts, applied before anything else runs — the peer address,
    // the protocol this socket terminated, and the Host the CLIENT asked for.
    // Recorded here, before the Host is rewritten for the backend, because
    // reading it afterwards would record what we are about to send, which the
    // backend already knows. Same place as the TypeScript handler: context
    // construction, ahead of every module.
    {
        let client_address = peer.map(|p| p.ip().to_string());
        let host = parts
            .headers
            .get(http::header::HOST)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let facts = gatecast_core::forwarded::Facts {
            client_address: client_address.as_deref(),
            // The listener terminates TLS when `config.tls` is set; otherwise a
            // hop in front did, and its own header (preserved below) is the
            // better record.
            proto: if config.tls.is_some() {
                "https"
            } else {
                "http"
            },
            host: host.as_deref(),
        };
        gatecast_core::forwarded::apply(&mut parts.headers, &facts, config.forwarded);
    }

    // ── Policy ────────────────────────────────────────────────────────
    //
    // Before the URI is rewritten and before anything reaches a backend. The
    // ordering inside `decide` is the tested part; what matters here is that
    // NOTHING happens before it.
    // ── The shared prefix: the ROUTER ─────────────────────────────────
    //
    // Runs once and chooses WHICH array runs. Control endpoints are served
    // here rather than as a module because they terminate rather than proxy —
    // and a WebSocket upgrade needs the connection's upgrade handle, which no
    // marshallable context can carry.
    let mut backend: Backend = config.backend.clone();
    let mut chosen_name: Option<String> = None;
    let mut selector: Option<gatecast_core::auth::AuthSelector> = None;
    // Which compiled array runs: the route's, or the unrouted one.
    let mut route_index: Option<usize> = None;
    let mut route_cors = false;
    if let Some(policy) = config.policy.as_ref() {
        let path = parts
            .uri
            .path_and_query()
            .map(|p| p.as_str())
            .unwrap_or("/")
            .to_string();
        let headers: Vec<(String, String)> = parts
            .headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_ascii_lowercase(),
                    value.to_str().unwrap_or("").to_string(),
                )
            })
            .collect();

        let routed = std::time::Instant::now();
        let decision = policy.decide(&gatecast_core::route::RequestHead {
            path: &path,
            headers: &headers,
        });
        crate::telemetry::record_stage("router", routed);
        // Session handoff (docs/SESSION.md): after the path filter, before the
        // control endpoints and every route — TypeScript's step 0b.
        if !matches!(decision, gatecast_core::pipeline::Decision::Refused { .. }) {
            // The server-wide IP lists: after the path filter, before anything
            // else — control endpoints and the session included.
            if let Some(list) = config.ip_list.as_ref() {
                if let Some(refused) = ip_refusal(list, &config, peer, &parts, None) {
                    return Ok(refused);
                }
            }
            // The session endpoint: the matched route's own session first (the
            // request is routed like any other), then the server-wide one by host.
            let session_path = config.session.as_ref().map(|s| s.path.clone()).or_else(|| {
                (!config.route_sessions.is_empty()).then(|| format!("{}/session", policy.surfaces.first().map_or(gatecast_core::surfaces::DEFAULT_PREFIX, |s| s.prefix.as_str())))
            });
            if session_path.as_deref() == Some(parts.uri.path()) && config.delegate_exchange.is_none() {
                let matched = match &decision {
                    gatecast_core::pipeline::Decision::Proceed { route, .. } => policy.route(*route),
                    _ => None,
                };
                if let Some(session) = matched.and_then(|r| config.route_sessions.get(&r.name)).cloned() {
                    // The route's IP lists and request rate limits cover its
                    // session endpoint too. ⇄ TypeScript.
                    if let Some(list) = matched.and_then(|r| r.ip.as_ref()) {
                        if let Some(refused) = ip_refusal(list, &config, peer, &parts, matched.map(|r| r.name.as_str())) {
                            return Ok(refused);
                        }
                    }
                    if let (Some(limiter), Some(found)) = (config.limiter.as_ref(), matched) {
                        let buckets = {
                            let address = config.client_address.of(peer.map(|p| p.ip().to_string()).as_deref(), &parts.headers);
                            let headers = &parts.headers;
                            let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
                            // The mint's caller is not authenticated yet: a `user` key
                            // does not apply here, `ip` and `user-or-ip` (as ip) do.
                            let caller = gatecast_core::rate_limit::Caller { address: address.as_deref(), user: None, route: &found.name, header: &header };
                            limiter.limiter.buckets(gatecast_core::rate_limit::Counted::Requests, parts.uri.path(), &caller)
                        };
                        if let Some(limited) = limiter.check(buckets).await {
                            crate::telemetry::record_refusal(crate::telemetry::Refusal::RateLimited);
                            log_rejection(&parts, StatusCode::TOO_MANY_REQUESTS, gatecast_core::rejection_log::Reason::RateLimited, Some(&found.name));
                            let mut response = error_response(StatusCode::TOO_MANY_REQUESTS, "Too many requests");
                            response.headers_mut().insert(http::header::RETRY_AFTER, http::HeaderValue::from(limited.retry_after_secs));
                            return Ok(response);
                        }
                    }
                    return Ok(crate::session::serve(&session, &config, &parts, body, peer, true).await);
                }
                if let Some(session) = config.session.as_ref() {
                    return Ok(crate::session::serve(session, &config, &parts, body, peer, false).await);
                }
                return Ok(error_response(StatusCode::NOT_FOUND, "Not found"));
            }
            if let Some(delegate) = config.delegate_exchange.as_ref() {
                if config.session_handover_path.as_deref() == Some(parts.uri.path()) {
                    return Ok(exchange::hand_over(delegate, original_head.expect("captured"), parts, body, &config, None).await);
                }
            }
        }
        // TypeScript's order: the path filter, then this port's control
        // endpoints (both inside `decide`), THEN a control path that belongs
        // to a surface on another port is refused rather than forwarded, and
        // a port that does not proxy refuses the rest.
        if !matches!(
            decision,
            gatecast_core::pipeline::Decision::Refused { .. } | gatecast_core::pipeline::Decision::Control { .. }
        ) && (!config.serves_proxy
            || config.elsewhere.iter().any(|s| gatecast_core::surfaces::control_endpoint_at(&path, s).is_some()))
        {
            if gatecast_core::log::debug_enabled()
                && config.elsewhere.iter().any(|s| gatecast_core::surfaces::control_endpoint_at(&path, s).is_some())
            {
                gatecast_core::dp_debug!("[server] control path bound to another surface {path}");
            }
            return Ok(error_response(StatusCode::NOT_FOUND, "Not found"));
        }
        // Webhooks, under their own path — after this port's control
        // endpoints, before routing (TypeScript's order).
        if let (Some(intake), Some(control)) = (config.webhooks.as_ref(), config.control.as_ref()) {
            if !matches!(decision, gatecast_core::pipeline::Decision::Refused { .. } | gatecast_core::pipeline::Decision::Control { .. }) {
                if let Some(hook_path) = intake.path_of(&path) {
                    return Ok(serve_webhook(intake, control, &hook_path, &parts, body, peer).await);
                }
            }
        }
        // A route reached through a list entry with a `strip_prefix` sees the
        // path without it from here on — TypeScript's router strips when it
        // chooses the route. Only for a route served here: a delegated request
        // is routed (and stripped) again by the pipeline it is handed to.
        if let gatecast_core::pipeline::Decision::Proceed { route, .. } = &decision {
            let head = gatecast_core::route::RequestHead { path: &path, headers: &headers };
            let stripped = policy
                .route(*route)
                .and_then(|r| r.should_handle.strip_for(&head))
                .and_then(|prefix| gatecast_core::route::strip_route_prefix(&path, prefix));
            if let Some(stripped) = stripped {
                let mut builder = http::Uri::builder();
                if let Some(scheme) = parts.uri.scheme() {
                    builder = builder.scheme(scheme.clone());
                }
                if let Some(authority) = parts.uri.authority() {
                    builder = builder.authority(authority.clone());
                }
                if let Ok(uri) = builder.path_and_query(stripped.as_str()).build() {
                    parts.uri = uri;
                }
            }
        }
        match decision {
            gatecast_core::pipeline::Decision::Refused { status, stage } => {
                // ⇄ TypeScript: a route's own (scoped) rule is the proxy
                // stage's line, naming the route; any other refusal is the
                // listener's — the WebSocket upgrade's, or the request's.
                let wants_ws = gatecast_core::log::debug_enabled() && crate::websocket::wants_websocket(&parts.headers);
                let scoped_route = (gatecast_core::log::debug_enabled() && !wants_ws && stage == gatecast_core::pipeline::Stage::PathFilterScoped)
                    .then(|| match policy.router.resolve(&gatecast_core::route::RequestHead { path: &path, headers: &headers }) {
                        gatecast_core::route::Decision::Route(i) => policy.route(i).map(|r| r.name.clone()),
                        _ => None,
                    })
                    .flatten();
                match scoped_route {
                    Some(route) => gatecast_core::dp_debug!("[proxy] path disabled for route {route}: {path}"),
                    None => gatecast_core::dp_debug!("[server] {}path disabled {path}", if wants_ws { "WS " } else { "" }),
                }
                crate::telemetry::record_refusal(crate::telemetry::Refusal::PathFiltered);
                let status = StatusCode::from_u16(status).unwrap_or(StatusCode::NOT_FOUND);
                log_rejection(&parts, status, gatecast_core::rejection_log::Reason::PathDenied, None);
                let refused = error_response(status, "not found");
                // A route's own (scoped) rule is TypeScript's `pathFilter`
                // module, in the route's array: its refusal advertises HTTP/3.
                return Ok(if stage == gatecast_core::pipeline::Stage::PathFilterScoped { with_alt_svc(&config, refused) } else { refused });
            }
            // A control endpoint this listener has no control plane for: the
            // receiving pipeline owns the connections (native listener).
            gatecast_core::pipeline::Decision::Control { .. } if config.delegate_exchange.is_some() && config.control.is_none() => {
                let delegate = config.delegate_exchange.as_ref().expect("checked");
                return Ok(exchange::hand_over(delegate, original_head.expect("captured"), parts, body, &config, None).await);
            }
            gatecast_core::pipeline::Decision::NotFound if config.delegate_exchange.is_some() => {
                let delegate = config.delegate_exchange.as_ref().expect("checked");
                return Ok(exchange::hand_over(delegate, original_head.expect("captured"), parts, body, &config, None).await);
            }
            gatecast_core::pipeline::Decision::Delegate { route } if config.delegate_exchange.is_some() => {
                let delegate = config.delegate_exchange.as_ref().expect("checked");
                return Ok(exchange::hand_over(delegate, original_head.expect("captured"), parts, body, &config, Some(route)).await);
            }
            gatecast_core::pipeline::Decision::NotFound => match config.delegate.as_ref() {
                // The JavaScript router may match what this one could not —
                // its matchers include predicates and regexes that `gatecast-core`
                // deliberately refuses.
                Some(delegate) => backend = delegate.clone(),
                // TypeScript's `fallback: false` — the pre-3.0.0 catch-all,
                // for a proxy in front of one upstream.
                None if config.fallback_to_default => {}
                // TypeScript's `notFoundRoute`: 404 `{"error":"Not found"}`,
                // before any credential check. Not a gateway error — a request
                // with no route has nothing to blame an upstream for.
                None => return Ok(with_alt_svc(&config, error_response(StatusCode::NOT_FOUND, "Not found"))),
            },
            // ⚠ REFUSED, not served, when there is no control plane: authorising
            // something and dropping it is worse than saying so.
            gatecast_core::pipeline::Decision::Control { endpoint, surface } => {
                let surface = &policy.surfaces[surface];
                // Readiness needs no control plane, and no credential — a load
                // balancer and the kubelet probe it. ⇄ TypeScript.
                if endpoint == "ready" {
                    return Ok(serve_ready(&parts.method, &config, &client).await);
                }
                if config.control.is_none() {
                    return Ok(error_response(
                        StatusCode::NOT_IMPLEMENTED,
                        &format!("control endpoint {endpoint} is not served here"),
                    ));
                }
                // The peer transport's listener (docs/PEER-TRANSPORT.md), on the surface
                // hosting `callback`: before the POST-only rule and the
                // surface's own gate — peers prove themselves in-band (the
                // shared secret), after the network check.
                if endpoint == "callback" && parts.uri.path() == format!("{}{}", surface.prefix, gatecast_core::peer::PEER_PATH) {
                    let remote = peer.map(|p| p.ip().to_string());
                    return Ok(match config.control.as_ref().and_then(|c| c.peer()) {
                        Some(listener) => listener.serve(&mut parts, surface.trusted, remote.as_deref()),
                        None => error_response(StatusCode::NOT_FOUND, "Not found"),
                    });
                }
                // ⚠ Provenance comes from the SOCKET, never from a header.
                // `X-Forwarded-For` is client-supplied unless something strips
                // it, and an internal caller may assert any identity — so
                // reading it here would let anyone on the internet publish as
                // a backend. The peer address is the only thing a client
                // cannot choose.
                // A GET with a query on `message` is a frame kept by reference
                // (docs/BY-REFERENCE.md).
                let ref_get = endpoint == "message" && parts.method == http::Method::GET && parts.uri.query().is_some();
                // An SSE client's message is checked against the origin
                // allowlist exactly as a connection is (TypeScript kind
                // 'message'), and so is a GET for a frame kept by reference.
                if endpoint == "message" && (parts.method == http::Method::POST || ref_get) {
                    let origin = parts
                        .headers
                        .get(http::header::ORIGIN)
                        .and_then(|v| v.to_str().ok());
                    if !origin_admitted(&config, &parts, origin) {
                        gatecast_core::dp_debug!("[server] origin rejected kind=message origin={}", origin.unwrap_or("(none)"));
                        if gatecast_core::log::debug_enabled() {
                            if let Some(gatecast_core::messaging::ControlPath::Message { connection_id }) =
                                gatecast_core::messaging::parse_control_path(&path, &surface.prefix)
                            {
                                gatecast_core::dp_debug!("[server] message unauthorized id={connection_id}");
                            }
                        }
                        crate::telemetry::record_refusal(crate::telemetry::Refusal::OriginDenied);
                        crate::log::rejected(
                            StatusCode::FORBIDDEN,
                            gatecast_core::rejection_log::Refusal::new(gatecast_core::rejection_log::Reason::OriginDenied),
                            gatecast_core::rejection_log::Kind::Message,
                            &parts.method,
                            parts.uri.path(),
                            None,
                        );
                        return Ok(error_response(StatusCode::FORBIDDEN, "Forbidden"));
                    }
                }
                // As TypeScript: a wrong method is 405 before the surface asks
                // for anything.
                if matches!(endpoint.as_str(), "publish" | "callback" | "message")
                    && parts.method != http::Method::POST
                    && !ref_get
                {
                    return Ok(error_response(
                        StatusCode::METHOD_NOT_ALLOWED,
                        "Method not allowed",
                    ));
                }
                let remote = peer.map(|p| p.ip().to_string());
                // The surface's own gate, ahead of anything the endpoint does
                // itself (TypeScript's `surfaceAllows`).
                let mut admitted = false;
                if let Some(gate) = surface.auth.as_ref().filter(|g| !g.is_unauthenticated()) {
                    let connection = crate::auth::Connection {
                        surface: &surface.name,
                        trusted: surface.trusted,
                        remote_address: remote.as_deref(),
                        internal_cidrs: &config.internal_cidrs,
                        internal: &config.internal_auth,
                        mtls: &config.mtls,
                        signed: config.signed.as_ref(),
                    };
                    match crate::auth::authenticate_at(
                        gate,
                        &connection,
                        config.oidc.as_ref(),
                        &config.jwks,
                        &path,
                        &headers,
                        crate::auth::now_secs(),
                    )
                    .await
                    {
                        crate::auth::Outcome::Authenticated(_) => admitted = true,
                        _ if !gate.required => {}
                        other => {
                            gatecast_core::dp_error!("gatecast-proxy: surface {} refused {endpoint}: {other:?}", surface.name);
                            gatecast_core::dp_debug!("[server] surface {} rejected {path}", surface.name);
                            crate::telemetry::instruments()
                                .http_unauthorized
                                .add(1, &[]);
                            crate::telemetry::record_refusal(crate::telemetry::Refusal::Unauthorized);
                            return Ok(error_response(StatusCode::FORBIDDEN, "Forbidden"));
                        }
                    }
                }
                // A connectionless publish needs provenance, or a caller this
                // surface's own auth admitted. Without either it is refused —
                // where TypeScript serves an ungated publish and warns.
                let internal = admitted
                    || gatecast_core::net::internal_provenance(
                        surface.trusted,
                        remote.as_deref(),
                        &config.internal_cidrs,
                    )
                    .is_some();
                return serve_control(
                    &endpoint,
                    &mut parts,
                    &surface.prefix,
                    &surface.name,
                    body,
                    internal,
                    &config,
                    peer,
                )
                .await;
            }
            gatecast_core::pipeline::Decision::Delegate { .. } => match config.delegate.as_ref() {
                Some(delegate) => backend = delegate.clone(),
                // Nowhere to delegate to: refusing is the only honest answer,
                // since the route's hooks are the reason it exists.
                None => {
                    return Ok(with_alt_svc(&config, error_response(
                        StatusCode::NOT_IMPLEMENTED,
                        "route needs the JavaScript pipeline",
                    )))
                }
            },
            gatecast_core::pipeline::Decision::Proceed {
                route,
                selector: chosen,
            } => {
                // The route's IP lists, before anything else on it — before
                // auth, and before a connection is admitted (docs/LIMITS.md §6).
                if let Some(found) = policy.route(route).filter(|r| r.ip.is_some()) {
                    let list = found.ip.as_ref().expect("filtered");
                    if let Some(refused) = ip_refusal(list, &config, peer, &parts, Some(&found.name)) {
                        return Ok(with_alt_svc(&config, refused));
                    }
                }
                // ── A realtime connection on this route? ───────────────
                // SSE (`Accept: text/event-stream`) or a WebSocket upgrade on a
                // route path is a connection request, as in TypeScript — never
                // proxied upstream.
                let wants_ws = crate::websocket::wants_websocket(&parts.headers);
                let wants_sse = parts
                    .headers
                    .get(http::header::ACCEPT)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|accept| accept.contains("text/event-stream"));
                if wants_ws || wants_sse {
                    return Ok(
                        admit(&mut parts, &path, &config, policy, route, chosen, wants_ws, peer).await,
                    );
                }
                // Any route with methods authenticates — an OPTIONAL one too,
                // so an offered credential is verified and its principal
                // forwarded (TypeScript's "verify if offered, admit either
                // way"). `AuthModule` admits anonymously when it is optional.
                if !chosen.is_unauthenticated() {
                    selector = Some(chosen);
                }
                if let Some(found) = policy.route(route) {
                    route_index = Some(route);
                    route_cors = found.cors.is_some();
                    if let Some(named) = found.backend.as_deref() {
                        if let Some(configured) = config.backends.get(named) {
                            backend = configured.clone();
                            chosen_name = Some(named.to_string());
                        }
                    }
                }
                // ⚠ A Rust handler's hooks run IN the compiled array,
                // in-process, with no boundary crossing — which is the
                // difference between a hooked route costing 11.5-26µs
                // (increment 17) and nothing.
            }
        }
    }

    // ── The per-route pipeline ────────────────────────────────────────
    //
    // COMPILED once (`compiled.rs`); what differs per request goes in the
    // request handle. ⚠ `respond` FIRST, so its response phase runs LAST —
    // see `stages.rs`.
    //
    // What hooks and the backend see, as TypeScript's `proxy.ts` builds it:
    // the path without `strip_prefix`, and the caller's verified certificate
    // in the `forward` headers (any inbound value stripped first).
    let path = gatecast_core::paths::strip_path_prefix(
        parts.uri.path_and_query().map(|p| p.as_str()).unwrap_or("/"),
        &config.strip_prefix,
    )
    .into_owned();
    if let Some(forward) = config.forward_client_cert.as_ref() {
        forward.apply(&mut parts.headers, crate::tls::peer_cert().as_deref());
    }
    // The debug lines' view of the request: the URL as routing left it (a
    // route's `strip_prefix` applied, the server's not), as TypeScript's
    // `req.url`. Nothing is built when the lines are off.
    let traced = gatecast_core::log::debug_enabled().then(|| {
        let url = parts.uri.path_and_query().map_or("/", |p| p.as_str()).to_string();
        // TypeScript's `authorize` stage runs on every proxied request, after
        // CORS — so a preflight CORS answers never reaches it.
        let preflight = route_cors && {
            let header = |name: &str| parts.headers.get(name).and_then(|v| v.to_str().ok());
            gatecast_core::cors::is_preflight(parts.method.as_str(), header("origin"), header("access-control-request-method"))
        };
        if !preflight {
            gatecast_core::dp_debug!("[proxy] authorize {} {url}", parts.method);
        }
        crate::stages::ForwardTrace::new(url)
    });
    let answered = traced.as_ref().map(|t| Arc::clone(&t.answered));
    // The table this request runs under, held for its whole life: a
    // reconfigure swaps the table, never the array under a request in flight.
    let table = config.pipelines.table(&config);
    let pipeline = match route_index {
        Some(index) => table.route(index),
        None => table.unrouted(),
    };
    let client_path = parts.uri.path().to_string();
    let advertised = config.alt_svc().is_some().then(|| Arc::clone(&config));
    let mut handle = crate::stages::RequestHandle::new(config, client, crate::stages::SharedBody::new(body), client_path, backend);
    handle.selector = selector;
    handle.backend_name = chosen_name;
    handle.trace = traced;
    let mut ctx = crate::stages::context_for(parts.method, path, parts.headers, handle);
    ctx.peer = peer;
    pipeline.run(&mut ctx).await;
    let Some(mut handle) = ctx.request.take() else {
        return Ok(error_response(StatusCode::INTERNAL_SERVER_ERROR, "pipeline finished without a response"));
    };
    let mut response = match advertised {
        Some(config) => with_alt_svc(&config, handle.take_reply()),
        None => handle.take_reply(),
    };
    // The backend that answered, for the `completed` line (`serve_request`).
    if let Some(upstream) = answered.and_then(|a| a.lock().ok().and_then(|mut slot| slot.take())) {
        response.extensions_mut().insert(crate::stages::AnsweredBy(upstream));
    }
    Ok(response)
}

/// Admit a realtime connection on a route — TypeScript's SSE/upgrade path.
///
/// In order, as there: the route must offer messaging (**404 before any
/// authentication**, so a route without it is indistinguishable from one that
/// does not exist); the route's auth runs (**403** when required and it
/// fails); the connection opens carrying the route's hooks and the VERIFIED
/// principal, which every later subscribe, publish and mesh join is decided
/// against.
#[allow(clippy::too_many_arguments)]
async fn admit(
    parts: &mut http::request::Parts,
    // The path and query as the client sent it, before a route's `strip_prefix`.
    url: &str,
    config: &Arc<ProxyConfig>,
    policy: &gatecast_core::pipeline::PolicySet,
    route: usize,
    chosen: gatecast_core::auth::AuthSelector,
    websocket: bool,
    peer: Option<std::net::SocketAddr>,
) -> Response<ProxyBody> {
    let Some(found) = policy.route(route) else {
        return error_response(StatusCode::NOT_FOUND, "Not found");
    };
    // TypeScript's lines name the SSE request's URL as the client sent it, and
    // the upgrade's as routing left it (a route's `strip_prefix` applied).
    let line_url = |parts: &http::request::Parts| if websocket { parts.uri.path_and_query().map_or("/", |p| p.as_str()).to_string() } else { url.to_string() };
    if !found.messaging {
        gatecast_core::dp_debug!("[server] messaging not enabled for this route {}", line_url(parts));
        return error_response(StatusCode::NOT_FOUND, "Not found");
    }
    let Some(control) = config.control.as_ref() else {
        return error_response(
            StatusCode::NOT_IMPLEMENTED,
            "realtime connections are not served here",
        );
    };
    // The origin check runs where TypeScript's `withOriginCheck` does: after
    // the messaging gate, ahead of authentication, and refused the same way.
    let origin = parts
        .headers
        .get(http::header::ORIGIN)
        .and_then(|v| v.to_str().ok());
    let kind = if websocket { gatecast_core::rejection_log::Kind::Ws } else { gatecast_core::rejection_log::Kind::Sse };
    let refuse = |parts: &http::request::Parts, status: StatusCode, refusal: gatecast_core::rejection_log::Refusal| {
        crate::log::rejected(status, refusal, kind, &parts.method, parts.uri.path(), Some(&found.name));
    };
    let transport = if websocket { "WS" } else { "SSE" };
    if !origin_admitted(config, parts, origin) {
        gatecast_core::dp_debug!("[server] origin rejected kind={} origin={}", if websocket { "ws" } else { "sse" }, origin.unwrap_or("(none)"));
        crate::telemetry::record_refusal(crate::telemetry::Refusal::OriginDenied);
        refuse(parts, StatusCode::FORBIDDEN, gatecast_core::rejection_log::Refusal::new(gatecast_core::rejection_log::Reason::OriginDenied));
        gatecast_core::dp_debug!("[server] {transport} unauthorized {}", line_url(parts));
        return error_response(StatusCode::FORBIDDEN, "Forbidden");
    }

    let mut principal = None;
    if !chosen.is_unauthenticated() {
        let headers: Vec<(String, String)> = parts
            .headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_ascii_lowercase(),
                    value.to_str().unwrap_or("").to_string(),
                )
            })
            .collect();
        let path = parts
            .uri
            .path_and_query()
            .map(|p| p.as_str())
            .unwrap_or("/")
            .to_string();
        let remote = peer.map(|p| p.ip().to_string());
        let connection = crate::auth::Connection {
            surface: &config.surface_name,
            trusted: config.surface_trusted,
            remote_address: remote.as_deref(),
            internal_cidrs: &config.internal_cidrs,
            internal: &config.internal_auth,
            mtls: &config.mtls,
            signed: config.signed.as_ref(),
        };
        match crate::auth::authenticate_at(
            &chosen,
            &connection,
            config.oidc.as_ref(),
            &config.jwks,
            &path,
            &headers,
            crate::auth::now_secs(),
        )
        .await
        {
            crate::auth::Outcome::Authenticated(verified) => {
                crate::telemetry::instruments().http_authorized.add(1, &[]);
                principal = Some(*verified)
            }
            // An optional selector admits anonymously when nothing verifies.
            _ if !chosen.required => {}
            other => {
                crate::telemetry::instruments()
                    .http_unauthorized
                    .add(1, &[]);
                crate::telemetry::record_refusal(crate::telemetry::Refusal::Unauthorized);
                refuse(parts, StatusCode::FORBIDDEN, other.refusal());
                gatecast_core::dp_debug!("[server] {transport} unauthorized {}", line_url(parts));
                return error_response(StatusCode::FORBIDDEN, "Forbidden");
            }
        }
    }
    if !websocket {
        gatecast_core::dp_debug!("[server] SSE authorized {url}");
    }

    // Rate limits and caps on opening a connection (docs/LIMITS.md), after
    // authentication: a `user` key needs the caller. ⇄ TypeScript `admitConnection`.
    let address = config.client_address.of(peer.map(|p| p.ip().to_string()).as_deref(), &parts.headers);
    // The server's caps and the route's own: a slot in each, as ConnectionSlots
    // (given back when the connection's state drops), or none at all.
    let route_caps = config.route_caps.get(&found.name).cloned();
    let (buckets, server_open, route_open) = {
        let headers = &parts.headers;
        let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
        let caller = gatecast_core::rate_limit::Caller {
            address: address.as_deref(),
            user: principal.as_ref().map(|p| p.id.as_str()),
            route: &found.name,
            header: &header,
        };
        let path = parts.uri.path_and_query().map(|p| p.as_str()).unwrap_or("/");
        let buckets = config.limiter.as_ref().map(|l| l.limiter.buckets(gatecast_core::rate_limit::Counted::Connections, path, &caller));
        (buckets, config.connection_caps.open(&caller), route_caps.as_ref().map(|c| c.open(&caller)))
    };
    // Held as slots at once: an early return below gives them back on drop.
    let server_slot = server_open.as_ref().ok().map(|key| crate::control::ConnectionSlot::new(Arc::clone(&config.connection_caps), key.clone()));
    let route_slot = match (&route_caps, &route_open) {
        (Some(caps), Some(Ok(key))) => Some(crate::control::ConnectionSlot::new(Arc::clone(caps), key.clone())),
        _ => None,
    };
    if let (Some(limiter), Some(buckets)) = (config.limiter.as_ref(), buckets) {
        if let Some(limited) = limiter.check(buckets).await {
            crate::telemetry::record_refusal(crate::telemetry::Refusal::RateLimited);
            refuse(parts, StatusCode::TOO_MANY_REQUESTS, gatecast_core::rejection_log::Refusal::new(gatecast_core::rejection_log::Reason::RateLimited));
            let mut response = error_response(StatusCode::TOO_MANY_REQUESTS, "Too many requests");
            response.headers_mut().insert(http::header::RETRY_AFTER, http::HeaderValue::from(limited.retry_after_secs));
            return response;
        }
    }
    if let Some(refusal) = server_open.err().or(route_open.and_then(|r| r.err())) {
        crate::telemetry::record_refusal(crate::telemetry::Refusal::ConnectionCap);
        let status = match refusal {
            gatecast_core::rate_limit::CapRefusal::Total => StatusCode::SERVICE_UNAVAILABLE,
            gatecast_core::rate_limit::CapRefusal::PerKey => StatusCode::TOO_MANY_REQUESTS,
        };
        refuse(parts, status, gatecast_core::rejection_log::Refusal::new(gatecast_core::rejection_log::Reason::ConnectionCap));
        return match refusal {
            gatecast_core::rate_limit::CapRefusal::Total => error_response(StatusCode::SERVICE_UNAVAILABLE, "Service unavailable"),
            gatecast_core::rate_limit::CapRefusal::PerKey => error_response(StatusCode::TOO_MANY_REQUESTS, "Too many requests"),
        };
    }
    let subscription_cap = route_caps
        .as_ref()
        .and_then(|c| c.subscriptions_per_connection)
        .or(config.connection_caps.subscriptions_per_connection);
    let admission = crate::control::Admission {
        slot: server_slot.map(Arc::new),
        route_slot: route_slot.map(Arc::new),
        subscription_cap,
        client_address: address,
        route: found.name.clone(),
        handler: config.handlers.get(route).cloned(),
        principal,
        selector: if chosen.is_unauthenticated() {
            None
        } else {
            Some(chosen)
        },
        callback_base: callback_base(&parts.headers, config),
        path: parts
            .uri
            .path_and_query()
            .map(|p| p.as_str())
            .unwrap_or("/")
            .to_string(),
        backend: found.backend.clone(),
        by_reference: found.by_reference,
        headers: (!config.connection_headers.is_empty()).then(|| {
            config
                .connection_headers
                .iter()
                .filter_map(|name| {
                    parts.headers.get(name.as_str()).map(|v| {
                        (
                            name.clone(),
                            String::from_utf8_lossy(v.as_bytes()).into_owned(),
                        )
                    })
                })
                .collect()
        }),
    };
    let base_url = message_base(&parts.headers, config);
    let sse_origin = parts.headers.get(http::header::ORIGIN).and_then(|v| v.to_str().ok()).map(str::to_string);
    if websocket {
        crate::websocket::accept(
            parts,
            Arc::clone(control),
            config.ws_limits,
            admission,
            base_url,
            config.graphql.get(&found.name).cloned(),
            found.protocols.clone(),
        )
    } else {
        let mut response = open_sse(Arc::clone(control), admission, &base_url, config.sse_keep_alive);
        // A cross-origin EventSource (with credentials) reads the stream only
        // with the route's CORS headers on it. ⇄ TypeScript.
        if let (Some(policy), Some(origin)) = (found.cors.as_ref(), sse_origin) {
            if gatecast_core::cors::origin_allowed(&origin, &policy.origins) || config.handlers.get(route).is_some_and(|h| h.cors_allows(&origin)) {
                for (name, value) in gatecast_core::cors::response_headers(policy, &origin) {
                    if let Ok(value) = http::HeaderValue::from_str(&value) {
                        response.headers_mut().append(name, value);
                    }
                }
            }
        }
        response
    }
}

/// `scheme://host` of the request, as TypeScript builds callback URLs:
/// `X-Forwarded-Proto` (default http, or https when this listener terminates
/// TLS) and the `Host` header.
fn request_base_url(headers: &http::HeaderMap, tls: bool) -> String {
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.split(',').next().unwrap_or("").trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| {
            if tls {
                "https".to_string()
            } else {
                "http".to_string()
            }
        });
    let host = headers
        .get(http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    format!("{proto}://{host}")
}

/// The base a connection's callback URL is built on — TypeScript's
/// `deriveControlUrls` / `baseFor` for the surface hosting `callback`:
///
/// - an explicit `callback_base_url` (the host application: `http://$POD_IP:$PORT`) is
///   used verbatim — unless `callback` lives on a dedicated port, which the
///   override cannot name, so the host is kept and the port replaced;
/// - otherwise a dedicated port gets `scheme://host:port`, and anything else
///   the request's own base.
fn callback_base(headers: &http::HeaderMap, config: &ProxyConfig) -> String {
    let request = request_base_url(headers, config.tls.is_some());
    match (&config.callback_base_url, config.callback_port) {
        (Some(base), None) => base.trim_end_matches('/').to_string(),
        (Some(base), Some(port)) => with_port(base.trim_end_matches('/'), port),
        (None, Some(port)) => {
            let scheme = headers
                .get("x-forwarded-proto")
                .and_then(|v| v.to_str().ok())
                .map(|v| v.split(',').next().unwrap_or("").trim().to_string())
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "http".to_string());
            let host = headers
                .get(http::header::HOST)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("localhost");
            format!("{scheme}://{}:{port}", strip_port(host))
        }
        (None, None) => request,
    }
}

/// Where other instances reach this one (docs/CLUSTER.md): `callback_base_url`,
/// with the callback surface's dedicated port when it has one. `None` without
/// `callback_base_url` — then no other instance can reach this one.
pub fn cluster_base(config: &ProxyConfig) -> Option<String> {
    let base = config.callback_base_url.as_deref()?.trim_end_matches('/');
    Some(match config.callback_port {
        Some(port) => with_port(base, port),
        None => base.to_string(),
    })
}

/// The base a connection's MESSAGE url is built on — `baseFor(messageSurface)`:
/// the dedicated port of the surface hosting `message`, else the request's own.
fn message_base(headers: &http::HeaderMap, config: &ProxyConfig) -> String {
    match config.message_port {
        Some(port) => {
            let scheme = if config.tls.is_some() { "https" } else { "http" };
            let scheme = headers
                .get("x-forwarded-proto")
                .and_then(|v| v.to_str().ok())
                .map(|v| v.split(',').next().unwrap_or("").trim())
                .filter(|v| !v.is_empty())
                .unwrap_or(scheme);
            let host = headers.get(http::header::HOST).and_then(|v| v.to_str().ok()).unwrap_or("localhost");
            format!("{scheme}://{}:{port}", strip_port(host))
        }
        None => request_base_url(headers, config.tls.is_some()),
    }
}

/// `host[:port]` without its port; an IPv6 literal keeps its brackets.
fn strip_port(host: &str) -> &str {
    match host.rfind(':') {
        Some(i)
            if !host[i..].contains(']') && host[i + 1..].chars().all(|c| c.is_ascii_digit()) =>
        {
            &host[..i]
        }
        _ => host,
    }
}

/// `scheme://host[:port][/…]` with its port replaced (and any path dropped,
/// as `URL.origin` does).
fn with_port(base: &str, port: u16) -> String {
    let (scheme, rest) = base.split_once("://").unwrap_or(("http", base));
    let authority = rest.split('/').next().unwrap_or(rest);
    format!("{scheme}://{}:{port}", strip_port(authority))
}

/// Open an SSE connection for an admitted client.
fn open_sse(
    control: Arc<crate::control::ControlPlane>,
    admission: crate::control::Admission,
    base_url: &str,
    keep_alive: Option<std::time::Duration>,
) -> Response<ProxyBody> {
    let id = gatecast_core::messaging::random_connection_id();
    let callback_base = admission.callback_base.clone();
    let rx = control.open_admitted(id.clone(), gatecast_core::connections::Transport::Sse, admission);
    gatecast_core::dp_debug!("[sse] established connectionId={id}");

    // The first event carries everything the client needs to be reachable.
    // Sent before the stream is handed back, so a client that reads one event
    // already holds a usable callback URL.
    let _ = control.deliver_hello(
        &id,
        crate::websocket::connection_details(&control, &id, &callback_base, base_url).as_bytes(),
    );
    control.connected(&id);

    // Framed HERE rather than at the send site: the channel carries the
    // message, and the same published message may also be going to a
    // WebSocket subscriber that needs a WebSocket frame instead. The guard
    // lives as long as the stream: when hyper drops the response (the client
    // disconnected), the connection is closed.
    let guard = crate::control::CloseOnDrop {
        control: Arc::clone(&control),
        id: id.clone(),
    };
    let span = crate::telemetry::connection_span("sse", &id);
    // The connection details go first, as they are; every frame after them
    // may go by reference (docs/BY-REFERENCE.md).
    let (egress, egress_id) = (Arc::clone(&control), id.clone());
    let mut greeted = false;
    let messages = tokio_stream::wrappers::UnboundedReceiverStream::new(rx).map(move |chunk| {
        let chunk = if greeted { egress.egress(&egress_id, chunk) } else { greeted = true; chunk };
        crate::control::sse_frame(&chunk)
    });
    // `: keepalive` comments: EventSource ignores them, and a proxy in front
    // (CloudFront's origin read timeout) sees bytes instead of a silent
    // stream. The stream ends with the messages, never on the timer. ⇄ TypeScript.
    let ticks = keep_alive.filter(|d| !d.is_zero()).map(|every| {
        tokio_stream::wrappers::IntervalStream::new(tokio::time::interval_at(tokio::time::Instant::now() + every, every))
            .map(|_| Bytes::from_static(b": keepalive\n\n"))
    });
    let merged: std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Bytes> + Send + Sync>> = match ticks {
        Some(ticks) => {
            use tokio_stream::StreamExt as _;
            // `None` marks the messages' end; the merge stops there.
            let messages = messages.map(Some).chain(tokio_stream::once(None));
            Box::pin(messages.merge(ticks.map(Some)).take_while(Option::is_some).map(|chunk| chunk.unwrap_or_default()))
        }
        None => Box::pin(messages),
    };
    let stream = merged.map(move |chunk| {
        let _alive = (&guard, &span);
        Ok::<_, hyper::Error>(hyper::body::Frame::data(chunk))
    });

    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("connection", "keep-alive")
        // nginx and friends buffer a streaming response by default, which holds
        // every event until the connection ends — i.e. never.
        .header("x-accel-buffering", "no")
        .body(http_body_util::StreamBody::new(stream).boxed())
        .expect("sse response builds")
}

/// Send one request upstream and return the backend's response — the
/// FORWARD stage, and nothing else.
///
/// ⚠ Everything routing, policy, authentication and hooks decide arrives as
/// arguments: the backend (by value and by NAME, because Alt-Svc discovery is
/// keyed by name), and the verified principal. This function is the last
/// thing before the wire, which is why it is the one that STRIPS and asserts
/// the principal header: no module added later, and no route that skips
/// authentication, can leave a forged header in place. Same rule, same
/// place, as the TypeScript `forward` stage.
///
/// Called from the TCP listener's request path, from the QUIC listener, and
/// — as the native `forward` module — from a TypeScript pipeline through the
/// addon, with the request body arriving over a chunk pipe. One function so
/// the three cannot disagree about what a forwarded request looks like.
/// The request body as the forwarder receives it.
///
/// ⚠ The distinction is what makes a RETRY possible. A buffered body can be
/// sent again; a stream was consumed by the attempt that failed, so by the
/// time it fails the bytes are gone. Buffering a body just to enable a retry
/// would trade a rare recovery for memory on every request — the same
/// decision as the TypeScript forwarder, which retries only its buffered path.
pub enum UpstreamRequestBody {
    Buffered(Bytes),
    Streamed(UpstreamBody),
}

/// Retries the forwarder has made, process-wide — the Rust side's counter,
/// exposed to the host through the addon so it can join the host's metrics.
pub static FORWARD_RETRIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Forward to a backend, measured: `proxy.backend.in_flight` and
/// `proxy.backend.request.duration` (`backend`, `engine`), inside a CLIENT
/// span `proxy.forwardRequest` whose `traceparent` the backend receives —
/// TypeScript's forward stage.
pub async fn forward_upstream(
    mut parts: http::request::Parts,
    body: UpstreamRequestBody,
    backend: &Backend,
    chosen_name: Option<&str>,
    principal: Option<&crate::module::Principal>,
    config: &ProxyConfig,
    client: &HttpClient,
) -> Response<ProxyBody> {
    use opentelemetry::trace::{FutureExt, SpanKind, TraceContextExt, Tracer};
    use opentelemetry::KeyValue;
    let name = chosen_name.unwrap_or("default").to_string();
    let attrs = [
        KeyValue::new("backend", name.clone()),
        KeyValue::new("engine", crate::telemetry::ENGINE),
    ];
    let instruments = crate::telemetry::instruments();
    instruments.backend_in_flight.add(1, &attrs);
    let tracer = crate::telemetry::tracer();
    let url = format!(
        "{}://{}{}",
        backend.scheme,
        backend.authority,
        parts
            .uri
            .path_and_query()
            .map(|p| p.as_str())
            .unwrap_or("/")
    );
    let span = tracer
        .span_builder("proxy.forwardRequest")
        .with_kind(SpanKind::Client)
        .with_attributes([
            KeyValue::new("http.method", parts.method.to_string()),
            KeyValue::new("http.url", url),
        ])
        .start(&tracer);
    let cx = opentelemetry::Context::current().with_span(span);
    // Injected INSIDE the client span, so the backend sees it as the parent.
    if let Some((traceparent, tracestate)) = crate::telemetry::inject(&cx) {
        if let Ok(v) = HeaderValue::from_str(&traceparent) {
            parts.headers.insert("traceparent", v);
        }
        if let Some(Ok(v)) = tracestate.map(|t| HeaderValue::from_str(&t)) {
            parts.headers.insert("tracestate", v);
        }
    }
    let started = std::time::Instant::now();
    let response =
        forward_upstream_inner(parts, body, backend, chosen_name, principal, config, client)
            .with_context(cx.clone())
            .await;
    instruments
        .backend_request_duration
        .record(crate::telemetry::ms_since(started), &attrs);
    instruments.backend_in_flight.add(-1, &attrs);
    let span = cx.span();
    span.set_attribute(KeyValue::new(
        "http.status_code",
        i64::from(response.status().as_u16()),
    ));
    span.end();
    response
}

async fn forward_upstream_inner(
    mut parts: http::request::Parts,
    body: UpstreamRequestBody,
    backend: &Backend,
    chosen_name: Option<&str>,
    principal: Option<&crate::module::Principal>,
    config: &ProxyConfig,
    client: &HttpClient,
) -> Response<ProxyBody> {
    use opentelemetry::KeyValue;
    // The metric attribute only: discovery and HTTP/3 stay keyed on a NAMED backend.
    let backend_name = chosen_name.unwrap_or("default");
    let instruments = crate::telemetry::instruments();
    let backend_attr = || KeyValue::new("backend", backend_name.to_string());
    let target = match backend.rewrite(&parts.uri) {
        Ok(uri) => uri,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "bad request URI"),
    };
    parts.uri = target;

    // The inbound Host names the proxy, not the backend. Removing it lets hyper
    // derive the right one from the rewritten URI; leaving it in place sends the
    // backend a Host it may route on and get wrong.
    parts.headers.remove(http::header::HOST);

    // The session cookie is a credential for THIS proxy; the backend never
    // sees it (HTTP/2 may split `Cookie` across several fields).
    if let Some(name) = config.session_cookie.as_deref() {
        let joined: Vec<String> = parts
            .headers
            .get_all(http::header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok().map(str::to_string))
            .collect();
        if !joined.is_empty() {
            parts.headers.remove(http::header::COOKIE);
            if let Some(kept) = gatecast_core::session::strip_cookie(&joined.join("; "), name) {
                if let Ok(value) = HeaderValue::from_str(&kept) {
                    parts.headers.insert(http::header::COOKIE, value);
                }
            }
        }
    }

    // ⚠ STRIPPED UNCONDITIONALLY, then set only for a verified caller. The
    // backend trusts this header, so a client able to send its own would be
    // choosing its own identity. Removing it on every request — including on
    // routes that do no authentication at all — is the only version of this
    // that cannot be broken by adding a route later.
    if let Ok(name) = http::HeaderName::from_bytes(config.principal_header.as_bytes()) {
        parts.headers.remove(&name);
        if let Some(principal) = principal {
            // `from_str` refuses CR/LF, which is the injection guard.
            if let Ok(value) = HeaderValue::from_str(&principal.id) {
                parts.headers.insert(name, value);
            }
        }
    }
    if let Some(claims_name) = config.claims_header.as_deref() {
        if let Ok(name) = http::HeaderName::from_bytes(claims_name.as_bytes()) {
            parts.headers.remove(&name);
            if let Some(principal) = principal {
                if let Ok(value) = HeaderValue::from_str(&principal.claims) {
                    parts.headers.insert(name, value);
                }
            }
        }
    }

    // The two hops negotiate independently. Carrying the inbound version through
    // means an HTTP/2 request arrives at an HTTP/1.1 client and fails with
    // `UserUnsupportedVersion` — the proxy accepts h2 and then cannot forward
    // it, which only shows up with an h2 client in front. Terminating the
    // inbound protocol and speaking HTTP/1.1 upstream is what nginx and Envoy do
    // by default, and it is why a reverse proxy can serve h2 (or h3) to browsers
    // over a backend that has never heard of either.
    parts.version = http::Version::HTTP_11;

    // ── HTTP/3 upstream, when this backend was DISCOVERED to speak it ──
    //
    // ⚠ Guarded per REQUEST, not per backend. The client is unary — a whole
    // body in, a whole body out — so an SSE response over it never arrives and
    // the endpoint stops working rather than degrading. Discovery is per
    // backend, so without this a backend that earned the upgrade with its REST
    // endpoints would have its streaming ones broken by it.
    //
    // ⚠ Decided BEFORE `upstream` is built, so the buffered body can serve
    // either path. Buffering after the TCP request exists would mean the body
    // was already moved and a fallback had nothing left to send.
    let h3_target = match (
        config.http3.as_ref(),
        config.upstream_alt_svc.as_ref(),
        chosen_name,
    ) {
        (Some(_), Some(known), Some(name)) => {
            let now_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let authority = known
                .lock()
                .ok()
                .and_then(|mut k| k.h3_for(name, now_secs).map(str::to_string));
            match authority {
                Some(authority) => {
                    match gatecast_core::h3eligible::ineligible(&parts.method, &parts.headers, false) {
                        Some(reason) => {
                            gatecast_core::dp_debug!("[proxy] not upgrading {name} to HTTP/3: {reason}");
                            instruments.upstream_http3_skipped.add(
                                1,
                                &[backend_attr(), KeyValue::new("reason", reason.to_string())],
                            );
                            None
                        }
                        // `:443` means "me, on 443" — RFC 7838 lets the
                        // alt-authority omit the host, so it is completed with
                        // the backend's own.
                        None => Some((
                            name.to_string(),
                            if authority.starts_with(':') {
                                format!("{}{}", backend.authority, authority)
                            } else {
                                authority
                            },
                        )),
                    }
                }
                None => None,
            }
        }
        _ => None,
    };

    #[cfg(not(feature = "http3"))]
    let _ = h3_target;
    #[cfg(feature = "http3")]
    if let Some((name, target)) = h3_target {
        let client3 = config.http3.as_ref().expect("checked above");
        // Bounded: the same limit the eligibility check enforces, applied again
        // because a caller may omit `Content-Length` entirely.
        let collected = match body {
            UpstreamRequestBody::Buffered(bytes) => Ok(bytes),
            UpstreamRequestBody::Streamed(stream) => collect_bounded(stream).await,
        };
        match collected {
            Err(response) => return response,
            Ok(bytes) => {
                let url = format!(
                    "https://{}{}",
                    backend.authority,
                    parts
                        .uri
                        .path_and_query()
                        .map(|pq| pq.as_str())
                        .unwrap_or("/"),
                );
                let mut builder = http::Request::builder()
                    .method(parts.method.clone())
                    .uri(&url);
                if let Some(map) = builder.headers_mut() {
                    *map = parts.headers.clone();
                }

                if let Ok(request) = builder.body(()) {
                    match client3.request(&target, request, bytes.clone()).await {
                        Ok((response, response_body)) => {
                            instruments
                                .upstream_http3_requests
                                .add(1, &[backend_attr()]);
                            let (rparts, ()) = response.into_parts();
                            return Response::from_parts(
                                rparts,
                                Full::new(response_body)
                                    .map_err(|never| match never {})
                                    .boxed(),
                            );
                        }
                        Err(err) => {
                            // ⚠ FALL BACK rather than fail. A QUIC path that
                            // breaks must not take the request with it while a
                            // working TCP path sits right there. The
                            // advertisement is dropped so the next request does
                            // not pay the same failure again.
                            gatecast_core::dp_debug!("[proxy] http3 to {name} failed, falling back to HTTP/1.1: {err}");
                            instruments
                                .upstream_http3_failures
                                .add(1, &[backend_attr()]);
                            if let Some(known) = config.upstream_alt_svc.as_ref() {
                                if let Ok(mut k) = known.lock() {
                                    k.opt_out(&name);
                                }
                            }
                        }
                    }
                }

                // Either the request could not be built or HTTP/3 failed: send
                // the SAME bytes over TCP.
                let upstream = Request::from_parts(parts, Full::new(bytes));
                // ⚠ A one-off client, because the pooled one is typed for
                // STREAMING bodies and this path has a buffered one. Building
                // it here costs a fresh connection, which is acceptable
                // precisely because the path is rare by construction: a backend
                // is opted out of HTTP/3 after a single failure, so this runs
                // at most once per backend per process.
                let buffered_client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new())
                    .build(upstream_connector(
                        config.upstream_roots.clone(),
                        config.upstream_client_cert.clone(),
                    ));
                let answer = match within_backend_timeout(config.backend_timeout, buffered_client.request(upstream)).await {
                    Ok(answer) => answer,
                    Err(timed_out) => return timeout_response(timed_out),
                };
                return match answer {
                    Ok(response) => {
                        // `Alt-Svc` is added where the route's array delivers
                        // (`with_alt_svc`), as for every other answer.
                        let (rparts, rbody) = response.into_parts();
                        Response::from_parts(rparts, rbody.boxed())
                    }
                    Err(err) => failure_response(&err),
                };
            }
        }
    }

    let response = match body {
        UpstreamRequestBody::Streamed(stream) => {
            match within_backend_timeout(config.backend_timeout, client.request(Request::from_parts(parts, stream))).await {
                Ok(Ok(response)) => response,
                Ok(Err(err)) => return failure_response(&err),
                Err(timed_out) => return timeout_response(timed_out),
            }
        }
        UpstreamRequestBody::Buffered(bytes) => {
            // ⚠ Only the BUFFERED path retries — see `UpstreamRequestBody`.
            let mut attempt = 1u32;
            loop {
                let request = Request::from_parts(
                    parts.clone(),
                    Full::new(bytes.clone())
                        .map_err(|never| match never {})
                        .boxed(),
                );
                match within_backend_timeout(config.backend_timeout, client.request(request)).await {
                    // ⚠ Not retried: the backend may have acted on it.
                    Err(timed_out) => return timeout_response(timed_out),
                    Ok(Ok(response)) => break response,
                    Ok(Err(err)) => {
                        let failure = classify_upstream_error(&err);
                        let decision = gatecast_core::retry::should_retry(
                            parts.method.as_str(),
                            failure.class,
                            failure.retryable,
                            attempt,
                            gatecast_core::retry::MAX_ATTEMPTS,
                        );
                        if !decision.retry {
                            instruments.forward_retries_skipped.add(
                                1,
                                &[
                                    backend_attr(),
                                    KeyValue::new(
                                        "reason",
                                        decision.reason.clone().unwrap_or_else(|| "unknown".into()),
                                    ),
                                ],
                            );
                            return failure_response(&err);
                        }
                        FORWARD_RETRIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        instruments.forward_retries.add(1, &[backend_attr()]);
                        gatecast_core::dp_debug!(
                            "[proxy] retrying {} {} to {backend_name}",
                            parts.method,
                            parts.uri.path_and_query().map_or("/", |p| p.as_str())
                        );
                        attempt += 1;
                    }
                }
            }
        }
    };

    let (parts, body) = response.into_parts();

    // ⚠ Learn whether this BACKEND speaks HTTP/3, BEFORE we overwrite the
    // header with our own advertisement below. Reading it afterwards would
    // record what WE advertise to clients as though the backend had said it —
    // every backend would appear to speak HTTP/3 the moment we did.
    if let (Some(known), Some(name)) = (config.upstream_alt_svc.as_ref(), chosen_name) {
        let header = parts
            .headers
            .get("alt-svc")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        if let Ok(mut known) = known.lock() {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            if known.record(name, header.as_deref(), now) {
                gatecast_core::dp_debug!("[proxy] backend {name} advertises HTTP/3 ({})", known.h3_for(name, now).unwrap_or("undefined"));
                instruments
                    .upstream_alt_svc_discovered
                    .add(1, &[backend_attr()]);
            }
        }
    }

    // `Alt-Svc` is added where the route's array delivers (`with_alt_svc`):
    // this backend's own `Alt-Svc` stays, as TypeScript's `writeHead` keeps it.

    // STREAMED, not collected. Awaiting the whole body here would hold every
    // frame until the upstream finished — which for an SSE stream is never, so
    // the client would sit on an open connection receiving nothing. It also
    // meant a large download was buffered entirely in the proxy's memory.
    Response::from_parts(parts, body.boxed())
}

/// A versioned bundle URL's cache: a year, never revalidated (TypeScript's `BUNDLE_IMMUTABLE_CACHE`).
const BUNDLE_IMMUTABLE_CACHE: &str = "public, max-age=31536000, immutable";
/// `client.js`'s redirect, and the unversioned worker and types: five minutes.
const BUNDLE_SHORT_CACHE: &str = "public, max-age=300";

/// The origin check for a realtime connection or an SSE client's message: the
/// allowlist, or the request's own origin (a page this gateway served, such as
/// the shared connection's frame and worker). ⇄ TypeScript `withOriginCheck`.
fn origin_admitted(config: &ProxyConfig, parts: &http::request::Parts, origin: Option<&str>) -> bool {
    if config.origin_policy.allows(origin) {
        return true;
    }
    let host = parts
        .headers
        .get(http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| parts.uri.authority().map(|a| a.as_str()));
    let scheme = if config.tls.is_some() {
        "https".to_string()
    } else {
        parts
            .headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(',').next())
            .map(|v| v.trim().to_ascii_lowercase())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "http".to_string())
    };
    gatecast_core::origins::same_origin(origin, host, &scheme)
}

/// One browser bundle by its path ([`gatecast_core::surfaces::bundle_path`]).
/// The frame page (docs/SHARED-CONNECTION.md, case 2): only with an origin
/// allowlist that does not admit everyone, only to a page naming an allowed
/// origin, `frame-ancestors` naming exactly the allowlist. ⇄ TypeScript.
fn serve_frame(control: &crate::control::ControlPlane, config: &ProxyConfig, path: &str) -> Response<ProxyBody> {
    let csp = gatecast_core::surfaces::frame_csp(config.origin_policy.rules());
    let origin = gatecast_core::surfaces::frame_origin(path).unwrap_or_default();
    let (Some(csp), Some(worker)) = (csp, control.bundle_hash("worker")) else {
        return error_response(StatusCode::NOT_FOUND, "Not found");
    };
    if origin.is_empty() || !config.origin_policy.allows(Some(&origin)) {
        return error_response(StatusCode::NOT_FOUND, "Not found");
    }
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/html; charset=utf-8")
        .header("content-security-policy", csp)
        .header("cache-control", BUNDLE_SHORT_CACHE)
        .header("referrer-policy", "no-referrer")
        .body(Full::new(Bytes::from(gatecast_core::surfaces::frame_html(&format!("worker.{worker}.js")))).map_err(|never| match never {}).boxed())
        .expect("frame response builds")
}

fn serve_bundle(control: &crate::control::ControlPlane, bundle: &gatecast_core::surfaces::BundlePath) -> Response<ProxyBody> {
    let file = if bundle.yjs { "yjs" } else if bundle.types { "types" } else { bundle.endpoint };
    let body = if bundle.yjs {
        control.yjs_bundle()
    } else if bundle.types {
        control.client_types()
    } else {
        control.browser_bundle(bundle.endpoint)
    };
    let (Some(body), Some(current)) = (body, control.bundle_hash(file)) else {
        return error_response(StatusCode::NOT_FOUND, "Not found");
    };
    // `client.js` and `yjs.js` redirect to their versioned URLs.
    if bundle.endpoint == "client" && !bundle.types && bundle.hash.is_none() {
        return Response::builder()
            .status(StatusCode::FOUND)
            .header("location", format!("{}.{current}.js", if bundle.yjs { "yjs" } else { "client" }))
            .header("cache-control", BUNDLE_SHORT_CACHE)
            .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
            .expect("redirect builds");
    }
    let cache = match bundle.hash.as_deref() {
        None => BUNDLE_SHORT_CACHE,
        Some(hash) if hash == current => BUNDLE_IMMUTABLE_CACHE,
        Some(_) => "no-cache",
    };
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", if bundle.types { "application/typescript; charset=utf-8" } else { "application/javascript" })
        .header("cache-control", cache)
        .header("etag", format!("\"{current}\""));
    // Where the script's types are, for tools that follow it.
    if bundle.endpoint == "client" && !bundle.types && !bundle.yjs {
        if let Some(types) = control.bundle_hash("types") {
            response = response.header("x-typescript-types", format!("./client.{types}.d.ts"));
        }
    }
    response.body(Full::new(body).map_err(|never| match never {}).boxed()).expect("bundle response builds")
}

/// `<prefix>/ready`: GET or HEAD; 200 `{"status":"ready"}`, or 503 with why. ⇄ TypeScript.
async fn serve_ready(method: &http::Method, config: &ProxyConfig, client: &HttpClient) -> Response<ProxyBody> {
    if method != http::Method::GET && method != http::Method::HEAD {
        return error_response(StatusCode::METHOD_NOT_ALLOWED, "Method not allowed");
    }
    let (status, body) = match config.ready.probe(client).await {
        Ok(()) => (StatusCode::OK, r#"{"status":"ready"}"#.to_string()),
        Err(crate::ready::NotReady::Draining) => (StatusCode::SERVICE_UNAVAILABLE, r#"{"status":"draining","reason":"draining"}"#.to_string()),
        Err(why) => (StatusCode::SERVICE_UNAVAILABLE, format!(r#"{{"status":"unready","reason":"{}"}}"#, why.as_str())),
    };
    let body = if method == http::Method::HEAD { Bytes::new() } else { Bytes::from(body) };
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("cache-control", "no-store")
        .body(Full::new(body).map_err(|never| match never {}).boxed())
        .expect("ready response builds")
}

/// Serve one control endpoint.
///
/// Kept out of `forward` because it is a different shape of work: `forward`
/// proxies, this one terminates. Sharing the function would mean every proxied
/// request carried the branches for endpoints it can never be.
#[allow(clippy::too_many_arguments)]
async fn serve_control(
    endpoint: &str,
    parts: &mut http::request::Parts,
    control_prefix: &str,
    surface_name: &str,
    body: UpstreamBody,
    internal: bool,
    config: &ProxyConfig,
    peer: Option<SocketAddr>,
) -> Result<Response<ProxyBody>, hyper::Error> {
    // The caller checked it exists; derived rather than passed twice.
    let control = Arc::clone(
        config
            .control
            .as_ref()
            .expect("a control endpoint implies a control plane"),
    );
    use crate::control::Delivery;
    use gatecast_core::messaging::{parse_control_path, ControlPath};

    // Derived here rather than passed in: two sources for one value is how they
    // come to disagree.
    let mut path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();

    // ── a pod-addressed URL, `{prefix}/i/{tag}/…` (docs/CLUSTER.md) ────
    //
    // The surface was matched on the endpoint the URL names, so it hosts it.
    if let Some(routed) = gatecast_core::cluster::parse_routed_path(&path, control_prefix) {
        let cluster = control.cluster().cloned();
        // Our own tag is served with the cluster off too; any other is then unknown.
        let own = gatecast_core::cluster::instance_tag(control.instance_id());
        let hopped = parts.headers.contains_key(gatecast_core::cluster::HOP_HEADER);
        let base = match &cluster {
            Some(c) if routed.tag != own && !hopped => c.base_of(&routed.tag).await,
            _ => None,
        };
        match gatecast_core::cluster::route_decision(&path, control_prefix, &own, hopped, &[endpoint], |_| base.clone()) {
            gatecast_core::cluster::RouteDecision::None => {}
            gatecast_core::cluster::RouteDecision::Local { path: local } => {
                if let Ok(uri) = local.parse::<http::Uri>() {
                    parts.uri = uri;
                }
                path = local;
            }
            gatecast_core::cluster::RouteDecision::Forward { url } => {
                let cluster = cluster.expect("a forward implies a cluster");
                return Ok(cluster.forward(parts, body, &url).await);
            }
            gatecast_core::cluster::RouteDecision::Loop => {
                return Ok(error_response(StatusCode::LOOP_DETECTED, "Loop detected"));
            }
            gatecast_core::cluster::RouteDecision::Unknown => {
                return Ok(error_response(StatusCode::NOT_FOUND, "Unknown instance"));
            }
        }
    }
    let path = path.as_str();

    match endpoint {
        // ── the browser bundles ───────────────────────────────────────
        //
        // ⚠ These used to OPEN connections — the same URL TypeScript serves its
        // browser client from. Connections now open on a messaging ROUTE, as in
        // TypeScript (see `admit`); here the bundles are served when the
        // control plane was given them, and nothing is otherwise.
        // Versioned (`client.<hash>.js`): cached a year, immutable. A hash
        // this process does not have (a page from another build, mid-rollout)
        // gets this build's bytes, never cached. `client.js` redirects to the
        // versioned URL, cached five minutes; `worker.js` and `client.d.ts` are
        // served as they are, five minutes. ⇄ TypeScript's control dispatcher.
        "client" | "worker" => Ok(match gatecast_core::surfaces::bundle_path(path, control_prefix) {
            Some(bundle) if bundle.frame => serve_frame(&control, config, path),
            Some(bundle) => serve_bundle(&control, &bundle),
            None => error_response(StatusCode::NOT_FOUND, "Not found"),
        }),

        // ── an SSE client's own actions ───────────────────────────────
        //
        // SSE is one-directional, so a client sends its subscribe / publish /
        // signal / auth actions here — the same handling as a WebSocket frame
        // (`handle_frame`), keyed by the connection id in the path. As in
        // TypeScript the reply is both returned (200) and pushed to the
        // connection. Anything that is not a pub-sub action would be forwarded
        // to the backend there; that is not implemented here (PARITY-MESSAGING.md).
        "message" => {
            // A frame kept by reference, fetched once (docs/BY-REFERENCE.md).
            if parts.method == http::Method::GET && parts.uri.query().is_some() {
                let Some(ControlPath::Message { connection_id }) = parse_control_path(path, control_prefix) else {
                    return Ok(error_response(StatusCode::BAD_REQUEST, "malformed message path"));
                };
                return Ok(serve_ref_get(&control, &connection_id, parts, config, peer).await);
            }
            if parts.method != http::Method::POST {
                return Ok(error_response(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "Method not allowed",
                ));
            }
            let Some(ControlPath::Message { connection_id }) =
                parse_control_path(path, control_prefix)
            else {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    "malformed message path",
                ));
            };
            gatecast_core::dp_debug!("[server] message connectionId={connection_id} surface={surface_name}");
            // A leader's topic state as raw bytes (docs/LEADERSHIP.md):
            // capped at the topic's `maxBytes`, not the control-body limit.
            if let Some(upload) = state_upload(&parts.headers) {
                return Ok(serve_state_upload(&control, &connection_id, parts, body, upload, config, peer).await);
            }
            let bytes = match collect_bounded(body).await {
                Ok(bytes) => bytes,
                Err(response) => return Ok(response),
            };
            Ok(serve_message(&control, &connection_id, parts, bytes, config, peer).await)
        }

        // ── a backend pushing to one connection ───────────────────────
        "callback" => {
            let Some(ControlPath::Callback {
                connection_id,
                signature,
            }) = parse_control_path(path, control_prefix)
            else {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    "malformed callback path",
                ));
            };
            // Another instance answering this one's `replay.request`
            // (docs/REPLAY.md): read only while it is waited on.
            if control.cluster().is_some_and(|c| c.connection_id() == connection_id)
                && parts.headers.contains_key(gatecast_core::peer::REPLAY_REQUEST_HEADER)
            {
                return Ok(serve_replay_answer(&control, &connection_id, &signature, parts, body).await);
            }
            // Another instance answering this one's `state.request`
            // (docs/LEADERSHIP.md): raw bytes, read up to the topic's `maxBytes`.
            if control.cluster().is_some_and(|c| c.connection_id() == connection_id)
                && parts.headers.contains_key(gatecast_core::leadership::TRANSFER_REQUEST_HEADER)
            {
                return Ok(serve_transfer_answer(&control, &connection_id, &signature, parts, body).await);
            }
            let bytes = match collect_bounded(body).await {
                Ok(bytes) => bytes,
                Err(response) => return Ok(response),
            };
            // A directed transport delivering a cluster message to this
            // instance's own subscription (docs/CLUSTER.md).
            if control.cluster().is_some_and(|c| c.connection_id() == connection_id) {
                return Ok(match control.cluster_callback(&signature, &bytes) {
                    Delivery::BadSignature => error_response(StatusCode::FORBIDDEN, "Invalid signature"),
                    Delivery::InvalidJson => error_response(StatusCode::BAD_REQUEST, "Invalid JSON"),
                    _ => accepted(r#"{"ok":true}"#),
                });
            }
            crate::telemetry::instruments()
                .callbacks_received
                .add(1, &[]);
            gatecast_core::dp_debug!("[server] callback connectionId={connection_id} surface={surface_name}");
            Ok(serve_callback(&control, &connection_id, &signature, parts, bytes, peer).await)
        }

        // ── fan-out ───────────────────────────────────────────────────
        "publish" => {
            let Some(topic) = publish_topic(path, control_prefix) else {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    "malformed publish path",
                ));
            };
            let bytes = match collect_bounded(body).await {
                Ok(bytes) => bytes,
                Err(response) => return Ok(response),
            };
            // The transport may decode it first (SNS: an envelope, a
            // handshake, a signature that stands in for provenance).
            let (topic, bytes, internal, decoded) = match control.decode_publish(&bytes, &parts.headers, &topic).await {
                crate::pubsub::Decoded::NotDecoded => (topic, bytes, internal, false),
                crate::pubsub::Decoded::Handled => {
                    return Ok(json_response(StatusCode::OK, r#"{"ok":true}"#));
                }
                crate::pubsub::Decoded::Refused(why) => return Ok(error_response(StatusCode::BAD_REQUEST, &why)),
                crate::pubsub::Decoded::Message { topic, body, verified } => (topic, Bytes::from(body), internal || verified, true),
            };
            // gatecast's own topics (docs/CLUSTER.md). A transport that
            // delivers through this endpoint (SNS) carries cluster messages,
            // decoded; nobody publishes to a reserved topic directly.
            if gatecast_core::cluster::is_reserved_topic(&topic) {
                if decoded && topic == gatecast_core::cluster::CLUSTER_TOPIC {
                    if let (Some(cluster), Some(message)) = (
                        control.cluster(),
                        std::str::from_utf8(&bytes).ok().and_then(gatecast_core::json::parse),
                    ) {
                        cluster.receive(&message);
                    }
                    return Ok(accepted(r#"{"ok":true,"recipients":0}"#));
                }
                return Ok(error_response(StatusCode::FORBIDDEN, "Forbidden"));
            }
            // `internal` was decided from the peer address and the surface's
            // declared trust — never from a header. A publish with no live
            // connection and no provenance is still refused.
            Ok(
                match control
                    .publish_endpoint(&topic, internal, &bytes, &parts.headers, path)
                    .await
                {
                    Delivery::Delivered(n) => {
                        accepted(&format!(r#"{{"ok":true,"recipients":{n}}}"#))
                    }
                    // As TypeScript's publish endpoint: a body that is not JSON is 400.
                    Delivery::InvalidJson => {
                        error_response(StatusCode::BAD_REQUEST, "Invalid JSON")
                    }
                    _ => error_response(
                        StatusCode::FORBIDDEN,
                        "publish requires a live connection or an internal caller",
                    ),
                },
            )
        }

        // ── runtime reconfiguration ───────────────────────────────────
        //
        // ⚠ Served ONLY where a listener lists the `config` endpoint, which
        // no default does: whoever can reach it changes how every request is
        // served, so the gate is the network (and the surface's own auth).
        "config" => Ok(serve_config(parts, path, control_prefix, body, config).await),

        other => Ok(error_response(
            StatusCode::NOT_IMPLEMENTED,
            &format!("control endpoint {other} is not implemented in the Rust pipeline"),
        )),
    }
}

/// A backend pushing to one connection — TypeScript's `handleCallback`:
/// `on_request`, the signature (403), `on_message` (which may name another
/// connection), the connection (404), signal eligibility (202
/// `delivered:false`), `on_response`, then the push — a JSON body as-is,
/// anything else wrapped as `{contentType, data}` (`format_for_push`).
async fn serve_callback(
    control: &Arc<crate::control::ControlPlane>,
    id: &str,
    signature: &str,
    parts: &http::request::Parts,
    body: Bytes,
    peer: Option<SocketAddr>,
) -> Response<ProxyBody> {
    let json = |status: StatusCode, text: &str| {
        Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(
                Full::new(Bytes::from(text.to_string()))
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .expect("callback reply builds")
    };
    let path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();
    let route = control.message_route(id);
    let handler = route.as_ref().and_then(|r| r.handler.clone());
    let backend = route
        .as_ref()
        .and_then(|r| r.backend.clone())
        .unwrap_or_else(|| "default".into());

    let mut headers = parts.headers.clone();
    if let Some(handler) = &handler {
        let mut ctx =
            crate::module::Context::new(parts.method.clone(), path.clone(), headers.clone());
        ctx.backend = Some(backend.clone());
        ctx.peer = peer;
        match handler.on_request(&mut ctx).await {
            crate::module::Flow::Respond {
                status,
                headers,
                body,
            } => {
                let mut response = Response::builder().status(status);
                for (name, value) in &headers {
                    response = response.header(name, value);
                }
                return response
                    .body(Full::new(body).map_err(|never| match never {}).boxed())
                    .expect("hook response builds");
            }
            crate::module::Flow::Reject { status, reason } => {
                gatecast_core::dp_error!("gatecast-proxy: route rejected callback for {id}: {reason}");
                return error_response(status, "Forbidden");
            }
            crate::module::Flow::Next => headers = ctx.headers,
        }
    }

    // The security gate, on the id the URL was signed for.
    if !control.verify_callback(id, signature) {
        return error_response(StatusCode::FORBIDDEN, "Invalid signature");
    }

    let header_list: Vec<(String, String)> = headers
        .iter()
        .map(|(n, v)| {
            (
                n.as_str().to_string(),
                String::from_utf8_lossy(v.as_bytes()).into_owned(),
            )
        })
        .collect();
    let (outbound, remapped) = crate::websocket::on_message(control, id, body, header_list).await;
    let signed_for = id;
    let id = remapped.unwrap_or_else(|| id.to_string());
    let Some(target) = control.message_route(&id) else {
        return error_response(StatusCode::NOT_FOUND, "Connection not found");
    };
    gatecast_core::dp_debug!("[server] callback received connectionId={signed_for} resolvedId={id}");
    if !control.callback_deliverable(&id, &outbound.body) {
        return json(StatusCode::ACCEPTED, r#"{"ok":true,"delivered":false}"#);
    }
    // …and one it may receive is gatecast's own frame, pushed as the
    // transport's other paths push a signal: marked, and not content for
    // `on_response` (TypeScript's `handleCallback`).
    if let Some(signal) = std::str::from_utf8(&outbound.body).ok().and_then(gatecast_core::frames::signal_frame) {
        control.push(&id, signal.as_bytes());
        return json(StatusCode::ACCEPTED, r#"{"ok":true}"#);
    }

    // `on_response` over the message as if it were the reply, as TypeScript does.
    let mut reply_headers = http::HeaderMap::new();
    for (k, v) in &outbound.headers {
        if let (Ok(name), Ok(value)) = (
            http::HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            reply_headers.append(name, value);
        }
    }
    let mut message = outbound.body;
    if let Some(handler) = target.handler.as_ref() {
        let mut ctx =
            crate::module::Context::new(parts.method.clone(), path.clone(), headers.clone());
        ctx.backend = Some(backend);
        ctx.response = Some(crate::module::ResponseParts {
            status: StatusCode::OK,
            headers: reply_headers.clone(),
            body: Some(message.clone()),
            trailers: None,
        });
        match handler.on_response(&mut ctx).await {
            crate::module::Flow::Respond { headers, body, .. } => {
                reply_headers = headers;
                message = body;
            }
            _ => {
                if let Some(response) = ctx.response {
                    reply_headers = response.headers;
                    message = response.body.unwrap_or_default();
                }
            }
        }
    }
    let content_type = reply_headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok());
    control.push(
        &id,
        gatecast_core::rpc::format_for_push(content_type, &message).as_bytes(),
    );
    json(StatusCode::ACCEPTED, r#"{"ok":true}"#)
}

/// `GET` → `{overrides, runtime: {http3Backends}}`; `POST` a
/// `gatecast_core::reconfigure` request → `{applied, overrides}` (400 with
/// `{error}` when refused) — TypeScript's `config` endpoint.
async fn serve_config(
    parts: &http::request::Parts,
    path: &str,
    control_prefix: &str,
    body: UpstreamBody,
    config: &ProxyConfig,
) -> Response<ProxyBody> {
    use gatecast_core::json::Value;
    let json = |status: StatusCode, value: Value| {
        Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(
                Full::new(Bytes::from(value.to_string()))
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .expect("config reply builds")
    };
    let error = |status: StatusCode, message: String| {
        let mut o = gatecast_core::json::Map::new();
        o.insert("error".to_string(), Value::String(message));
        json(status, Value::Object(o))
    };
    // Exact, as TypeScript's `url === prefix + '/config'`.
    if path != format!("{control_prefix}/config") {
        return error_response(StatusCode::NOT_FOUND, "Not found");
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if parts.method == http::Method::GET {
        let live = config
            .upstream_alt_svc
            .as_ref()
            .and_then(|k| k.lock().ok().map(|mut k| k.live_backends(now)))
            .unwrap_or_default();
        let overrides = config.overrides.lock().expect("overrides lock").snapshot();
        let mut runtime = gatecast_core::json::Map::new();
        runtime.insert(
            "http3Backends".to_string(),
            Value::Array(live.into_iter().map(Value::String).collect()),
        );
        let mut o = gatecast_core::json::Map::new();
        o.insert("overrides".to_string(), overrides);
        o.insert("runtime".to_string(), Value::Object(runtime));
        return json(StatusCode::OK, Value::Object(o));
    }
    if parts.method != http::Method::POST {
        return error_response(StatusCode::METHOD_NOT_ALLOWED, "Method not allowed");
    }
    let bytes = match collect_bounded(body).await {
        Ok(bytes) => bytes,
        Err(response) => return response,
    };
    let text = String::from_utf8_lossy(&bytes);
    let Some(request) = gatecast_core::json::parse(if text.trim().is_empty() { "{}" } else { &text })
    else {
        return error(StatusCode::BAD_REQUEST, "body is not JSON".into());
    };
    let known: Vec<String> = config.backends.keys().cloned().collect();
    let outcome = {
        let mut overrides = config.overrides.lock().expect("overrides lock");
        gatecast_core::reconfigure::reconfigure(&request, &known, &mut overrides)
    };
    match outcome {
        Err(why) => error(StatusCode::BAD_REQUEST, why),
        Ok((actions, body)) => {
            if let Some(known) = config.upstream_alt_svc.as_ref() {
                if let Ok(mut k) = known.lock() {
                    for action in &actions {
                        match action {
                            gatecast_core::reconfigure::Action::OptOut(b) => {
                                k.opt_out(b);
                                gatecast_core::dp_error!("gatecast-proxy: reconfigure: {b} opted OUT of HTTP/3 upstream (override, lost on restart)");
                            }
                            gatecast_core::reconfigure::Action::Allow(b) => {
                                k.allow(b);
                                gatecast_core::dp_error!("gatecast-proxy: reconfigure: {b} allowed to use HTTP/3 upstream again (override cleared)");
                            }
                        }
                    }
                }
            }
            crate::telemetry::instruments().reconfigurations.add(1, &[]);
            // Swap the compiled arrays whole, as TypeScript does after a
            // reconfigure: a request in flight keeps the table it started with.
            config.pipelines.compile(config, "reconfigure");
            json(StatusCode::OK, body)
        }
    }
}

fn message_json(status: StatusCode, text: String) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(
            Full::new(Bytes::from(text))
                .map_err(|never| match never {})
                .boxed(),
        )
        .expect("message reply builds")
}

/// The `Gatecast-*` headers of a state upload, as sent (checked after authorization).
struct StateUpload {
    topic: String,
    covers: Option<String>,
    term: Option<String>,
}

/// A message POST that carries a topic state: `Content-Type:
/// application/octet-stream` and a `Gatecast-Topic` header. ⇄ TypeScript `stateUpload`.
fn state_upload(headers: &http::HeaderMap) -> Option<StateUpload> {
    let text = |name: &str| headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
    let content_type = text("content-type")?;
    if !content_type.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case("application/octet-stream") {
        return None;
    }
    Some(StateUpload { topic: text("gatecast-topic")?, covers: text("gatecast-covers"), term: text("gatecast-term") })
}

/// A `Gatecast-Term` header: a whole number, as TypeScript's `TERM` reads it.
fn upload_term(text: &str) -> Option<u64> {
    let ok = text == "0" || (!text.is_empty() && text.len() <= 15 && !text.starts_with('0') && text.bytes().all(|b| b.is_ascii_digit()));
    ok.then(|| text.parse().ok()).flatten()
}

/// The leader's state POSTed as raw bytes to its message URL — TypeScript's
/// `handleStateUpload`. Read up to the topic's `maxBytes` (413 `too_large`
/// past it, before authorization, as every oversized control body), then
/// authorized as every message POST (the route's auth, `limits.rate`,
/// `on_request`; not `on_message`), then set: 200 `ok`, 409 `not_leader`,
/// 400 `invalid`.
async fn serve_state_upload(
    control: &Arc<crate::control::ControlPlane>,
    id: &str,
    parts: &http::request::Parts,
    body: UpstreamBody,
    upload: StateUpload,
    config: &ProxyConfig,
    peer: Option<SocketAddr>,
) -> Response<ProxyBody> {
    use http_body_util::BodyExt;
    let topic = upload.topic.as_str();
    let rule = control.leadership().and_then(|l| l.rule_for(topic)).and_then(|r| r.state);
    let limit = rule.map(|r| r.max_bytes).unwrap_or(MAX_CONTROL_BODY_BYTES);
    let invalid = || crate::control::state_reply(topic, None, id, &crate::leadership::SetStateResult::Invalid);
    crate::telemetry::instruments()
        .messages_received
        .add(1, &[opentelemetry::KeyValue::new("transport", "sse")]);
    let bytes = match http_body_util::Limited::new(body, limit as usize).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
            return message_json(StatusCode::PAYLOAD_TOO_LARGE, crate::control::state_reply(topic, None, id, &crate::leadership::SetStateResult::TooLarge));
        }
    };
    if let Err(response) = message_preamble(control, id, parts, config, peer).await {
        return response;
    }
    if control.message_route(id).is_none() {
        return error_response(StatusCode::NOT_FOUND, "Connection not found");
    }
    let (Some(covers), Some(term)) = (upload.covers.as_deref(), upload.term.as_deref().and_then(upload_term)) else {
        return message_json(StatusCode::BAD_REQUEST, invalid());
    };
    if rule.is_none() {
        return message_json(StatusCode::BAD_REQUEST, invalid());
    }
    let (status, reply) = control.state_upload(id, topic, term, covers, &bytes).await;
    message_json(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST), reply)
}

/// Another instance's answer to this one's `state.request` (docs/LEADERSHIP.md),
/// POSTed to its cluster callback URL — TypeScript's `handleTransferAnswer`:
/// the signature first (403), the content type and `Gatecast-Covers` /
/// `Gatecast-Term` (400), then the request id — pending, once, in time —
/// (404, nothing read), the body up to the topic's `maxBytes` (413).
async fn serve_transfer_answer(
    control: &Arc<crate::control::ControlPlane>,
    connection_id: &str,
    signature: &str,
    parts: &http::request::Parts,
    body: UpstreamBody,
) -> Response<ProxyBody> {
    use http_body_util::BodyExt;
    if !control.verify_callback(connection_id, signature) {
        return error_response(StatusCode::FORBIDDEN, "Invalid signature");
    }
    let text = |name: &str| parts.headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
    let octets = text("content-type").is_some_and(|t| t.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case("application/octet-stream"));
    let request_id = text(gatecast_core::leadership::TRANSFER_REQUEST_HEADER).unwrap_or_default();
    let (Some(covers), Some(term)) = (text("gatecast-covers"), text("gatecast-term").as_deref().and_then(upload_term)) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid");
    };
    if !octets {
        return error_response(StatusCode::BAD_REQUEST, "invalid");
    }
    let Some(leadership) = control.leadership() else { return error_response(StatusCode::NOT_FOUND, "Not found") };
    let Some(limit) = leadership.transfer_limit(&request_id) else { return error_response(StatusCode::NOT_FOUND, "Not found") };
    let bytes = match http_body_util::Limited::new(body, limit as usize).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
            return error_response(StatusCode::PAYLOAD_TOO_LARGE, "too_large");
        }
    };
    if !leadership.accept_transfer(&request_id, &covers, term, &bytes) {
        return error_response(StatusCode::NOT_FOUND, "Not found");
    }
    json_response(StatusCode::OK, r#"{"ok":true}"#)
}

/// Another instance's answer to this one's `replay.request` (docs/REPLAY.md),
/// POSTed to its cluster callback URL — TypeScript's `handleReplayAnswer`:
/// the signature (403), the request id — pending and in time, else 404 with
/// nothing read — the body up to `REPLAY_ANSWER_MAX_BYTES` (413), the frames
/// (400), accepted once (404 after).
async fn serve_replay_answer(
    control: &Arc<crate::control::ControlPlane>,
    connection_id: &str,
    signature: &str,
    parts: &http::request::Parts,
    body: UpstreamBody,
) -> Response<ProxyBody> {
    use http_body_util::BodyExt;
    if !control.verify_callback(connection_id, signature) {
        return error_response(StatusCode::FORBIDDEN, "Invalid signature");
    }
    let request_id = parts
        .headers
        .get(gatecast_core::peer::REPLAY_REQUEST_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let Some(replay) = control.replay().filter(|r| r.answer_waiting(&request_id)) else {
        return error_response(StatusCode::NOT_FOUND, "Not found");
    };
    let bytes = match http_body_util::Limited::new(body, gatecast_core::peer::REPLAY_ANSWER_MAX_BYTES).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
            return error_response(StatusCode::PAYLOAD_TOO_LARGE, "too_large");
        }
    };
    let Some(frames) = std::str::from_utf8(&bytes).ok().and_then(gatecast_core::peer::decode_replay_answer) else {
        return error_response(StatusCode::BAD_REQUEST, "invalid");
    };
    if !replay.accept_answer(&request_id, frames) {
        return error_response(StatusCode::NOT_FOUND, "Not found");
    }
    json_response(StatusCode::OK, r#"{"ok":true}"#)
}

/// Where the peer transport listens (docs/PEER-TRANSPORT.md): the surface hosting
/// `callback` — its prefix and whether it is trusted — and the internal
/// networks that may connect when the transport names none.
pub fn peer_listen(config: &ProxyConfig) -> crate::pubsub::peer::PeerListen {
    let surface = config.policy.as_ref().and_then(|p| p.surfaces.iter().find(|s| s.hosts("callback")));
    crate::pubsub::peer::PeerListen {
        hosted: surface.is_some(),
        trusted: surface.is_some_and(|s| s.trusted),
        prefix: surface.map(|s| s.prefix.clone()).unwrap_or_default(),
        internal_cidrs: config.internal_cidrs.clone(),
    }
}

/// A GET for a frame kept by reference (docs/BY-REFERENCE.md) — TypeScript's
/// `handleRefGet`: authorized as every message request (the route's auth on
/// this request, `limits.rate` on messages, `on_request`), then the frame,
/// once. Unknown, used, expired and another connection's refs all answer the
/// same 404.
async fn serve_ref_get(
    control: &Arc<crate::control::ControlPlane>,
    id: &str,
    parts: &http::request::Parts,
    config: &ProxyConfig,
    peer: Option<SocketAddr>,
) -> Response<ProxyBody> {
    if let Err(response) = message_preamble(control, id, parts, config, peer).await {
        return response;
    }
    let found = gatecast_core::by_reference::ref_query(parts.uri.query().unwrap_or("")).and_then(|ref_id| control.take_ref(id, &ref_id));
    let Some(body) = found else {
        gatecast_core::dp_debug!("[byref] GET connectionId={id}: not found");
        let mut response = error_response(StatusCode::NOT_FOUND, "Not found");
        response.headers_mut().insert(http::header::CACHE_CONTROL, http::HeaderValue::from_static("no-store"));
        return response;
    };
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", gatecast_core::by_reference::CONTENT_TYPE)
        .header("cache-control", "no-store")
        .body(Full::new(body).map_err(|never| match never {}).boxed())
        .expect("kept frame builds")
}

/// What every message POST goes through first, as TypeScript's
/// `handleMessage`: the route's auth on this request, `limits.rate` on
/// messages, and `on_request`. The headers to forward, or the answer.
#[allow(clippy::result_large_err)] // the answer is returned at once, as `serve_message` did inline
async fn message_preamble(
    control: &Arc<crate::control::ControlPlane>,
    id: &str,
    parts: &http::request::Parts,
    config: &ProxyConfig,
    peer: Option<SocketAddr>,
) -> Result<Vec<(String, String)>, Response<ProxyBody>> {
    let json = message_json;
    let path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();
    let headers: Vec<(String, String)> = parts
        .headers
        .iter()
        .map(|(n, v)| {
            (
                n.as_str().to_ascii_lowercase(),
                String::from_utf8_lossy(v.as_bytes()).into_owned(),
            )
        })
        .collect();
    let route = control.message_route(id);

    // ⚠ The route's own auth, on THIS request — as TypeScript's
    // `authorize(req, route, 'message')`. Knowing a connection id is not
    // being that connection.
    if let Some(selector) = route
        .as_ref()
        .and_then(|r| r.selector.clone())
        .filter(|s| !s.is_unauthenticated())
    {
        let remote = peer.map(|p| p.ip().to_string());
        let connection = crate::auth::Connection {
            surface: &config.surface_name,
            trusted: config.surface_trusted,
            remote_address: remote.as_deref(),
            internal_cidrs: &config.internal_cidrs,
            internal: &config.internal_auth,
            mtls: &config.mtls,
            signed: config.signed.as_ref(),
        };
        let outcome = crate::auth::authenticate_at(
            &selector,
            &connection,
            config.oidc.as_ref(),
            &config.jwks,
            &path,
            &headers,
            crate::auth::now_secs(),
        )
        .await;
        if !matches!(outcome, crate::auth::Outcome::Authenticated(_)) && selector.required {
            crate::telemetry::instruments()
                .http_unauthorized
                .add(1, &[]);
            crate::telemetry::record_refusal(crate::telemetry::Refusal::Unauthorized);
            crate::log::rejected(
                StatusCode::FORBIDDEN,
                outcome.refusal(),
                gatecast_core::rejection_log::Kind::Message,
                &parts.method,
                parts.uri.path(),
                None,
            );
            return Err(error_response(StatusCode::FORBIDDEN, "Forbidden"));
        }
        crate::telemetry::instruments().http_authorized.add(1, &[]);
    }

    // `limits.rate` on messages, as a socket's frames are: 429, the reply as
    // the body.
    if let Some((reply, retry_after_secs)) = control.limited_for(id, gatecast_core::rate_limit::Counted::Messages, "", None).await {
        let mut response = json(StatusCode::TOO_MANY_REQUESTS, reply);
        response.headers_mut().insert(http::header::RETRY_AFTER, http::HeaderValue::from(retry_after_secs));
        return Err(response);
    }

    // `on_request`, as for any request on the route.
    let mut forward_headers = headers.clone();
    if let Some(handler) = route.as_ref().and_then(|r| r.handler.clone()) {
        let mut ctx =
            crate::module::Context::new(parts.method.clone(), path.clone(), parts.headers.clone());
        ctx.backend = Some(
            route
                .as_ref()
                .and_then(|r| r.backend.clone())
                .unwrap_or_else(|| "default".into()),
        );
        ctx.peer = peer;
        match handler.on_request(&mut ctx).await {
            crate::module::Flow::Respond {
                status,
                headers,
                body,
            } => {
                let mut response = Response::builder().status(status);
                for (name, value) in &headers {
                    response = response.header(name, value);
                }
                return Err(response
                    .body(Full::new(body).map_err(|never| match never {}).boxed())
                    .expect("hook response builds"));
            }
            crate::module::Flow::Reject { status, reason } => {
                gatecast_core::dp_error!("gatecast-proxy: route rejected message for {id}: {reason}");
                return Err(error_response(status, "Forbidden"));
            }
            crate::module::Flow::Next => {
                forward_headers = ctx
                    .headers
                    .iter()
                    .map(|(n, v)| {
                        (
                            n.as_str().to_string(),
                            String::from_utf8_lossy(v.as_bytes()).into_owned(),
                        )
                    })
                    .collect();
            }
        }
    }
    Ok(forward_headers)
}

/// An SSE client's message — TypeScript's `handleMessage`: the route's auth,
/// `on_request`, `on_message` (which may name another connection), then a
/// pub-sub action (200, reply also pushed) or a forward to the backend (202).
async fn serve_message(
    control: &Arc<crate::control::ControlPlane>,
    id: &str,
    parts: &http::request::Parts,
    body: Bytes,
    config: &ProxyConfig,
    peer: Option<SocketAddr>,
) -> Response<ProxyBody> {
    let json = message_json;
    crate::telemetry::instruments()
        .messages_received
        .add(1, &[opentelemetry::KeyValue::new("transport", "sse")]);
    let forward_headers = match message_preamble(control, id, parts, config, peer).await {
        Ok(headers) => headers,
        Err(response) => return response,
    };

    let (outbound, remapped) =
        crate::websocket::on_message(control, id, body, forward_headers).await;
    let id = remapped.unwrap_or_else(|| id.to_string());
    if let Some(reply) = crate::websocket::try_pubsub(control, &id, &outbound.body).await {
        control.push(&id, reply.as_bytes());
        return json(StatusCode::OK, reply);
    }
    if control.message_route(&id).is_none() {
        return error_response(StatusCode::NOT_FOUND, "Connection not found");
    }
    match crate::client_message::forward(control, &id, outbound, false).await {
        Ok(()) => json(StatusCode::ACCEPTED, r#"{"ok":true}"#.to_string()),
        Err((_, why)) => {
            let mut o = gatecast_core::json::Map::new();
            o.insert("error".to_string(), gatecast_core::json::Value::String(why));
            let frame = gatecast_core::json::Value::Object(o).to_string();
            control.push(&id, frame.as_bytes());
            json(StatusCode::BAD_GATEWAY, frame)
        }
    }
}

/// `{prefix}/publish/{topic}` — decoded, so `a%2Fb` and `a/b` are one topic.
fn publish_topic(path: &str, control_prefix: &str) -> Option<String> {
    let rest = path
        .strip_prefix(control_prefix)?
        .strip_prefix("/publish/")?;
    let raw = rest.split(['?', '#']).next()?;
    if raw.is_empty() {
        return None;
    }
    Some(percent_decode(raw))
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(byte) = u8::from_str_radix(&value[i + 1..i + 3], 16) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn accepted(body: &str) -> Response<ProxyBody> {
    json_response(StatusCode::ACCEPTED, body)
}

/// One webhook (TypeScript's `serveWebhook`): 405 unless POST, 403 outside
/// `allowCidrs`, 404 for a path the topic cannot be made from, 413 over the
/// limit; otherwise published and answered 202.
async fn serve_webhook(
    intake: &gatecast_core::webhooks::WebhookIntake,
    control: &Arc<crate::control::ControlPlane>,
    path: &str,
    parts: &http::request::Parts,
    body: UpstreamBody,
    peer: Option<SocketAddr>,
) -> Response<ProxyBody> {
    use gatecast_core::json::{Map, Value};
    if parts.method != http::Method::POST {
        let mut refused = error_response(StatusCode::METHOD_NOT_ALLOWED, "Method not allowed");
        refused.headers_mut().insert(http::header::ALLOW, http::HeaderValue::from_static("POST"));
        return refused;
    }
    if !intake.allow_cidrs.is_empty() {
        let address = peer.map(|p| gatecast_core::net::normalize_address(&p.ip().to_string()));
        if !gatecast_core::net::matches_any(address.as_deref(), &intake.allow_cidrs) {
            crate::telemetry::record_refusal(crate::telemetry::Refusal::IpDenied);
            return error_response(StatusCode::FORBIDDEN, "Forbidden");
        }
    }
    let topic = match &intake.topic {
        Some(template) => match gatecast_core::webhooks::webhook_topic(template, path) {
            Some(topic) => Some(topic),
            None => return error_response(StatusCode::NOT_FOUND, "Not found"),
        },
        None => None,
    };
    let too_large = || {
        crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
        error_response(StatusCode::PAYLOAD_TOO_LARGE, "Payload too large")
    };
    let declared = parts.headers.get(http::header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|n| n > intake.max_body_bytes as u64) {
        return too_large();
    }
    let bytes = match http_body_util::Limited::new(body, intake.max_body_bytes).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => return too_large(),
    };
    if let Some(topic) = topic {
        let mut headers = Map::new();
        // In the order the request carried them, as Node's `req.headers`.
        for name in parts.headers.keys() {
            let name = name.as_str().to_ascii_lowercase();
            if intake.headers.contains(&name) && !headers.contains_key(&name) {
                let all: Vec<String> = parts.headers.get_all(name.as_str()).iter().map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned()).collect();
                headers.insert(name, Value::String(all.join(", ")));
            }
        }
        let received_at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
        let mut data = Map::new();
        data.insert("method".into(), Value::String("POST".into()));
        data.insert("path".into(), Value::String(path.to_string()));
        data.insert("headers".into(), Value::Object(headers));
        data.insert("body".into(), Value::String(gatecast_core::base64::encode(&bytes)));
        data.insert("receivedAt".into(), Value::Number(received_at.to_string()));
        let mut message = Map::new();
        message.insert("data".into(), Value::Object(data));
        control.publish_server(&topic, message);
    }
    json_response(StatusCode::ACCEPTED, r#"{"ok":true}"#)
}

fn json_response(status: StatusCode, body: &str) -> Response<ProxyBody> {
    let full = Full::new(Bytes::from(body.to_string()))
        .map_err(|never| match never {})
        .boxed();
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(full)
        .expect("json response builds")
}

pub(crate) fn error_response(status: StatusCode, message: &str) -> Response<ProxyBody> {
    let body = Full::new(Bytes::from(format!("{{\"error\":{:?}}}", message)))
        // `Full`'s error type is `Infallible`, so this arm is unreachable — the
        // match on an empty enum is how that is expressed without an `unwrap`.
        .map_err(|never| match never {})
        .boxed();
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(body)
        .expect("error response builds")
}

/// How long to keep serving, and how long to wait, when shutting down.
///
/// ⚠ Both defaults must fit inside the pod's `terminationGracePeriodSeconds`,
/// or the kubelet sends SIGKILL in the middle of the drain and the whole
/// exercise is wasted. 5s + 15s fits the Kubernetes default of 30s with room.
#[derive(Debug, Clone, Copy)]
pub struct DrainOptions {
    /// Keep accepting for this long after the shutdown signal, while the
    /// orchestrator stops routing traffic here.
    pub pre_stop: std::time::Duration,
    /// Then wait this long for in-flight connections to finish.
    pub drain_timeout: std::time::Duration,
}

impl Default for DrainOptions {
    fn default() -> Self {
        DrainOptions {
            pre_stop: std::time::Duration::from_secs(5),
            drain_timeout: std::time::Duration::from_secs(15),
        }
    }
}

impl DrainOptions {
    /// Stop immediately and wait for nothing. For tests, and for a caller that
    /// owns its own lifecycle.
    pub fn immediate() -> Self {
        DrainOptions {
            pre_stop: std::time::Duration::ZERO,
            drain_timeout: std::time::Duration::ZERO,
        }
    }
}

/// Wait for in-flight connections, bounded.
///
/// ⚠ Never hangs. A wedged connection must not turn a rollout into a SIGKILL,
/// so the timeout is the outer bound and exceeding it is reported rather than
/// waited out.
async fn drain_connections(
    in_flight: &Arc<std::sync::atomic::AtomicUsize>,
    idle: &Arc<tokio::sync::Notify>,
    drain: DrainOptions,
) {
    let remaining = in_flight.load(std::sync::atomic::Ordering::SeqCst);
    if remaining == 0 {
        return;
    }
    if drain.drain_timeout.is_zero() {
        gatecast_core::dp_error!("gatecast-proxy: {remaining} connection(s) in flight, not waiting");
        return;
    }

    gatecast_core::dp_error!("gatecast-proxy: draining {remaining} connection(s)");
    let waited = tokio::time::timeout(drain.drain_timeout, async {
        // ⚠ Re-checked after registering: a connection can finish between the
        // load above and the wait below, and `notify_waiters` only wakes
        // waiters that are already registered — so a naive wait can miss the
        // last notification and block for the whole timeout.
        loop {
            let notified = idle.notified();
            if in_flight.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    })
    .await;

    match waited {
        Ok(()) => gatecast_core::dp_error!("gatecast-proxy: drained"),
        Err(_) => gatecast_core::dp_error!(
            "gatecast-proxy: drain timed out after {:?} with {} connection(s) still open",
            drain.drain_timeout,
            in_flight.load(std::sync::atomic::Ordering::SeqCst)
        ),
    }
}

/// A bound TCP listener serving HTTP/1.1 and HTTP/2.
pub struct HttpServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    config: Arc<ProxyConfig>,
}

/// Serve one connection that did not come from the TCP listener (an
/// in-memory one carrying HTTP/3) exactly as an accepted socket is served:
/// the same service, upgrades included, with `peer` as the client.
#[cfg_attr(not(feature = "http3"), allow(dead_code))]
pub(crate) fn serve_io<I>(
    io: I,
    config: Arc<ProxyConfig>,
    client: HttpClient,
    peer: SocketAddr,
    cert: Option<Arc<gatecast_core::mtls::CertificateIdentity>>,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    tokio::spawn(async move {
        let builder = connection_builder(&config);
        let service = hyper::service::service_fn(move |mut req: Request<Incoming>| {
            // Only HTTP/3 arrives here; telemetry records it as such.
            req.extensions_mut().insert(crate::telemetry::ViaHttp3);
            // What a hand-over reports about the connection: QUIC is always
            // TLS 1.3, its ALPN `h3` (client certificates are checked on TCP
            // only, so none is claimed here).
            req.extensions_mut().insert(crate::exchange::Accepted {
                local: None,
                tls: Some(crate::exchange::TlsFacts {
                    version: Some("TLSv1.3".into()),
                    alpn: Some("h3".into()),
                    ..Default::default()
                }),
            });
            crate::telemetry::scoped(
                config.telemetry.clone(),
                crate::tls::PEER_CERT.scope(
                    cert.clone(),
                    serve(
                        req.map(upstream_body),
                        Arc::clone(&config),
                        client.clone(),
                        Some(peer),
                    ),
                ),
            )
        });
        if let Err(err) = builder
            .serve_connection_with_upgrades(TokioIo::new(io), service)
            .await
        {
            gatecast_core::dp_error!("gatecast-proxy: connection ended: {err}");
        }
    });
}

/// A listening TCP socket on `[::]:port` with IPV6_V6ONLY off — set
/// explicitly, since the OS default varies — or on `0.0.0.0:port` where the
/// host has no IPv6. Any other failure (the port in use) is returned.
fn dual_stack_tcp(port: u16) -> std::io::Result<TcpListener> {
    use dual_stack::{Domain, Protocol, Socket, Type};
    let v6 = || -> std::io::Result<Socket> {
        let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
        socket.set_only_v6(false)?;
        Ok(socket)
    };
    let (socket, addr) = match v6() {
        Ok(socket) => (socket, SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, port))),
        Err(err) if ipv6_unavailable(&err) => (
            Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?,
            SocketAddr::from((std::net::Ipv4Addr::UNSPECIFIED, port)),
        ),
        Err(err) => return Err(err),
    };
    // As tokio's own `TcpListener::bind` does on Unix: a restart can rebind
    // while old connections sit in TIME_WAIT.
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    let bound = match socket.bind(&addr.into()) {
        Err(err) if addr.is_ipv6() && ipv6_unavailable(&err) => {
            let v4 = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
            #[cfg(unix)]
            v4.set_reuse_address(true)?;
            v4.bind(&SocketAddr::from((std::net::Ipv4Addr::UNSPECIFIED, port)).into())?;
            v4
        }
        Err(err) => return Err(err),
        Ok(()) => socket,
    };
    bound.listen(1024)?;
    bound.set_nonblocking(true)?;
    TcpListener::from_std(bound.into())
}

fn ipv6_unavailable(err: &std::io::Error) -> bool {
    // EAFNOSUPPORT: 97 on Linux, 10047 (WSAEAFNOSUPPORT) on Windows, 47 on macOS/BSD.
    let eafnosupport = if cfg!(any(target_os = "linux", target_os = "android")) {
        97
    } else if cfg!(windows) {
        10047
    } else {
        47
    };
    matches!(err.kind(), std::io::ErrorKind::AddrNotAvailable | std::io::ErrorKind::Unsupported)
        || err.raw_os_error() == Some(eafnosupport)
}

impl HttpServer {
    pub async fn bind(addr: SocketAddr, config: ProxyConfig) -> std::io::Result<Self> {
        Self::bind_shared(addr, Arc::new(config)).await
    }

    /// Bind with a configuration shared with another listener (HTTP/3).
    pub async fn bind_shared(addr: SocketAddr, config: Arc<ProxyConfig>) -> std::io::Result<Self> {
        Self::serve_on(TcpListener::bind(addr).await?, config)
    }

    /// Bind `port` on every address, IPv6 and IPv4: `[::]` dual-stack (IPv4
    /// peers arrive as `::ffff:a.b.c.d`), or `0.0.0.0` where the host has no
    /// IPv6 — what Node's `listen(port)` does, and what the HTTP/3 listener
    /// does (`gatecast_http3::Http3Server::bind_any`).
    pub async fn bind_any(port: u16, config: ProxyConfig) -> std::io::Result<Self> {
        Self::bind_any_shared(port, Arc::new(config)).await
    }

    /// [`bind_any`](Self::bind_any) with a configuration shared with HTTP/3.
    pub async fn bind_any_shared(port: u16, config: Arc<ProxyConfig>) -> std::io::Result<Self> {
        Self::serve_on(dual_stack_tcp(port)?, config)
    }

    fn serve_on(listener: TcpListener, config: Arc<ProxyConfig>) -> std::io::Result<Self> {
        let local_addr = listener.local_addr()?;
        // A name is a function backend or a URL backend, never both. ⇄ TypeScript.
        let mut clash: Vec<&str> = config.functions.keys().filter(|name| config.backends.contains_key(*name)).map(String::as_str).collect();
        if !clash.is_empty() {
            clash.sort_unstable();
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("functions: {} also named in backends — a name is one or the other", clash.join(", ")),
            ));
        }
        // A refreshed credential (`{action:"auth"}`) is verified exactly as
        // admission verified the first: same OIDC settings, same key cache.
        if let Some(control) = &config.control {
            control.set_limits(crate::control::PlaneLimits {
                limiter: config.limiter.clone(),
                caps: Arc::clone(&config.connection_caps),
            });
            control.set_authenticator(crate::control::Authenticator {
                settings: config.oidc.clone(),
                jwks: Arc::clone(&config.jwks),
            });
            control.set_forwarder(crate::client_message::MessageForwarder::new(&config));
            // The peer transport listens on this server's callback surface.
            if let Some(peer) = control.peer() {
                peer.listen_on(peer_listen(&config));
            }
        }
        // Every route's module array, compiled now rather than on the first
        // request (`compiled.rs`).
        config.pipelines.table(&config);
        Ok(HttpServer {
            listener,
            local_addr,
            config,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Accept until the listener errors, serving each connection concurrently.
    ///
    /// `auto::Builder` sniffs the HTTP/2 preface, so one port serves both
    /// protocols — h2c upgrades and plain HTTP/1.1 alike.
    pub async fn serve(self) {
        self.serve_until(std::future::pending::<()>()).await
    }

    /// Serve until `shutdown` resolves, then DRAIN.
    ///
    /// ⚠ Returns only once in-flight connections have finished or
    /// [`DrainOptions::drain_timeout`] has expired. An earlier version stopped
    /// accepting and returned immediately, which meant the caller could exit
    /// while requests were mid-response — the Rust equivalent of the
    /// `process.exit(0)` that the host application's SIGTERM handler used to do.
    ///
    /// ⚠ The `pre_stop` delay is the half that is easy to miss. Kubernetes
    /// removes a terminating pod from its Service endpoints and sends SIGTERM
    /// CONCURRENTLY, so a process that stops accepting the instant the signal
    /// lands refuses connections routed to it microseconds earlier. Those are
    /// 502s caused by shutting down too promptly.
    pub async fn serve_until(self, shutdown: impl std::future::Future<Output = ()> + Send) {
        self.serve_with_drain(shutdown, DrainOptions::default())
            .await
    }

    /// As [`serve_until`](Self::serve_until), with the drain timings named.
    pub async fn serve_with_drain(
        self,
        shutdown: impl std::future::Future<Output = ()> + Send,
        drain: DrainOptions,
    ) {
        let client = upstream_client(
            self.config.upstream_roots.clone(),
            self.config.upstream_client_cert.clone(),
        );

        // In-flight connections, so the drain has something to wait ON. A
        // counter rather than a JoinSet: connections come and go independently
        // and nothing needs their results, only their count.
        let in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let idle = Arc::new(tokio::sync::Notify::new());

        // Readiness' echo backend, before the first connection is accepted.
        if let Err(err) = self.config.ready.start_echo().await {
            gatecast_core::dp_error!("gatecast-proxy: readiness echo backend did not start ({err}): /ready will answer 503");
        }

        tokio::pin!(shutdown);
        // ⚠ A DEADLINE, not a sleep. An earlier version awaited the pre-stop
        // delay inside the shutdown branch, which stopped polling `accept()`
        // for the whole window — the exact opposite of the intent, since the
        // point of the delay is to KEEP accepting while the orchestrator stops
        // routing here. Caught by `the_PRE_STOP_delay_keeps_ACCEPTING` in
        // tests/drain.rs.
        let mut stop_accepting_at: Option<tokio::time::Instant> = None;

        loop {
            let accepted = match stop_accepting_at {
                // Shutdown signalled: keep serving until the deadline.
                Some(deadline) => tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(deadline) => break,
                    accepted = self.listener.accept() => accepted,
                },
                // Biased so the shutdown branch is polled first. ⚠ This is
                // determinism, NOT a correctness guard — an earlier comment
                // here claimed a fair select "would let a busy listener ignore
                // the stop signal indefinitely", and mutation testing showed
                // that is false: `select!` chooses RANDOMLY among ready
                // branches, so a ready shutdown is taken within a handful of
                // iterations either way.
                None => tokio::select! {
                    biased;
                    _ = &mut shutdown => {
                        // ⚠ FIRST: readiness answers 503 from now on, while
                        // the listener keeps accepting through the pre-stop
                        // window — load balancers stop sending new connections
                        // before accepting stops. ⇄ TypeScript `stop()`.
                        self.config.ready.drain();
                        if drain.pre_stop.is_zero() {
                            break;
                        }
                        gatecast_core::dp_error!(
                            "gatecast-proxy: draining — still accepting for {:?} while endpoints propagate",
                            drain.pre_stop
                        );
                        stop_accepting_at = Some(tokio::time::Instant::now() + drain.pre_stop);
                        continue;
                    }
                    accepted = self.listener.accept() => accepted,
                },
            };

            let (stream, peer) = match accepted {
                Ok(pair) => pair,
                Err(err) => {
                    gatecast_core::dp_error!("gatecast-proxy: accept failed: {err}");
                    continue;
                }
            };

            let config = Arc::clone(&self.config);
            let client = client.clone();
            let counter = Arc::clone(&in_flight);
            let done = Arc::clone(&idle);
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

            // Read per connection, so reloaded material applies to the next one.
            let (tls, client_certs) = match config.tls_reload.as_ref() {
                Some(reloading) => {
                    let current = reloading.current();
                    (Some(current.config), current.client_certs)
                }
                None => (config.tls.clone(), config.client_certs.clone()),
            };

            let local = stream.local_addr().ok();
            tokio::spawn(async move {
                let service_for = |cert: Option<Arc<gatecast_core::mtls::CertificateIdentity>>,
                                   tls_facts: Option<crate::exchange::TlsFacts>| {
                    let config = Arc::clone(&config);
                    let client = client.clone();
                    let accepted = crate::exchange::Accepted { local, tls: tls_facts };
                    hyper::service::service_fn(move |mut req: Request<Incoming>| {
                        // What this connection is, for a hand-over (`exchange`).
                        req.extensions_mut().insert(accepted.clone());
                        // The connection's verified client certificate, for the
                        // `mtls` auth method — per request, over HTTP/2 too.
                        crate::telemetry::scoped(
                            config.telemetry.clone(),
                            crate::tls::PEER_CERT.scope(
                                cert.clone(),
                                serve(
                                    req.map(upstream_body),
                                    Arc::clone(&config),
                                    client.clone(),
                                    Some(peer),
                                ),
                            ),
                        )
                    })
                };

                // ⚠ The TLS handshake happens HERE, on the connection task,
                // not in the accept loop. A handshake is I/O with a peer that
                // may be slow or hostile; doing it before returning to accept
                // would let one client hold up every other connection — a
                // trivially reachable denial of service that looks like the
                // proxy being slow.
                let served = match tls {
                    Some(tls) => {
                        let acceptor = tokio_rustls::TlsAcceptor::from(tls);
                        match acceptor.accept(stream).await {
                            Ok(stream) => {
                                let cert =
                                    crate::tls::verified_peer(&client_certs, stream.get_ref().1)
                                        .map(Arc::new);
                                let facts = crate::exchange::tls_facts(stream.get_ref().1, cert.is_some());
                                connection_builder(&config)
                                    .serve_connection_with_upgrades(
                                        TokioIo::new(stream),
                                        service_for(cert, Some(facts)),
                                    )
                                    .await
                            }
                            Err(err) => {
                                // A failed handshake is ordinary — a scanner, a
                                // client with no shared cipher, a plaintext
                                // request to an HTTPS port.
                                gatecast_core::dp_error!("gatecast-proxy: TLS handshake failed: {err}");
                                Ok(())
                            }
                        }
                    }
                    // `_with_upgrades` is what populates `OnUpgrade` in the
                    // request extensions. Without it the handshake returns 101
                    // and the socket is then closed, which looks like a
                    // network fault.
                    // Plaintext: HTTP/1.1 only unless `h2c` — no reading ahead for
                    // the HTTP/2 preface otherwise. ⇄ TypeScript's `createListener`.
                    // ⚠ hyper's own HTTP/1.1 builder, not `auto`'s `http1_only()`:
                    // `serve_connection_with_upgrades` reads the version off the
                    // wire whatever the builder says (hyper-util 0.1.20).
                    None if config.h2c => {
                        connection_builder(&config)
                            .serve_connection_with_upgrades(TokioIo::new(stream), service_for(None, None))
                            .await
                    }
                    None => http1_builder(&config)
                        .serve_connection(TokioIo::new(stream), service_for(None, None))
                        .with_upgrades()
                        .await
                        .map_err(Into::into),
                };
                if let Err(err) = served {
                    // A client that hangs up mid-request is ordinary, not an
                    // incident — never let one connection stop the listener.
                    gatecast_core::dp_error!("gatecast-proxy: connection ended: {err}");
                }

                // ⚠ Decremented on EVERY exit path, including the error one —
                // a connection that fails still has to stop being counted, or
                // one bad request makes the drain wait out its whole timeout.
                if counter.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                    done.notify_waiters();
                }
            });
        }

        // ── the drain ─────────────────────────────────────────────────
        drain_connections(&in_flight, &idle, drain).await;
    }
}

// ── HTTP/3 → backend ──────────────────────────────────────────────────

/// Forwards HTTP/3 requests to the same backend as the TCP listener.
///
/// The two listeners share a `ProxyConfig` so a deployment cannot end up
/// advertising HTTP/3 that reaches somewhere else.
///
/// Request bodies are forwarded and responses stream frame by frame, so SSE and
/// large downloads work over HTTP/3 as they do over HTTP/1.1 and HTTP/2.
///
/// ⚠ **Remaining:** no trailers, and no CLIENT-streaming. The latter needs the
/// handler to hold the `h3` request stream rather than a collected body, which
/// would tie the `Handler` trait to `h3`'s types — a change worth making when
/// something needs it, not before.
/// HTTP/3 for the Rust runtime — see [`h3_bridge`].
#[cfg(feature = "http3")]
pub type H3Proxy = h3_bridge::H3Bridge<h3_bridge::LocalOpener>;
