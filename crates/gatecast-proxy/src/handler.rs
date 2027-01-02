//! Route handlers with hooks, in Rust.
//!
//! The Rust counterpart of `gatecast`'s `RouteHandler` and `startServer`.
//! Its purpose is to let a consumer — the host application, say — be written in Rust and
//! built three ways from one source: a Node addon, a native x86_64 binary, and a
//! native aarch64 binary.
//!
//! ## ⚠ What this changes about the port
//!
//! Until now the Rust pipeline **refused** any route declaring hooks, because
//! hooks were JavaScript by definition and calling them cost 11.5–26µs per
//! crossing (increment 17). A handler written in Rust has no crossing at all, so
//! the refusal stops being necessary for consumers that choose this route — and
//! `Decision::Delegate` becomes "this handler lives in the other language",
//! rather than "hooks are impossible here".
//!
//! Both remain true at once, which is the point: a deployment may have Rust
//! handlers and JavaScript handlers, and only the JavaScript ones pay.
//!
//! ## Why a trait rather than a struct of closures
//!
//! A struct of `Box<dyn Fn>` fields would mirror the TypeScript object more
//! closely, but every hook would then be allocated and stored whether or not a
//! route uses it, and "does this route declare `on_request`?" would become a
//! runtime `Option` check rather than something the compiler knows. A trait with
//! defaulted methods gives the same ergonomics — implement only what you need —
//! and lets [`RouteHandler::hook_mask`] be derived once at startup, which is
//! what the pipeline uses to decide whether a route needs the slow path at all.

use std::sync::Arc;

/// Which hooks a handler declares.
///
/// Mirrors `HookMask` in `hooks.ts`, and exists for the same reason: a route
/// declaring none can skip machinery entirely, and that is knowable once at
/// startup rather than per request.
pub mod hook {
    pub const NONE: u8 = 0;
    pub const REQUEST: u8 = 1 << 0;
    pub const RESPONSE: u8 = 1 << 1;
    pub const MESSAGE: u8 = 1 << 2;
    pub const CONNECTED: u8 = 1 << 3;
    pub const DISCONNECTED: u8 = 1 << 4;
    pub const TOPIC_AUTH: u8 = 1 << 5;
}

/// A hook sees exactly what a module sees.
///
/// ⚠ These were separate types until they were compared side by side and found
/// to be the same declaration twice: `RequestContext` had method, path,
/// headers, backend, principal and body; `Outcome` had Continue/Respond/Reject
/// against [`Flow`]'s Next/Respond/Reject; `Principal` was identical to the
/// character. Two copies of one contract is how the halves drift — and one of
/// them had already drifted, carrying a comment claiming a lazy body was unsafe
/// that the TypeScript implementation disproves.
///
/// Keeping the old names as aliases would preserve the illusion of two things,
/// so there are none. A hook IS a module; that is the whole point.
pub use crate::module::{Context, Flow, Principal};

/// A live connection, as the connection hooks see it.
pub struct ConnectionInfo {
    pub connection_id: String,
    pub callback_url: String,
    pub principal: Option<Principal>,
    /// Handshake headers kept for the connection's lifetime — only those the
    /// server's `connection_headers` ALLOWLIST names (TypeScript's
    /// `connectionMetadata.headers`). `None` when no allowlist is configured.
    pub headers: Option<Vec<(String, String)>>,
    /// The control plane holding the connection, for `subscribe` — weak: the
    /// plane holds the routes that receive this.
    plane: std::sync::Weak<crate::control::ControlPlane>,
}

impl ConnectionInfo {
    /// A connection's details with no control plane behind them:
    /// [`subscribe`](Self::subscribe) and [`unsubscribe`](Self::unsubscribe)
    /// do nothing (TypeScript's detached `ConnectionInfo`, whose are no-ops).
    pub fn new(connection_id: impl Into<String>, callback_url: impl Into<String>, principal: Option<Principal>, headers: Option<Vec<(String, String)>>) -> Self {
        ConnectionInfo { connection_id: connection_id.into(), callback_url: callback_url.into(), principal, headers, plane: std::sync::Weak::new() }
    }

    pub(crate) fn with_plane(mut self, plane: std::sync::Weak<crate::control::ControlPlane>) -> Self {
        self.plane = plane;
        self
    }

    /// Subscribe this connection to a topic pattern, WITHOUT authorization —
    /// TypeScript's `info.subscribe(pattern)`, for a server-side subscription
    /// in `on_connected` (a user's own topic, say). True when it was added;
    /// false when already held, or the connection is gone (after close, in
    /// `on_disconnected`, it does nothing, as TypeScript).
    pub fn subscribe(&self, pattern: &str) -> bool {
        self.plane.upgrade().is_some_and(|plane| plane.exists(&self.connection_id) && plane.subscribe(&self.connection_id, pattern))
    }

    /// Remove a subscription — TypeScript's `info.unsubscribe(pattern)`.
    pub fn unsubscribe(&self, pattern: &str) {
        if let Some(plane) = self.plane.upgrade() {
            plane.unsubscribe(&self.connection_id, pattern);
        }
    }
}

/// A pub-sub action awaiting authorisation.
/// What `on_topic_auth` may answer — the Rust half of the TypeScript
/// `TopicAuthOutcome`.
///
/// ⚠ Three outcomes, not two. `Unavailable` says the answer could not be
/// obtained (the authorization service is down) — distinct from `Deny` so the
/// client is told to retry rather than treating an outage as a permanent no.
/// `ttl_ms` lets the controller cache a decision for the same
/// (principal, action, topic); `Unavailable` is never cached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicAuthDecision {
    Allow { ttl_ms: Option<u64> },
    Deny { ttl_ms: Option<u64> },
    Unavailable { retry_after_ms: Option<u64> },
}

impl TopicAuthDecision {
    pub fn allowed(&self) -> bool {
        matches!(self, TopicAuthDecision::Allow { .. })
    }

    pub fn unavailable(&self) -> bool {
        matches!(self, TopicAuthDecision::Unavailable { .. })
    }

    /// How long the answer may be remembered (`ttlMs`).
    pub fn ttl_ms(&self) -> Option<u64> {
        match self {
            TopicAuthDecision::Allow { ttl_ms } | TopicAuthDecision::Deny { ttl_ms } => *ttl_ms,
            TopicAuthDecision::Unavailable { .. } => None,
        }
    }

    pub fn retry_after_ms(&self) -> Option<u64> {
        match self {
            TopicAuthDecision::Unavailable { retry_after_ms } => *retry_after_ms,
            _ => None,
        }
    }
}

impl From<bool> for TopicAuthDecision {
    fn from(allowed: bool) -> Self {
        if allowed {
            TopicAuthDecision::Allow { ttl_ms: None }
        } else {
            TopicAuthDecision::Deny { ttl_ms: None }
        }
    }
}

pub struct TopicAuthContext<'a> {
    /// `subscribe`, `unsubscribe` or `publish` (a mesh `hello` is decided as a publish).
    pub action: &'a str,
    pub topic: &'a str,
    pub connection_id: &'a str,
    pub principal: Option<&'a Principal>,
    /// `ws` or `sse` — the TypeScript context's `transport`.
    pub transport: &'a str,
    /// The message being published, as JSON (`publish` only) — the TypeScript
    /// context's `message`.
    pub message: Option<&'a str>,
    /// ⚠ True when the caller was authenticated by PROVENANCE — a backend
    /// inside the VPC — rather than by holding a connection. A handler that
    /// treats the two alike is one that lets any internal service act as any
    /// user.
    pub internal: bool,
}

/// A route, with whatever hooks it declares.
///
/// Every hook has a default, so a handler implements only what it needs — and
/// [`hook_mask`](RouteHandler::hook_mask) reports which, so the pipeline can
/// skip the machinery for a route that declares none.
#[async_trait::async_trait]
pub trait RouteHandler: Send + Sync {
    /// Stable identifier, used by scoped configuration (`DENY_PATHS=name:/path`).
    fn name(&self) -> &str;

    /// When this route claims a request.
    fn should_handle(&self) -> gatecast_core::route::ShouldHandle;

    /// Named backend, or `None` for a route that answers directly.
    fn backend(&self) -> Option<&str> {
        None
    }

    /// Named auth scheme. `None` names none: the server's default method
    /// applies (`control.defaultAuth`), as TypeScript's `auth` left unset —
    /// unauthenticated only when there is no default. ⚠ A route public on
    /// purpose says so: `auth_selector` returning
    /// `Some(AuthSelector::none())`, TypeScript's `auth: false`.
    fn auth(&self) -> Option<&str> {
        None
    }

    /// The full selector — several methods, or optional (`required: false`).
    /// Defaults to [`auth`](Self::auth) as one required method, so handlers
    /// that only name a scheme need not change.
    fn auth_selector(&self) -> Option<gatecast_core::auth::AuthSelector> {
        self.auth().map(gatecast_core::auth::AuthSelector::required)
    }

    /// Serve this route's REST backend to gRPC clients — TypeScript's
    /// `transcode` route option; see [`crate::transcode`]. Compiled by
    /// `start_server` before it listens; a spec that does not compile is an
    /// error naming the route.
    fn transcode(&self) -> Option<TranscodeOption> {
        None
    }

    /// Guard this route's GraphQL backend — TypeScript's `graphql` route
    /// option (`docs/GRAPHQL.md`), as JSON in that shape. Checked by
    /// `start_server` before it listens; a bad option is an error naming the
    /// route.
    fn graphql(&self) -> Option<serde_json::Value> {
        None
    }

    /// IP lists (`docs/LIMITS.md` §6) — TypeScript's `allowCidrs` /
    /// `denyCidrs` route options. Checked by `start_server`.
    fn allow_cidrs(&self) -> Vec<String> {
        Vec::new()
    }
    fn deny_cidrs(&self) -> Vec<String> {
        Vec::new()
    }

    /// This route's own limits — TypeScript's `limits` route option, as JSON
    /// in that shape (`{ rate?, connections?, subscriptionsPerConnection? }`).
    /// Checked by `start_server` (`route_options`).
    fn limits(&self) -> Option<serde_json::Value> {
        None
    }

    /// Session handoff on this route — TypeScript's `session` route option:
    /// `mint`, `accept` or both, with no hosts (the route's matching decides).
    /// A `SessionConfig` (its `path` is ignored), so a mint can sign with any
    /// `SessionSigner` (a KMS call, say).
    fn session(&self) -> Option<crate::session::SessionConfig> {
        None
    }

    /// Cross-origin browser calls (`docs/CORS.md`) — TypeScript's `cors`
    /// route option: gatecast answers this route's preflights before
    /// authentication and adds the response headers for an allowed origin.
    fn cors(&self) -> Option<gatecast_core::cors::CorsPolicy> {
        None
    }

    /// Log this route's backend answers with chosen statuses — TypeScript's
    /// `logUpstream` route option (`docs/UPSTREAM-LOG.md`). Build one with
    /// `UpstreamLog::from_json`.
    fn log_upstream(&self) -> Option<Arc<gatecast_core::upstream_log::UpstreamLog>> {
        None
    }

    /// A custom origin check, asked when an origin is not on `cors().origins`
    /// — TypeScript's function `origins`. Default: no.
    fn cors_allows(&self, _origin: &str) -> bool {
        false
    }

    /// ⚠ May this route hold a realtime connection? **Default false**, matching
    /// `RouteHandler.messaging` in TypeScript and for the same reason: a route
    /// carrying `auth: false` must never also mean "unauthenticated anyone may
    /// join the message bus". Production served exactly that on 2026-09-22.
    fn messaging(&self) -> bool {
        false
    }

    /// `messaging.byReference` (docs/BY-REFERENCE.md): frames larger than
    /// `min_bytes` go by reference, fetched by GET. **Default: none.**
    fn by_reference(&self) -> Option<gatecast_core::by_reference::ByReferenceRule> {
        None
    }

    /// Replay (docs/REPLAY.md) — TypeScript's `RouteHandler.replay`, as its
    /// JSON: `true`, limits (`maxMessages`, `maxAgeMs`), and `topics` patterns.
    /// **Default off.**
    fn replay(&self) -> Option<gatecast_core::json::Value> {
        None
    }

    /// The WebSocket protocols this messaging route serves (`"json"`,
    /// `"binary"`) — TypeScript's `RouteHandler.protocols`. `None`: `["json"]`.
    fn protocols(&self) -> Option<Vec<String>> {
        None
    }

    /// Whether `on_request` needs the body buffered before it is called.
    ///
    /// ⚠ Costs streaming: the pipeline must read the whole request before the
    /// hook runs, so a route that sets this cannot also stream a large upload.
    /// Declared rather than inferred so the cost is visible at the call site.
    fn wants_body(&self) -> bool {
        false
    }

    /// Which hooks this handler actually declares.
    ///
    /// ⚠ Must be kept in step with what is implemented. Defaults to `NONE`,
    /// which is the safe direction: a handler that forgets to declare a hook
    /// gets it CALLED anyway (the pipeline calls unconditionally when the mask
    /// is consulted only for optimisation), whereas a handler that over-declares
    /// merely loses an optimisation.
    fn hook_mask(&self) -> u8 {
        hook::NONE
    }

    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::Next
    }

    async fn on_response(&self, _ctx: &mut Context) -> Flow {
        Flow::Next
    }

    /// Milliseconds to wait after a connection closes before `on_disconnected`
    /// — TypeScript's `RouteHandler.disconnectDelay`. Default 0 (immediately).
    fn disconnect_delay_ms(&self) -> u64 {
        0
    }

    /// A client message that is about to be handled — TypeScript's
    /// `onMessage`. Runs on EVERY message before pub-sub interception; may
    /// replace the body or headers, redirect the forward (backend, path,
    /// method) and, on the SSE message endpoint, name a different connection.
    async fn on_message(&self, _ctx: &ClientMessageContext) -> Option<MessageOverride> {
        None
    }

    async fn on_connected(&self, _info: &ConnectionInfo) {}

    async fn on_disconnected(&self, _info: &ConnectionInfo) {}

    /// ⚠ Default **deny** is not used here, deliberately: the default is
    /// ALLOW, matching TypeScript, because a route that declares no
    /// `on_topic_auth` has said nothing about topics and the surface-level
    /// `messaging` flag is what gates access to the bus at all. Making this
    /// default-deny would mean every messaging route needed a hook to work,
    /// and the flag would stop meaning anything.
    async fn on_topic_auth(&self, _ctx: &TopicAuthContext<'_>) -> TopicAuthDecision {
        TopicAuthDecision::Allow { ttl_ms: None }
    }
}

/// Everything needed to serve.
///
/// ⚠ Takes typed values, never environment variables. The consumer reads its own
/// configuration — this mirrors the rule gatecast already follows and that
/// `gatecast-server` currently breaks by reading 21 variables of its own.
pub struct ServerOptions {
    pub port: u16,
    pub handlers: Vec<Arc<dyn RouteHandler>>,
    /// Named backends a handler may select.
    pub backends: std::collections::HashMap<String, crate::Backend>,
    /// Fallback for a route naming no backend.
    pub default_backend: crate::Backend,
    /// Path policy, auth-path policy and control endpoints.
    pub policy: Option<Arc<gatecast_core::pipeline::PolicySet>>,
    /// Where to send what this pipeline will not serve itself. `None` refuses.
    pub delegate: Option<crate::Backend>,
    /// Realtime messaging: connections, pub-sub, the peer mesh. `None` serves
    /// no realtime connections (a messaging route answers 501).
    pub control: Option<Arc<crate::control::ControlPlane>>,
    /// OIDC verification for routes declaring `auth: "oidc"` — admission, and
    /// the credential refreshes connections send later.
    pub oidc: Option<crate::auth::OidcSettings>,
    /// Networks whose callers are INTERNAL by provenance (CIDRs, `INTERNAL_CIDRS`)
    /// — what lets a backend publish (`{prefix}/publish`) with no connection.
    pub internal_cidrs: Vec<String>,
    /// Origins allowed to open a realtime connection (`allowedOrigins`); empty: any.
    pub allowed_origins: Vec<String>,
    /// Refuse a realtime request with no Origin header (`originRequired`).
    pub origin_required: bool,
    /// The named ways in — TypeScript's `surfaces`, any number, each with its
    /// own port, prefix, endpoints, `auth`, TLS opt-out and trust. Empty: one
    /// `main` surface on `port`. Resolved by
    /// `gatecast_core::surfaces::resolve_surfaces` (refusing what cannot mean
    /// anything); endpoints a surface does not list are DERIVED from what the
    /// handlers can do — messaging routes bring the browser endpoints and
    /// `callback`, a `pubsub` transport brings `publish`. A port other than
    /// `port` gets its own listener hosting only its control endpoints.
    ///
    /// ⚠ When `policy` is given whole, its own `surfaces` serve `port`; these
    /// still place the dedicated ports.
    pub surfaces: Vec<gatecast_core::surfaces::SurfaceConfig>,
    /// The cross-instance transport (`crate::pubsub::build`), attached to
    /// `control`, started once listening and stopped after the drain.
    pub pubsub: Option<Arc<dyn crate::pubsub::PubSubTransport>>,
    /// TypeScript's `callbackBaseUrl` — where other pods reach this one
    /// (the host application: `http://$POD_IP:$PORT`). A directed transport hands out
    /// callback URLs built on it.
    pub callback_base_url: Option<String>,
    /// The `internal` method's header names — TypeScript's `InternalAuthConfig`.
    pub internal_auth: crate::auth::InternalAuthConfig,
    /// Path allow/deny and auth-path rules — TypeScript's `allowPaths`,
    /// `denyPaths`, `authPaths`, `publicPaths`, `disabledPathStatus` and the
    /// server-wide `auth` default. Ignored when `policy` is given whole.
    pub paths: PathPolicyConfig,
    /// Handshake headers a connection keeps on its `ConnectionInfo` —
    /// TypeScript's `connectionMetadata.headers`. Nothing is kept unless named.
    pub connection_headers: Vec<String>,
    /// Set on every response (name, value) — ProxyConfig::response_headers,
    /// TypeScript's `responseHeaders`. Invalid names or values are refused at
    /// start rather than dropped.
    pub response_headers: Vec<(String, String)>,
    /// Terminate TLS here — TypeScript's `tls` option, client certificates
    /// included. A trusted surface inherits it.
    pub tls: Option<crate::tls::TlsOptions>,
    /// The `mtls` auth method — TypeScript's `MtlsConfig`.
    pub mtls: crate::auth::MtlsSettings,
    /// The `signed` auth method — TypeScript's `SignedConfig`. `None` refuses it.
    pub signed: Option<crate::auth::SignedSettings>,
    /// Who the client is behind trusted proxies (`docs/LIMITS.md` §1) —
    /// TypeScript's `clientAddress`. Default: the socket peer.
    pub client_address: gatecast_core::client_address::ClientAddressConfig,
    /// Server-wide IP lists (§6) — TypeScript's `allowCidrs` / `denyCidrs`.
    pub ip_list: Option<gatecast_core::ip_list::IpList>,
    /// Server-wide rate limits (§2), with their store (`rate_store::build`).
    /// The routes' own (`RouteHandler::limits`) are added to it.
    pub limiter: Option<crate::rate_store::RateLimiter>,
    /// Server-wide connection caps (§3).
    pub connection_caps: Option<gatecast_core::rate_limit::ConnectionCaps>,
    /// The server-wide session handoff, by host (`docs/SESSION.md`). Routes
    /// may have their own (`RouteHandler::session`).
    pub session: Option<crate::session::SessionConfig>,
    /// Serve the browser files without messaging — TypeScript's
    /// `browserTools`. Implied by any session.
    pub browser_tools: bool,
    /// The app's Redis, for replay's shared store (docs/REPLAY.md) —
    /// TypeScript's `pubsubConfig.redis`. `None`: replay keeps memory only.
    pub replay_redis: Option<crate::pubsub::RedisConfig>,
    /// Webhook intake — TypeScript's `webhooks` (`gatecast_core::webhooks`).
    /// Needs `control`; `None`: off.
    pub webhooks: Option<gatecast_core::webhooks::WebhookIntake>,
    /// Serve HTTP/3 over QUIC beside TCP, advertised with `Alt-Svc` on the
    /// TCP responses — TypeScript's `listener.http3` and its settings. Needs
    /// `tls` (the same material secures QUIC; there is no plaintext QUIC) and
    /// the `http3` feature; either missing refuses to start. `None`: off.
    pub http3: Option<Http3Settings>,
    /// A path prefix removed before forwarding, and from the path hooks see
    /// — TypeScript's `stripPrefix`. `None` (or empty): nothing is stripped.
    pub strip_prefix: Option<String>,
    /// A STUN listener (RFC 5389 Binding) on UDP — TypeScript's `stun`, so
    /// `peerMesh.iceServers` can name this deployment. Bound before serving
    /// (a bind failure is an error), closed after the drain. `None`: off.
    pub stun: Option<crate::stun::StunOptions>,
}

/// HTTP/3 over QUIC — TypeScript's `ListenerConfig` HTTP/3 fields
/// (`http3Port`, `http3BindPort`, `altSvcMaxAge`, `quicServerId`,
/// `quicConfigRotation`), with the same defaults.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Http3Settings {
    /// `http3Port`: the port advertised in `Alt-Svc` — where a client
    /// connects — and, unless `bind_port` says otherwise, the UDP port bound.
    /// Unset: 443 is advertised (warned about when the TCP port is not 443).
    pub port: Option<u16>,
    /// `http3BindPort`: the UDP port bound when a load balancer maps ports.
    pub bind_port: Option<u16>,
    /// `altSvcMaxAge`: how long a client may cache the advertisement (s). Default 86400.
    pub alt_svc_max_age: Option<u32>,
    /// `quicServerId`: behind an AWS NLB's QUIC listener, this target's server
    /// ID (base64 of 8 bytes, or `0x` + 16 hex) — docs/HTTP3.md. A bad one
    /// refuses to start.
    pub quic_server_id: Option<String>,
    /// `quicConfigRotation`: the QUIC-LB config rotation, 0–6. Default 0.
    pub quic_config_rotation: Option<u8>,
}

/// TypeScript's `DEFAULT_HTTPS_PORT`: advertised when `Http3Settings::port` is unset.
pub const DEFAULT_HTTP3_ADVERTISED_PORT: u16 = 443;
/// TypeScript's `DEFAULT_ALT_SVC_MAX_AGE`.
pub const DEFAULT_ALT_SVC_MAX_AGE: u32 = 86_400;

impl Http3Settings {
    /// The UDP port bound: `bind_port`, else `port`, else the TCP port's
    /// number. ⇄ TypeScript `http3BindPort`.
    pub fn bind_port(&self, tcp_port: u16) -> u16 {
        self.bind_port.or(self.port).unwrap_or(tcp_port)
    }

    /// The port `Alt-Svc` advertises.
    pub fn advertised_port(&self) -> u16 {
        self.port.unwrap_or(DEFAULT_HTTP3_ADVERTISED_PORT)
    }

    /// The `Alt-Svc` cache lifetime.
    pub fn alt_svc_max_age(&self) -> u32 {
        self.alt_svc_max_age.unwrap_or(DEFAULT_ALT_SVC_MAX_AGE)
    }
}

/// The path rules, typed — what the host application's `policy()` produces.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PathPolicyConfig {
    /// Once non-empty, a COMPLETE inventory: anything unlisted is refused —
    /// the kill switch that needs no deploy.
    pub allow_paths: Vec<String>,
    /// Beats `allow_paths`, always.
    pub deny_paths: Vec<String>,
    /// Paths that must authenticate even on a route that names no scheme.
    pub auth_paths: Vec<String>,
    /// Paths exempt from the server-wide scheme.
    pub public_paths: Vec<String>,
    /// Status for a refused path. Default 404.
    pub disabled_path_status: Option<u16>,
    /// The scheme `auth_paths` applies where a route names none — the
    /// server-wide `auth` option.
    pub default_auth: Option<String>,
}

fn refs(v: &[String]) -> Vec<&str> {
    v.iter().map(String::as_str).collect()
}

impl PathPolicyConfig {
    fn filter(&self) -> gatecast_core::paths::PathFilter {
        gatecast_core::paths::PathFilter::new(&refs(&self.allow_paths), &refs(&self.deny_paths), self.disabled_path_status.unwrap_or(404))
    }

    fn auth_paths(&self) -> gatecast_core::paths::AuthPathPolicy {
        gatecast_core::paths::AuthPathPolicy::new(&refs(&self.auth_paths), &refs(&self.public_paths))
    }
}

/// A route's `transcode` option: the OpenAPI spec as JSON text, and the
/// names, limit and direction TypeScript's `TranscodeOption` carries.
#[derive(Debug, Clone, Default)]
pub struct TranscodeOption {
    pub spec_json: String,
    /// gRPC clients and a REST backend (the default), or REST clients and a gRPC backend.
    pub expose: crate::transcode::Expose,
    pub package_name: Option<String>,
    pub service_name: Option<String>,
    pub max_body_bytes: Option<usize>,
}

/// The routes a set of handlers describes, for the router.
///
/// ⚠ A handler whose `should_handle` the Rust router cannot express is marked
/// `js_only`, exactly as a JavaScript route would be — so a Rust consumer that
/// writes an inexpressible matcher gets the same delegation, not a silent
/// mismatch.
pub fn routes_from(handlers: &[Arc<dyn RouteHandler>]) -> Vec<gatecast_core::route::Route> {
    handlers
        .iter()
        .map(|handler| {
            let mut route = gatecast_core::route::Route::new(handler.name(), handler.should_handle());
            route.backend = handler.backend().map(str::to_string);
            route.auth = handler.auth_selector();
            route.messaging = handler.messaging();
            route.by_reference = handler.by_reference();
            route.replay = handler.replay();
            route.protocols = handler.protocols();
            // Checked by `start_server` (`route_options::check_handlers`); a
            // list that does not parse here was refused there.
            route.ip = gatecast_core::ip_list::IpList::new(&handler.allow_cidrs(), &handler.deny_cidrs(), handler.name()).ok().flatten();
            route.limits = handler.limits();
            route.cors = handler.cors();
            route.log_upstream = handler.log_upstream();
            route
        })
        .collect()
}

/// Start a server from handlers written in Rust.
///
/// The Rust counterpart of `startServer(options)`. Returns once the listener is
/// BOUND — a port clash is an error the caller can act on, not something
/// discovered milliseconds later by a request that goes nowhere — and serves
/// until `shutdown` resolves.
///
/// ⚠ Hooks run in-process with no boundary crossing. That is the whole point:
/// the 11.5–26µs a JavaScript hook costs from Rust (increment 17) is what made
/// per-hook delegation unviable, and it disappears when the handler is Rust.
pub async fn start_server(
    options: ServerOptions,
    shutdown: impl std::future::Future<Output = ()> + Send,
) -> std::io::Result<()> {
    let handlers: Vec<Arc<dyn RouteHandler>> = options.handlers;
    // `transcode` options compile before anything listens.
    let mut transcodes = std::collections::HashMap::new();
    for handler in &handlers {
        if let Some(option) = handler.transcode() {
            let compiled = crate::transcode::compile_transcode(
                handler.name(),
                &option.spec_json,
                option.package_name,
                option.service_name,
                option.max_body_bytes,
            )
            .map_err(std::io::Error::other)?
            .with_expose(option.expose);
            transcodes.insert(handler.name().to_string(), Arc::new(compiled));
        }
    }
    let mut graphql = std::collections::HashMap::new();
    for handler in &handlers {
        if let Some(option) = handler.graphql() {
            let policy = gatecast_core::graphql::GuardPolicy::from_json(&option)
                .map_err(|why| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("route {:?}: {why}", handler.name())))?;
            graphql.insert(handler.name().to_string(), Arc::new(policy));
        }
    }
    let invalid = |why: String| std::io::Error::new(std::io::ErrorKind::InvalidInput, why);

    // Which surface hosts which endpoint: the shared resolution, so this
    // cannot drift from TypeScript's `resolveSurfaces`. What the handlers can
    // do decides which endpoints exist at all.
    use gatecast_core::surfaces as surfaces_mod;
    let capabilities = surfaces_mod::RouteCapabilities {
        messaging: handlers.iter().any(|h| h.messaging()),
        pubsub: options.pubsub.is_some(),
        // The served script is also the session and diagnose tools. ⇄ TypeScript.
        browser_tools: options.browser_tools || options.session.is_some() || handlers.iter().any(|h| h.session().is_some()),
    };
    let resolved = surfaces_mod::resolve_surfaces(&surfaces_mod::ResolveSurfacesInput {
        surfaces: &options.surfaces,
        proxy_port: options.port,
        default_name: None,
        capabilities: Some(capabilities),
    })
    .map_err(invalid)?;
    for warning in surfaces_mod::warn_about_surfaces(&resolved, "gatecast-proxy") {
        gatecast_core::dp_warn!("{warning}");
    }
    let elsewhere = |port: u16| -> Vec<surfaces_mod::ResolvedSurface> {
        resolved.iter().filter(|s| s.port != port).cloned().collect()
    };
    let proxy_surface = resolved.iter().find(|s| s.proxy);

    let policy = options.policy.unwrap_or_else(|| {
        Arc::new(gatecast_core::pipeline::PolicySet {
            filter: options.paths.filter(),
            auth_paths: options.paths.auth_paths(),
            router: gatecast_core::route::Router::new(routes_from(&handlers)),
            surfaces: surfaces_mod::surfaces_on(&resolved, options.port),
            default_method: options.paths.default_auth.clone(),
        })
    });

    let mut config = crate::ProxyConfig::new(options.default_backend);
    config.policy = Some(policy);
    config.backends = options.backends;
    config.delegate = options.delegate;
    config.handlers = handlers;
    config.control = options.control;
    config.oidc = options.oidc;
    config.internal_cidrs = gatecast_core::net::expand_rules(&options.internal_cidrs);
    config.origin_policy =
        gatecast_core::origins::OriginPolicy::new(&options.allowed_origins, options.origin_required);
    // The PROXYING surface's identity, for route admission — and whether this
    // port proxies at all (a proxying surface on another port is refused by
    // `resolve_surfaces`).
    if let Some(surface) = proxy_surface {
        config.surface_name = surface.name.clone();
        config.surface_trusted = surface.trusted;
    }
    config.serves_proxy = proxy_surface.is_some_and(|s| s.port == options.port);
    config.elsewhere = elsewhere(options.port);
    config.callback_base_url = options.callback_base_url.clone();
    config.internal_auth = options.internal_auth.clone();
    config.connection_headers = options.connection_headers.iter().map(|h| h.to_ascii_lowercase()).collect();
    config.response_headers = options
        .response_headers
        .iter()
        .map(|(name, value)| {
            let header = http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("response header name {name:?} is not valid")))?;
            let value = http::HeaderValue::from_str(value)
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("response header {name} value is not valid")))?;
            Ok((header, value))
        })
        .collect::<std::io::Result<Vec<_>>>()?;
    config.mtls = options.mtls.clone();
    if options.webhooks.is_some() && config.control.is_none() {
        return Err(invalid("webhooks need a control plane (`control`), which carries the publish".into()));
    }
    config.webhooks = options.webhooks.map(Arc::new);
    config.signed = options.signed.clone();
    // The limits, IP lists and session handoff: the server's, and each
    // route's own (`route_options`), checked before anything listens.
    for handler in &config.handlers {
        gatecast_core::ip_list::IpList::new(&handler.allow_cidrs(), &handler.deny_cidrs(), handler.name())
            .map_err(|why| invalid(format!("route {:?}: {why}", handler.name())))?;
    }
    let session_prefix = proxy_surface.map_or(gatecast_core::surfaces::DEFAULT_PREFIX, |s| s.prefix.as_str()).to_string();
    let session_path = format!("{session_prefix}/session");
    let by_name: std::collections::HashMap<String, Arc<dyn RouteHandler>> = config.handlers.iter().map(|h| (h.name().to_string(), Arc::clone(h))).collect();
    let routes = config.policy.as_ref().map(|p| p.router.routes().to_vec()).unwrap_or_default();
    let route_options = crate::route_options::compile(&routes, &session_path, |name| by_name.get(name).and_then(|h| h.session()))
        .map_err(invalid)?;
    let mut server_session = options.session;
    if let Some(session) = server_session.as_mut() {
        session.path = session_path.clone();
    }
    if (server_session.is_some() || !route_options.sessions.is_empty()) && proxy_surface.is_some_and(|s| s.trusted) {
        return Err(invalid("session: the surface is trusted; the session endpoint is refused there (docs/SESSION.md)".into()));
    }
    config.session_cookie = crate::route_options::session_cookie(server_session.as_ref(), &route_options).map_err(invalid)?;
    config.session = server_session.map(Arc::new);
    config.route_sessions = route_options.sessions;
    config.route_caps = route_options.caps;
    config.client_address = options.client_address.clone();
    config.ip_list = options.ip_list.clone();
    config.limiter = match options.limiter {
        Some(limiter) => Some(Arc::new(limiter.with_limits(route_options.rate).map_err(invalid)?)),
        None if !route_options.rate.is_empty() => Some(Arc::new(crate::rate_store::RateLimiter::local(
            gatecast_core::rate_limit::Limiter::new(route_options.rate).map_err(invalid)?,
        ))),
        None => None,
    };
    if let Some(caps) = options.connection_caps {
        config.connection_caps = Arc::new(caps);
    }
    config.transcodes = transcodes;
    config.graphql = graphql;
    // TypeScript's `stripPrefix`: removed before forwarding and from the path
    // hooks see (`ProxyConfig::strip_prefix`).
    config.strip_prefix = options.strip_prefix.clone().unwrap_or_default();
    if let Some(tls) = &options.tls {
        let reloading = crate::tls::ReloadingTls::new(tls.clone()).map_err(|e| invalid(e.to_string()))?;
        let built = reloading.current();
        config.tls = Some(built.config);
        config.client_certs = built.client_certs;
        reloading.watch(crate::tls::RELOAD_INTERVAL);
        config.tls_reload = Some(reloading);
    }
    // HTTP/3: bound before anything serves (a clash is an error), advertised
    // on every TCP response. ⇄ TypeScript `startServer`'s `listener.http3`.
    let http3 = match &options.http3 {
        None => None,
        // `.map(Some)`, not `Some(…?)`: without the `http3` feature the bound
        // listener is `Infallible`, and wrapping it by hand is unreachable code.
        Some(settings) => bind_http3(settings, options.port, options.tls.as_ref(), config.tls_reload.as_ref()).map(Some).map_err(invalid)?,
    };
    if let (Some(settings), Some(_)) = (&options.http3, &http3) {
        config.advertise_h3_port = Some(settings.advertised_port());
        config.alt_svc_max_age = settings.alt_svc_max_age();
        if settings.port.is_none() && options.port != DEFAULT_HTTP3_ADVERTISED_PORT {
            gatecast_core::dp_warn!(
                "gatecast-proxy: advertising HTTP/3 on :{DEFAULT_HTTP3_ADVERTISED_PORT} (the default) while listening on :{}. \
                 Alt-Svc carries the port CLIENTS connect to, not the one this process binds, so this is right behind a \
                 load balancer publishing 443 and WRONG otherwise — set Http3Settings::port to silence this.",
                options.port
            );
        }
    }
    // STUN: bound before serving, closed after the drain.
    let stun = match &options.stun {
        None => None,
        Some(stun) => {
            let server = crate::stun::start(stun).await?;
            gatecast_core::dp_info!("gatecast-proxy: STUN listening on udp/{}", server.port());
            Some(server)
        }
    };
    // Connection URLs name the surface that serves them: its prefix, and its
    // port when it has one of its own (TypeScript's `deriveControlUrls`).
    let callback_surface = surfaces_mod::surface_for(&resolved, "callback");
    let message_surface = surfaces_mod::surface_for(&resolved, "message");
    config.callback_port = callback_surface.filter(|s| s.dedicated).map(|s| s.port);
    config.message_port = message_surface.filter(|s| s.dedicated).map(|s| s.port);
    if let Some(control) = &config.control {
        control.set_publish_path(&format!(
            "{}/publish",
            surfaces_mod::surface_for(&resolved, "publish").map_or(surfaces_mod::DEFAULT_PREFIX, |s| s.prefix.as_str())
        ));
        control.set_prefixes(
            callback_surface.map_or(surfaces_mod::DEFAULT_PREFIX, |s| s.prefix.as_str()),
            message_surface.map_or(surfaces_mod::DEFAULT_PREFIX, |s| s.prefix.as_str()),
        );
    }
    if let Some(control) = &config.control {
        let routes = config.policy.as_ref().map(|policy| policy.router.routes()).unwrap_or(&[]);
        let redis = options.replay_redis.as_ref().and_then(|r| r.url.as_deref().map(|url| (url, r.key_prefix.as_deref())));
        if let Some(replay) = crate::replay::Replay::from_routes(routes, control.instance_id(), redis) {
            replay.warm();
            control.set_replay(replay);
        }
    }
    let transport = match (&options.pubsub, &config.control) {
        (Some(transport), Some(control)) => Some((Arc::clone(transport), control.attach_transport(Arc::clone(transport)))),
        (Some(transport), None) => {
            gatecast_core::dp_warn!("gatecast-proxy: pub-sub transport {} ignored — no control plane (messaging is off)", transport.name());
            None
        }
        _ => None,
    };

    // A listener per dedicated port, hosting ONLY its surfaces' control
    // endpoints — anything else there is 404.
    let mut dedicated = Vec::new();
    for port in surfaces_mod::dedicated_ports(&resolved) {
        let on = surfaces_mod::surfaces_on(&resolved, port);
        let mut listener = crate::ProxyConfig::new(config.backend.clone());
        listener.policy = Some(Arc::new(gatecast_core::pipeline::PolicySet {
            // A path that is off is off for every entry point.
            filter: options.paths.filter(),
            auth_paths: gatecast_core::paths::AuthPathPolicy::default(),
            router: gatecast_core::route::Router::new(Vec::new()),
            surfaces: on.clone(),
            default_method: None,
        }));
        listener.serves_proxy = false;
        listener.elsewhere = elsewhere(port);
        listener.control = config.control.clone();
        listener.oidc = config.oidc.clone();
        listener.jwks = Arc::clone(&config.jwks);
        listener.internal_cidrs = config.internal_cidrs.clone();
        listener.internal_auth = config.internal_auth.clone();
        listener.mtls = config.mtls.clone();
        // A surface may opt out — an internal, ClusterIP-only port gains
        // little from TLS and would need a certificate naming an in-cluster host.
        if !on.iter().any(|s| s.tls == Some(false)) {
            listener.tls = config.tls.clone();
            listener.client_certs = config.client_certs.clone();
            listener.tls_reload = config.tls_reload.clone();
        }
        dedicated.push(crate::HttpServer::bind_any(port, listener).await?);
    }
    // One configuration for TCP and QUIC, so HTTP/3 cannot serve something
    // other than what TCP advertises it for.
    let shared = Arc::new(config);
    let server = crate::HttpServer::bind_any_shared(options.port, Arc::clone(&shared)).await?;
    // Started once listening, as TypeScript does. A transport that cannot
    // start leaves this pod serving its own subscribers — loud, not fatal.
    if let Some((transport, ctx)) = &transport {
        if let Err(why) = transport.start(ctx).await {
            gatecast_core::dp_error!("gatecast-proxy: pub-sub transport {} failed to start: {why}", transport.name());
        }
    }
    // One signal, every listener drains — TCP, the dedicated ports and QUIC
    // on one schedule.
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let wait = |mut rx: tokio::sync::watch::Receiver<bool>| async move {
        let _ = rx.wait_for(|stop| *stop).await;
    };
    let mut listeners = tokio::task::JoinSet::new();
    for listener in dedicated {
        listeners.spawn(listener.serve_until(wait(stopped.clone())));
    }
    serve_http3(http3, &shared, &mut listeners, wait(stopped.clone()));
    tokio::join!(
        async move {
            shutdown.await;
            let _ = stop.send(true);
        },
        server.serve_until(wait(stopped)),
    );
    while listeners.join_next().await.is_some() {}
    if let Some((transport, ctx)) = &transport {
        transport.stop(ctx).await;
    }
    drop(stun);
    Ok(())
}

/// The QUIC listener `start_server` serves, bound.
#[cfg(feature = "http3")]
type BoundHttp3 = gatecast_http3::Http3Server;
#[cfg(not(feature = "http3"))]
type BoundHttp3 = std::convert::Infallible;

/// Bind the QUIC listener: the TLS material `tls` names, QUIC-LB connection
/// IDs when asked, renewals followed through the TCP listener's reload.
#[cfg(feature = "http3")]
fn bind_http3(
    settings: &Http3Settings,
    tcp_port: u16,
    tls: Option<&crate::tls::TlsOptions>,
    reload: Option<&Arc<crate::tls::ReloadingTls>>,
) -> Result<BoundHttp3, String> {
    // ⚠ Fatal: HTTP/3 MANDATES TLS — there is no plaintext QUIC — and starting
    // without it would advertise a listener that is not there.
    let Some(tls) = tls else {
        return Err("http3 requires TLS material (tls: cert and key): HTTP/3 mandates TLS and there is no plaintext QUIC to fall back to.".into());
    };
    let pem = |value: &str| crate::tls::read_pem(value);
    let (certs, key) = crate::tls::parse_pem_pair(&pem(&tls.cert)?, &pem(&tls.key)?)?;
    let quic_lb = match settings.quic_server_id.as_deref().filter(|id| !id.trim().is_empty()) {
        None => None,
        Some(id) => Some(
            gatecast_http3::QuicLb::parse_server_id(id)
                .and_then(|sid| gatecast_http3::QuicLb::new(sid, settings.quic_config_rotation.unwrap_or(0)))
                .map_err(|why| format!("http3.quic_server_id: {why}"))?,
        ),
    };
    let bind = settings.bind_port(tcp_port);
    let h3 = gatecast_http3::Http3Server::bind_any_with(bind, certs, key, gatecast_http3::Http3Options { quic_lb })
        .map_err(|why| format!("HTTP/3 failed to bind udp/{bind}: {why}"))?;
    // A renewal reaches QUIC as it reaches TCP: the same files, polled.
    if let Some(reload) = reload {
        let certificates = h3.certificate_handle();
        reload.follow(Box::new(move |cert, key| {
            let (certs, key) = crate::tls::parse_pem_pair(cert, key)?;
            certificates.set(certs, key).map_err(|e| e.to_string())
        }));
    }
    gatecast_core::dp_info!(
        "gatecast-proxy: HTTP/3 listening on udp/{}, advertised in Alt-Svc as :{}{}",
        h3.local_addr().port(),
        settings.advertised_port(),
        if settings.quic_server_id.is_some() { " (QUIC-LB connection IDs)" } else { "" }
    );
    Ok(h3)
}

#[cfg(not(feature = "http3"))]
fn bind_http3(
    _settings: &Http3Settings,
    _tcp_port: u16,
    _tls: Option<&crate::tls::TlsOptions>,
    _reload: Option<&Arc<crate::tls::ReloadingTls>>,
) -> Result<BoundHttp3, String> {
    Err("http3 is set but this build of gatecast-proxy has no `http3` feature".into())
}

/// Serve the bound QUIC listener until `stopped`, draining on TCP's schedule.
#[cfg(feature = "http3")]
fn serve_http3(
    h3: Option<BoundHttp3>,
    config: &Arc<crate::ProxyConfig>,
    listeners: &mut tokio::task::JoinSet<()>,
    stopped: impl std::future::Future<Output = ()> + Send + 'static,
) {
    if let Some(h3) = h3 {
        let handler = Arc::new(crate::H3Proxy::shared(Arc::clone(config)));
        listeners.spawn(h3.serve_with_shutdown(handler, stopped, gatecast_http3::DrainOptions::default()));
    }
}

#[cfg(not(feature = "http3"))]
fn serve_http3(
    h3: Option<BoundHttp3>,
    _config: &Arc<crate::ProxyConfig>,
    _listeners: &mut tokio::task::JoinSet<()>,
    _stopped: impl std::future::Future<Output = ()> + Send + 'static,
) {
    if let Some(never) = h3 {
        match never {}
    }
}

/// What `on_message` sees — TypeScript's `ClientMessageContext`.
#[derive(Debug, Clone)]
pub struct ClientMessageContext {
    pub connection_id: String,
    pub body: bytes::Bytes,
    /// Lower-case names.
    pub headers: Vec<(String, String)>,
}

/// What `on_message` may change — TypeScript's `ClientMessageResult`.
/// `None` fields keep their value.
#[derive(Debug, Clone, Default)]
pub struct MessageOverride {
    /// The SSE message endpoint only: act on a different connection.
    pub connection_id: Option<String>,
    pub body: Option<bytes::Bytes>,
    pub headers: Option<Vec<(String, String)>>,
    /// A named backend.
    pub backend: Option<String>,
    pub path: Option<String>,
    pub method: Option<String>,
}

/// Server-wide hooks — TypeScript's `onClientConnect`, `onClientDisconnect`,
/// `onClientSubscribe`, `onClientUnsubscribe`, `onClientPublish` and
/// `onPublish` server options.
/// Set with `ControlPlane::set_server_hooks`. All run off the request path.
#[async_trait::async_trait]
pub trait ServerHooks: Send + Sync {
    /// A realtime connection opened, on any route — after the route's own
    /// `on_connected` (TypeScript's `onClientConnect`).
    async fn on_client_connect(&self, _info: &ConnectionInfo) {}
    /// A realtime connection closed, on any route — after the route's own
    /// `on_disconnected`, so after its disconnect delay (`onClientDisconnect`).
    async fn on_client_disconnect(&self, _info: &ConnectionInfo) {}
    /// A client subscribed (after authorization).
    async fn on_client_subscribe(&self, _topic: &str, _info: &ConnectionInfo) {}
    /// A client unsubscribed.
    async fn on_client_unsubscribe(&self, _topic: &str, _info: &ConnectionInfo) {}
    /// A client published — the message as the client sent it.
    async fn on_client_publish(&self, _message: &gatecast_core::json::Map, _info: &ConnectionInfo) {}
    /// WRAPS the transport for a client publish: call `next.run()` to send
    /// it to other instances, or don't. Mesh signals never come here — they
    /// are routing, and this hook is for content that may be stored.
    async fn on_publish(&self, _topic: &str, _message: &gatecast_core::json::Map, next: PublishNext) {
        next.run().await
    }
}

/// The transport publish `on_publish` decides about.
pub struct PublishNext(pub(crate) std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>);

impl PublishNext {
    pub async fn run(self) {
        self.0.await
    }
}

