//! The request path as MODULES — the Rust half of `gatecast/src/stages.ts`.
//!
//! ```text
//!   ┌─────────┬───────────┬───────┬─────────┐
//!   │ respond │ authorize │ hooks │ forward │   → request phase
//!   └─────────┴───────────┴───────┴─────────┘
//!        ▲ response phase runs in REVERSE, so `respond` — first in, last out —
//!          builds the reply from whatever the unwind leaves in `ctx.response`.
//! ```
//!
//! ⚠ Same array, same order, same provenance rule as the TypeScript half.
//! `respond` is FIRST so its response phase runs LAST: every exit — a 401 from
//! `authorize`, a hook's own `Respond`, a 503 the forwarder classified, a
//! streamed 200 — leaves through it. `hooks.on_response` runs only over a
//! response from LATER in the array (`responded_by == "forward"`), never over
//! one its own `on_request` produced.
//!
//! ⚠ COMPILED once per route (`compiled.rs`), as the TypeScript stages are —
//! never per request. A module holds only what the configuration gave it;
//! everything about one request reaches it through the context: its data,
//! [`Context::locals`] for state kept between the two phases, and the
//! engine-local [`RequestHandle`] for the host calls — the request body
//! stream (not marshallable), the reply slot, the client path, the auth
//! selector, the HTTP client. Where TypeScript's `respond` calls
//! `ctx.request.deliver`, here delivery is hyper returning the response — so
//! `respond` builds it into the handle and [`RequestHandle::take_reply`] hands
//! it over. The `Module` trait is shared with every other module, which is
//! what lets a Rust handler's hooks sit in the same array as these.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http::{HeaderMap, Method, Response, StatusCode};
use http_body_util::{BodyExt, Full};

use crate::handler::{hook, RouteHandler};
use crate::module::{BodySource, Context, Engine, Flow, Module, ResponseParts};
use crate::{Backend, HttpClient, ProxyBody, ProxyConfig, UpstreamBody};

/// The name `forward` reports itself under — what `hooks` gates on.
pub const FORWARD: &str = "forward";

/// The request body, shared between the context (a module may READ it) and
/// the forwarder (which STREAMS it if nobody did).
///
/// ⚠ The same decision as the TypeScript `lazyBody`: read on first ask, and
/// once read the request can no longer stream, so the forwarder sends bytes.
/// Taken by whichever side gets there first — the body is a stream and exists
/// once.
pub struct SharedBody {
    inner: Mutex<Option<UpstreamBody>>,
}

impl SharedBody {
    pub fn new(body: UpstreamBody) -> Arc<Self> {
        Arc::new(SharedBody {
            inner: Mutex::new(Some(body)),
        })
    }

    fn take(&self) -> Option<UpstreamBody> {
        self.inner.lock().ok().and_then(|mut slot| slot.take())
    }
}

#[async_trait::async_trait]
impl BodySource for SharedBody {
    async fn read(&self) -> std::io::Result<Bytes> {
        let Some(body) = self.take() else {
            return Ok(Bytes::new());
        };
        body.collect()
            .await
            .map(|collected| collected.to_bytes())
            .map_err(|err| std::io::Error::other(err.to_string()))
    }
}

// ── the request handle ───────────────────────────────────────────────────────

/// One request's host calls — engine-local, never marshalled. ⇄ TypeScript
/// `RequestHandle` (`NodeRequest` in `proxy.ts`).
///
/// ⚠ What a compiled module would otherwise have closed over per request:
/// the body stream, the reply slot, the router's choices. It is DATA the
/// listener fills in and host facilities the modules call — no closures — so
/// a module in another engine can be given the same calls without it.
pub struct RequestHandle {
    /// The configuration this listener serves.
    pub config: Arc<ProxyConfig>,
    pub client: HttpClient,
    /// The request body, shared with the context's lazy body: `forward`
    /// streams it if no module read it.
    pub body: Arc<SharedBody>,
    /// The path the CLIENT sent, before `strip_prefix` — what rejection
    /// lines name and rate-limit `paths` match.
    pub client_path: String,
    /// How the router said to authenticate this request; `None`: not at all.
    pub selector: Option<gatecast_core::auth::AuthSelector>,
    /// The backend the router chose, and its configured name when it has one
    /// (discovery is keyed by it). A module overrides it through `ctx.backend`.
    pub backend: Backend,
    pub backend_name: Option<String>,
    /// Set only while the debug lines are on.
    pub(crate) trace: Option<ForwardTrace>,
    /// Where `forward` leaves an upstream body it is still streaming.
    stream: Option<Arc<Mutex<Option<ProxyBody>>>>,
    /// What `respond` built.
    reply: Option<Response<ProxyBody>>,
}

impl RequestHandle {
    pub fn new(config: Arc<ProxyConfig>, client: HttpClient, body: Arc<SharedBody>, client_path: String, backend: Backend) -> Self {
        RequestHandle {
            config,
            client,
            body,
            client_path,
            selector: None,
            backend,
            backend_name: None,
            trace: None,
            stream: None,
            reply: None,
        }
    }

    /// The reply, once the pipeline has run. A pipeline that produced no
    /// response is a broken pipeline, not a broken request — say so.
    pub fn take_reply(&mut self) -> Response<ProxyBody> {
        self.reply.take().unwrap_or_else(|| {
            crate::error_response(StatusCode::INTERNAL_SERVER_ERROR, "pipeline finished without a response")
        })
    }
}

// ── respond ──────────────────────────────────────────────────────────────────

/// Build the reply from `ctx.response` into the request handle — the ONLY
/// module that does.
pub struct RespondModule;

impl RespondModule {
    pub fn new() -> Arc<Self> {
        Arc::new(RespondModule)
    }
}

#[async_trait::async_trait]
impl Module for RespondModule {
    fn name(&self) -> &str {
        "respond"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    fn has_response_phase(&self) -> bool {
        true
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::Next
    }
    async fn on_response(&self, ctx: &mut Context) -> Flow {
        let Some(parts) = ctx.response.take() else {
            return Flow::Next;
        };
        // ⚠ Buffer XOR stream, never both — see `ResponseParts.body`. A body a
        // module holds wins; otherwise the forwarder's stream, if there is one.
        let Some(handle) = ctx.request.as_mut() else { return Flow::Next };
        let body: ProxyBody = match (parts.body, parts.trailers) {
            // A held body with trailers — native gRPC's message, then grpc-status.
            (Some(bytes), Some(trailers)) => Full::new(bytes)
                .map_err(|never| match never {})
                .with_trailers(async move { Some(Ok(trailers)) })
                .boxed(),
            (Some(bytes), None) => Full::new(bytes).map_err(|never| match never {}).boxed(),
            (None, _) => handle
                .stream
                .as_ref()
                .and_then(|stream| stream.lock().ok().and_then(|mut slot| slot.take()))
                .unwrap_or_else(|| {
                    Full::new(Bytes::new())
                        .map_err(|never| match never {})
                        .boxed()
                }),
        };
        let mut response = Response::builder().status(parts.status);
        if let Some(map) = response.headers_mut() {
            *map = parts.headers;
        }
        handle.reply = Some(response.body(body).expect("response builds"));
        Flow::Next
    }
}

// ── authorize ────────────────────────────────────────────────────────────────

/// Establish who is calling, and refuse if the route's selector says no.
///
/// Records the principal on the context and nothing else — asserting it
/// upstream is `forward`'s job, in both runtimes.
///
/// The selector comes from the request handle — the router chooses it per
/// request (a path's auth verdict can change it) — so the module is in every
/// routed pipeline, as TypeScript's `authorize` is, and passes a request the
/// router chose no authentication for.
pub struct AuthModule {
    /// The route's name, for the rejection line.
    route: Option<String>,
}

impl AuthModule {
    pub fn new() -> Arc<Self> {
        Arc::new(AuthModule { route: None })
    }

    /// As [`AuthModule::new`], naming the route in the rejection line.
    pub fn for_route(route: String) -> Arc<Self> {
        Arc::new(AuthModule { route: Some(route) })
    }

    fn log_rejection(&self, ctx: &Context, status: StatusCode, refusal: gatecast_core::rejection_log::Refusal) {
        // The path the client sent (before `stripPrefix`), when the listener said.
        let path = ctx.request.as_ref().map_or(ctx.path.as_str(), |h| h.client_path.as_str());
        crate::log::rejected(status, refusal, gatecast_core::rejection_log::Kind::Http, &ctx.method, path, self.route.as_deref());
    }
}

#[async_trait::async_trait]
impl Module for AuthModule {
    fn name(&self) -> &str {
        "authorize"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    /// A request the router chose no authentication for passes without the
    /// async path's allocation.
    fn on_request_sync(&self, ctx: &mut Context) -> Option<Flow> {
        ctx.request.as_ref().is_none_or(|h| h.selector.is_none()).then_some(Flow::Next)
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        use crate::auth::Outcome;
        let Some(handle) = ctx.request.as_ref() else { return Flow::Next };
        let Some(selector) = handle.selector.as_ref() else { return Flow::Next };
        let config = &handle.config;
        let required = selector.required;
        let headers: Vec<(String, String)> = ctx
            .headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_ascii_lowercase(),
                    value.to_str().unwrap_or("").to_string(),
                )
            })
            .collect();
        let remote = ctx.peer.map(|p| p.ip().to_string());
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
            selector,
            &connection,
            config.oidc.as_ref(),
            &config.jwks,
            &ctx.path,
            &headers,
            crate::auth::now_secs(),
        )
        .await;
        let i = crate::telemetry::instruments();
        // Optional (`required: false`): nothing verified — rejected or
        // unavailable alike — admits the caller anonymously, as TypeScript's
        // registry does. Only a method this pipeline cannot run still answers.
        if !required
            && matches!(outcome, Outcome::Rejected(_) | Outcome::Unavailable(_))
        {
            return Flow::Next;
        }
        match &outcome {
            Outcome::Authenticated(_) => i.http_authorized.add(1, &[]),
            Outcome::Rejected(_) => {
                i.http_unauthorized.add(1, &[]);
                crate::telemetry::record_refusal(crate::telemetry::Refusal::Unauthorized);
            }
            _ => {}
        }
        match outcome {
            Outcome::Authenticated(principal) => {
                // The verified claims travel WITH the id — the old path kept
                // only the id and told hooks the claims were `{}`.
                ctx.principal = Some(*principal);
                Flow::Next
            }
            // ⚠ One body for every rejection — the reason goes to the log,
            // where an operator needs it, never to a caller tuning a forgery
            // one field at a time. `Reject` is materialized that way; the
            // rejection line is this module's own (`materialize` skips it).
            Outcome::Rejected(why) => {
                self.log_rejection(ctx, StatusCode::UNAUTHORIZED, why.refusal);
                Flow::reject(StatusCode::UNAUTHORIZED, why.to_string())
            }
            // ⚠ 503, not 401. Nothing was checked, so nothing failed — and a
            // caller told their valid token is invalid will go and reset a
            // password that is fine. Not a refusal, so not a `Reject`.
            Outcome::Unavailable(why) => {
                gatecast_core::dp_error!("gatecast-proxy: auth unavailable: {why}");
                self.log_rejection(
                    ctx,
                    StatusCode::SERVICE_UNAVAILABLE,
                    gatecast_core::rejection_log::Refusal::new(gatecast_core::rejection_log::Reason::AuthUnavailable),
                );
                json_respond(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "authentication is temporarily unavailable",
                )
            }
            Outcome::Unsupported(why) => json_respond(StatusCode::NOT_IMPLEMENTED, &why),
        }
    }
}

// ── hooks ────────────────────────────────────────────────────────────────────

/// A Rust handler's hooks, in the array — no boundary crossing.
pub struct HookModule {
    handler: Arc<dyn RouteHandler>,
}

impl HookModule {
    pub fn new(handler: Arc<dyn RouteHandler>) -> Arc<Self> {
        Arc::new(HookModule { handler })
    }
}

#[async_trait::async_trait]
impl Module for HookModule {
    fn name(&self) -> &str {
        "hooks"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    fn has_response_phase(&self) -> bool {
        self.handler.hook_mask() & hook::RESPONSE != 0
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        if self.handler.hook_mask() & hook::REQUEST == 0 {
            return Flow::Next;
        }
        // Timed by the pipeline (`proxy.pipeline.module.duration`,
        // module="hooks"), which supersedes the stage series for hooks.
        self.handler.on_request(ctx).await
    }
    async fn on_response(&self, ctx: &mut Context) -> Flow {
        // ⚠ Only over a response from LATER in the pipeline. A response this
        // handler's own `on_request` produced is delivered as written.
        if ctx.responded_by.as_deref() != Some(FORWARD) {
            return Flow::Next;
        }
        self.handler.on_response(ctx).await
    }
}

// ── forward ──────────────────────────────────────────────────────────────────

/// The backend that answered a request — `host[:port]`, then ` (ip:port)`
/// when the connection's own address differs — carried on the response to the
/// `completed` debug line. ⇄ TypeScript `noteUpstream` / `upstreamOf`.
#[derive(Clone, Debug)]
pub(crate) struct AnsweredBy(pub String);

/// What the forwarder's debug lines need, built only while they are on.
pub(crate) struct ForwardTrace {
    /// The URL as routing left it — TypeScript's `req.url` in the `forwarding` line.
    url: String,
    /// Where the forwarder leaves [`AnsweredBy`] for the listener.
    pub answered: Arc<Mutex<Option<String>>>,
}

impl ForwardTrace {
    pub fn new(url: String) -> Self {
        ForwardTrace { url, answered: Arc::default() }
    }
}

/// Send the request upstream and put the backend's answer in `ctx.response`.
///
/// Always produces a response — the backend's, or a classified failure from
/// `forward_upstream` — and always with provenance `"forward"`, which is what
/// the response hook keys on. The upstream body is left STREAMING in the
/// handle's slot `respond` reads, never held in the context. The backend, the
/// body stream, the client and the configuration come from the request
/// handle; the module holds only the route's `logUpstream`.
pub struct ForwardModule {
    /// The route's name and its `logUpstream`, when it has one.
    upstream_log: Option<(String, Arc<gatecast_core::upstream_log::UpstreamLog>)>,
}

impl ForwardModule {
    pub fn new(upstream_log: Option<(String, Arc<gatecast_core::upstream_log::UpstreamLog>)>) -> Arc<Self> {
        Arc::new(ForwardModule { upstream_log })
    }
}

/// The backend a request goes to: the router's choice, or the one a module
/// picked by ASSIGNING `ctx.backend`. An unknown name is fatal here, not
/// earlier — the hook may have answered without one.
pub(crate) fn chosen_backend(ctx: &Context, handle: &RequestHandle) -> Result<(Backend, Option<String>), String> {
    match ctx.backend.as_deref() {
        Some(picked) if Some(picked) != handle.backend_name.as_deref() => match handle.config.backends.get(picked) {
            Some(found) => Ok((found.clone(), Some(picked.to_string()))),
            None => Err(format!("Unknown backend: {picked}")),
        },
        _ => Ok((handle.backend.clone(), handle.backend_name.clone())),
    }
}

#[async_trait::async_trait]
impl Module for ForwardModule {
    fn name(&self) -> &str {
        FORWARD
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let Some(handle) = ctx.request.as_ref() else {
            return json_respond(StatusCode::INTERNAL_SERVER_ERROR, "no request to forward");
        };
        let (backend, name) = match chosen_backend(ctx, handle) {
            Ok(chosen) => chosen,
            Err(message) => return json_respond(StatusCode::BAD_GATEWAY, &message),
        };

        // ⚠ ONE question: was the body read OR replaced? Either way the request
        // can no longer stream, so it is sent as bytes. Otherwise the stream
        // goes upstream untouched — the point of the lazy body.
        let body = if ctx.body_was_read() {
            let bytes = ctx.body().await.unwrap_or_default();
            ctx.headers
                .insert(http::header::CONTENT_LENGTH, bytes.len().into());
            ctx.headers.remove(http::header::TRANSFER_ENCODING);
            crate::UpstreamRequestBody::Buffered(bytes)
        } else {
            crate::UpstreamRequestBody::Streamed(handle.body.take().unwrap_or_else(|| {
                Full::new(Bytes::new())
                    .map_err(|never| match never {})
                    .boxed()
            }))
        };

        let mut builder = http::Request::builder()
            .method(ctx.method.clone())
            .uri(ctx.path.as_str());
        if let Some(map) = builder.headers_mut() {
            *map = ctx.headers.clone();
        }
        let Ok(request) = builder.body(()) else {
            return json_respond(StatusCode::BAD_REQUEST, "bad request URI");
        };
        let (parts, ()) = request.into_parts();

        let Some(handle) = ctx.request.as_ref() else { return Flow::Next };
        let started = handle.trace.as_ref().map(|trace| {
            gatecast_core::dp_debug!("[proxy] forwarding {} {} -> {}{}", ctx.method, trace.url, backend.origin(), ctx.path);
            std::time::Instant::now()
        });
        let response = crate::forward_upstream(
            parts,
            body,
            &backend,
            name.as_deref(),
            ctx.principal.as_ref(),
            &handle.config,
            &handle.client,
        )
        .await;
        let (parts, mut body) = response.into_parts();
        // A response a BACKEND sent (over TCP, which is what carries the
        // connection's address) — not a failure the forwarder made up, nor an
        // HTTP/3 answer, which TypeScript does not report here either.
        if let (Some(trace), Some(started), Some(info)) = (
            handle.trace.as_ref(),
            started,
            parts.extensions.get::<hyper_util::client::legacy::connect::HttpInfo>(),
        ) {
            gatecast_core::dp_debug!(
                "[proxy] backend responded status={} elapsed={:.2}ms",
                parts.status.as_u16(),
                crate::telemetry::ms_since(started)
            );
            let host = backend.host();
            let peer = info.remote_addr().to_string();
            let answered = if peer != host { format!("{host} ({peer})") } else { host.to_string() };
            if let Ok(mut slot) = trace.answered.lock() {
                *slot = Some(answered);
            }
        }
        if let Some((route, log)) = self.upstream_log.as_ref().filter(|(_, log)| log.logs(parts.status.as_u16())) {
            let connected = parts
                .extensions
                .get::<hyper_util::client::legacy::connect::HttpInfo>()
                .map(|info| info.remote_addr().to_string());
            let upstream = match connected {
                Some(address) if address != backend.authority => format!("{} ({address})", backend.authority),
                _ => backend.authority.to_string(),
            };
            let headers = |map: &HeaderMap| -> Vec<(String, String)> {
                map.iter().map(|(k, v)| (k.as_str().to_string(), String::from_utf8_lossy(v.as_bytes()).into_owned())).collect()
            };
            body = crate::upstream_tap::tap(body, log.body_bytes, crate::upstream_tap::Pending {
                at: crate::upstream_tap::now_ms(),
                route: route.clone(),
                method: ctx.method.to_string(),
                path: ctx.path.clone(),
                status: parts.status.as_u16(),
                upstream,
                request_headers: headers(&ctx.headers),
                response_headers: headers(&parts.headers),
            });
        }
        ctx.response = Some(ResponseParts {
            status: parts.status,
            headers: parts.headers,
            body: None,
            trailers: None,
        });
        ctx.responded_by = Some(FORWARD.to_string());
        let stream = Arc::new(Mutex::new(Some(body)));
        // ⚠ A response-phase module may ASK for the body — the same lazy
        // contract as the request side: read on first ask, and once read the
        // stream is gone, so `respond` sends the buffer instead.
        ctx.response_source = Some(Arc::new(StreamSlot {
            slot: Arc::clone(&stream),
        }));
        if let Some(handle) = ctx.request.as_mut() {
            handle.stream = Some(stream);
        }
        Flow::Next
    }
}

/// The upstream response stream, readable ONCE by a response-phase module.
struct StreamSlot {
    slot: Arc<Mutex<Option<ProxyBody>>>,
}

#[async_trait::async_trait]
impl BodySource for StreamSlot {
    async fn read(&self) -> std::io::Result<Bytes> {
        let Some(body) = self.slot.lock().ok().and_then(|mut slot| slot.take()) else {
            return Ok(Bytes::new());
        };
        body.collect()
            .await
            .map(|collected| collected.to_bytes())
            .map_err(|err| std::io::Error::other(err.to_string()))
    }
}

// ── CORS ─────────────────────────────────────────────────────────────────────

/// A route's `cors` (`docs/CORS.md`), before authentication: a CORS preflight
/// is answered here (204; with the CORS headers for an allowed origin, without
/// them for any other) and never forwarded; an allowed origin's response — a
/// refusal included — gets the response headers. ⇄ TypeScript `corsStage`.
///
/// The allowed origin is kept for the response phase in the context's
/// `locals`, in the slot the compiler gave this module.
pub struct CorsModule {
    policy: gatecast_core::cors::CorsPolicy,
    handler: Option<Arc<dyn RouteHandler>>,
    local: usize,
}

impl CorsModule {
    pub fn new(policy: gatecast_core::cors::CorsPolicy, handler: Option<Arc<dyn RouteHandler>>, local: usize) -> Arc<Self> {
        Arc::new(CorsModule { policy, handler, local })
    }
}

#[async_trait::async_trait]
impl Module for CorsModule {
    fn name(&self) -> &str {
        "cors"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    fn has_response_phase(&self) -> bool {
        true
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let header = |name: &str| ctx.headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
        let Some(origin) = header("origin") else { return Flow::Next };
        let allowed = gatecast_core::cors::origin_allowed(&origin, &self.policy.origins)
            || self.handler.as_ref().is_some_and(|h| h.cors_allows(&origin));
        if gatecast_core::cors::is_preflight(ctx.method.as_str(), Some(&origin), header("access-control-request-method").as_deref()) {
            let mut headers = HeaderMap::new();
            if allowed {
                for (name, value) in gatecast_core::cors::preflight_headers(&self.policy, &origin, header("access-control-request-headers").as_deref()) {
                    if let Ok(value) = http::HeaderValue::from_str(&value) {
                        headers.insert(name, value);
                    }
                }
            }
            return Flow::Respond { status: StatusCode::NO_CONTENT, headers, body: Bytes::new() };
        }
        if allowed {
            ctx.set_local(self.local, origin);
        }
        Flow::Next
    }
    async fn on_response(&self, ctx: &mut Context) -> Flow {
        let Some(origin) = ctx.take_local(self.local) else { return Flow::Next };
        let Some(response) = ctx.response.as_mut() else { return Flow::Next };
        for (name, value) in gatecast_core::cors::response_headers(&self.policy, &origin) {
            let Ok(value) = http::HeaderValue::from_str(&value) else { continue };
            if name == "vary" {
                response.headers.append(http::header::VARY, value);
            } else {
                response.headers.insert(name, value);
            }
        }
        Flow::Next
    }
}

// ── rate limits ──────────────────────────────────────────────────────────────

/// `limits.rate` with `count: "requests"` (`docs/LIMITS.md` §2), after
/// authentication so a `user` key knows the caller. ⇄ TypeScript
/// `rateLimitStage`.
///
/// `paths` match the path the CLIENT sent (before `stripPrefix`), from the
/// request handle.
pub struct RateLimitModule {
    limiter: Arc<crate::rate_store::RateLimiter>,
    route: String,
}

impl RateLimitModule {
    pub fn new(limiter: Arc<crate::rate_store::RateLimiter>, route: String) -> Arc<Self> {
        Arc::new(RateLimitModule { limiter, route })
    }
}

#[async_trait::async_trait]
impl Module for RateLimitModule {
    fn name(&self) -> &str {
        "rateLimit"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let Some(handle) = ctx.request.as_ref() else { return Flow::Next };
        let path = handle.client_path.as_str();
        let buckets = {
            let address = handle.config.client_address.of(ctx.peer.map(|p| p.ip().to_string()).as_deref(), &ctx.headers);
            let headers = &ctx.headers;
            let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
            let caller = gatecast_core::rate_limit::Caller {
                address: address.as_deref(),
                user: ctx.principal.as_ref().map(|p| p.id.as_str()),
                route: &self.route,
                header: &header,
            };
            self.limiter.limiter.buckets(gatecast_core::rate_limit::Counted::Requests, path, &caller)
        };
        match self.limiter.check(buckets).await {
            None => Flow::Next,
            Some(limited) => {
                crate::telemetry::record_refusal(crate::telemetry::Refusal::RateLimited);
                crate::log::rejected(
                    StatusCode::TOO_MANY_REQUESTS,
                    gatecast_core::rejection_log::Refusal::new(gatecast_core::rejection_log::Reason::RateLimited),
                    gatecast_core::rejection_log::Kind::Http,
                    &ctx.method,
                    path,
                    Some(&self.route),
                );
                let mut flow = json_respond(StatusCode::TOO_MANY_REQUESTS, "Too many requests");
                if let Flow::Respond { headers, .. } = &mut flow {
                    headers.insert(http::header::RETRY_AFTER, http::HeaderValue::from(limited.retry_after_secs));
                }
                flow
            }
        }
    }
}

/// A route's own allow lists (`allowPaths`, `allowMethods`): anything else is
/// refused 404 — the path's existence not confirmed — and never forwarded.
/// After authentication, so only a caller the route admits learns even that.
/// ⇄ TypeScript `allowStage`.
pub struct AllowModule {
    allow: gatecast_core::paths::RouteAllow,
    route: String,
}

impl AllowModule {
    pub fn new(allow: gatecast_core::paths::RouteAllow, route: String) -> Arc<Self> {
        Arc::new(AllowModule { allow, route })
    }
}

#[async_trait::async_trait]
impl Module for AllowModule {
    fn name(&self) -> &str {
        "allow"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let Some(refusal) = self.allow.check(ctx.method.as_str(), &ctx.path) else { return Flow::Next };
        crate::telemetry::record_refusal(crate::telemetry::Refusal::PathFiltered);
        let reason = match refusal {
            gatecast_core::paths::RouteRefusal::Path => gatecast_core::rejection_log::Reason::PathDenied,
            gatecast_core::paths::RouteRefusal::Method => gatecast_core::rejection_log::Reason::MethodDenied,
        };
        crate::log::rejected(
            StatusCode::NOT_FOUND,
            gatecast_core::rejection_log::Refusal::new(reason),
            gatecast_core::rejection_log::Kind::Http,
            &ctx.method,
            &ctx.path,
            Some(&self.route),
        );
        json_respond(StatusCode::NOT_FOUND, "Not found")
    }
}

/// Refuses every request 502, logging why once per request: a route whose
/// configuration cannot be served (`signAws` without credentials) is never
/// forwarded as if it could.
pub struct Refuse502 {
    why: String,
}

impl Refuse502 {
    pub fn new(why: String) -> Arc<Self> {
        Arc::new(Refuse502 { why })
    }
}

#[async_trait::async_trait]
impl Module for Refuse502 {
    fn name(&self) -> &str {
        "refuse"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        gatecast_core::dp_warn!("gatecast-proxy: {}", self.why);
        json_respond(StatusCode::BAD_GATEWAY, "Bad gateway")
    }
}

/// A direct JSON answer — the shape `error_response` produces, as a `Flow`.
fn json_respond(status: StatusCode, message: &str) -> Flow {
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    Flow::Respond {
        status,
        headers,
        body: Bytes::from(format!("{{\"error\":{message:?}}}")),
    }
}

/// A context for one routed request. `Method` and headers are moved in; the
/// body is shared between the context (a module may read it) and the handle
/// (`forward` streams it if nobody did).
pub fn context_for(
    method: Method,
    path: String,
    headers: HeaderMap,
    handle: RequestHandle,
) -> Context {
    let body = Arc::clone(&handle.body);
    let mut ctx = Context::new(method, path, headers).with_body(body);
    ctx.request = Some(handle);
    ctx
}
