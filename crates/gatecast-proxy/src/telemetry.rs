//! Recording — TypeScript's `getInstruments()` / `getTracer()`.
//!
//! The instruments are `gatecast_core::telemetry::INSTRUMENTS`, created from the
//! GLOBAL meter on first use. ⚠ The host installs its meter and tracer
//! providers BEFORE serving: an instrument created from the no-op provider
//! stays a no-op. Nothing here exports anything — the host owns the SDK:
//! `crate::otel::setup` (feature `otel`) installs one, as `gatecast/otel`'s
//! `setupTelemetry` does for TypeScript.
//!
//! Attribute names and values follow the TypeScript call sites exactly; the
//! `engine` attribute is `native` wherever TypeScript would say which engine
//! ran a stage.

use std::sync::OnceLock;
use std::time::Instant;

use opentelemetry::metrics::{Counter, Histogram, Meter, UpDownCounter};
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use opentelemetry::{Context, KeyValue};

pub use gatecast_core::telemetry::DEFAULT_SCOPE;
/// Re-exported so a host records without its own `opentelemetry` dependency.
pub use opentelemetry::KeyValue as Attribute;

/// The `engine` attribute value for anything this pipeline ran.
pub const ENGINE: &str = "native";

static SCOPE: OnceLock<(String, Option<String>)> = OnceLock::new();

/// Name the meter and tracer — TypeScript's `initTelemetry({serviceName,
/// serviceVersion})`. Call before serving; the first setting wins.
pub fn init(service_name: &str, service_version: Option<&str>) {
    let _ = SCOPE.set((
        service_name.to_string(),
        service_version.map(str::to_string),
    ));
}

fn scope() -> opentelemetry::InstrumentationScope {
    let (name, version) = SCOPE
        .get()
        .cloned()
        .unwrap_or_else(|| (DEFAULT_SCOPE.to_string(), None));
    let builder = opentelemetry::InstrumentationScope::builder(name);
    match version {
        Some(v) => builder.with_version(v).build(),
        None => builder.build(),
    }
}

/// The tracer: this connection's override when it has one, else the global one.
pub fn tracer() -> opentelemetry::global::BoxedTracer {
    match current_override() {
        Some(o) => (o.tracer)(),
        None => opentelemetry::global::tracer_with_scope(scope()),
    }
}

/// Recording for one listener in place of the global providers — how a host
/// that owns its SDK elsewhere (a Node process, for the native listener)
/// receives what this pipeline records. Scoped per request (`scoped`), so a
/// stage the host drives itself (the native forwarder) keeps the global
/// providers and is never recorded twice.
pub struct TelemetryOverride {
    instruments: Instruments,
    tracer: Box<dyn Fn() -> opentelemetry::global::BoxedTracer + Send + Sync>,
    /// Send backends this pipeline's own span ids (`traceparent`). `false`
    /// passes the caller's `traceparent` through unchanged — for a host that
    /// records the spans under ids of its own choosing.
    inject: bool,
}

impl TelemetryOverride {
    /// Instruments from `meter`; spans from `tracer`.
    pub fn new(meter: &Meter, tracer: impl Fn() -> opentelemetry::global::BoxedTracer + Send + Sync + 'static, inject: bool) -> Self {
        TelemetryOverride { instruments: create(meter), tracer: Box::new(tracer), inject }
    }
}

tokio::task_local! {
    static OVERRIDE: Option<std::sync::Arc<TelemetryOverride>>;
}

fn current_override() -> Option<std::sync::Arc<TelemetryOverride>> {
    OVERRIDE.try_with(Clone::clone).ok().flatten()
}

/// Run `f` recording to `o` (or the globals, when `None`).
pub(crate) fn scoped<F: std::future::Future>(
    o: Option<std::sync::Arc<TelemetryOverride>>,
    f: F,
) -> impl std::future::Future<Output = F::Output> {
    OVERRIDE.scope(o, f)
}

/// The instruments in force: an override's, or the global ones.
pub enum InstrumentsRef {
    Global(&'static Instruments),
    Override(std::sync::Arc<TelemetryOverride>),
}

impl std::ops::Deref for InstrumentsRef {
    type Target = Instruments;
    fn deref(&self) -> &Instruments {
        match self {
            InstrumentsRef::Global(i) => i,
            InstrumentsRef::Override(o) => &o.instruments,
        }
    }
}

macro_rules! instruments {
    ($( $field:ident : $kind:ident = $key:literal ),* $(,)?) => {
        /// Every instrument, typed. Field names are TypeScript's keys in snake case.
        pub struct Instruments { $( pub $field: instruments!(@ty $kind), )* }

        fn create(meter: &Meter) -> Instruments {
            Instruments { $( $field: instruments!(@make meter, $kind, $key), )* }
        }
    };
    (@ty counter) => { Counter<u64> };
    (@ty updown) => { UpDownCounter<i64> };
    (@ty histogram) => { Histogram<f64> };
    (@make $meter:ident, counter, $key:literal) => {{
        let spec = gatecast_core::telemetry::spec($key).expect($key);
        let b = $meter.u64_counter(spec.name).with_description(spec.description);
        match spec.unit { Some(u) => b.with_unit(u).build(), None => b.build() }
    }};
    (@make $meter:ident, updown, $key:literal) => {{
        let spec = gatecast_core::telemetry::spec($key).expect($key);
        let b = $meter.i64_up_down_counter(spec.name).with_description(spec.description);
        match spec.unit { Some(u) => b.with_unit(u).build(), None => b.build() }
    }};
    (@make $meter:ident, histogram, $key:literal) => {{
        let spec = gatecast_core::telemetry::spec($key).expect($key);
        let b = $meter.f64_histogram(spec.name).with_description(spec.description);
        match spec.unit { Some(u) => b.with_unit(u).build(), None => b.build() }
    }};
}

instruments! {
    http_requests: counter = "httpRequests",
    http_authorized: counter = "httpAuthorized",
    http_unauthorized: counter = "httpUnauthorized",
    refusals: counter = "refusals",
    limits_store_errors: counter = "limitsStoreErrors",
    messages_received: counter = "messagesReceived",
    messages_forwarded: counter = "messagesForwarded",
    pubsub_actions: counter = "pubsubActions",
    peer_signals: counter = "peerSignals",
    stun_requests: counter = "stunRequests",
    topic_auth_decisions: counter = "topicAuthDecisions",
    topic_auth_duration: histogram = "topicAuthDuration",
    principal_expirations: counter = "principalExpirations",
    pubsub_fanout: counter = "pubsubFanout",
    callbacks_received: counter = "callbacksReceived",
    errors: counter = "errors",
    connections_active: updown = "connectionsActive",
    subscriptions_active: updown = "subscriptionsActive",
    http_request_duration: histogram = "httpRequestDuration",
    backend_request_duration: histogram = "backendRequestDuration",
    pubsub_fanout_recipients: histogram = "pubsubFanoutRecipients",
    rpc_requests: counter = "rpcRequests",
    rpc_rejected: counter = "rpcRejected",
    rpc_in_flight: updown = "rpcInFlight",
    rpc_duration: histogram = "rpcDuration",
    transcode_operations: counter = "transcodeOperations",
    transcode_duration: histogram = "transcodeDuration",
    pubsub_fanout_duration: histogram = "pubsubFanoutDuration",
    http_in_flight: updown = "httpInFlight",
    backend_in_flight: updown = "backendInFlight",
    upstream_alt_svc_discovered: counter = "upstreamAltSvcDiscovered",
    upstream_http3_requests: counter = "upstreamHttp3Requests",
    upstream_http3_failures: counter = "upstreamHttp3Failures",
    upstream_http3_skipped: counter = "upstreamHttp3Skipped",
    reconfigurations: counter = "reconfigurations",
    forward_retries: counter = "forwardRetries",
    forward_retries_skipped: counter = "forwardRetriesSkipped",
    bytes: counter = "bytes",
    stage_duration: histogram = "stageDuration",
    module_duration: histogram = "moduleDuration",
    pipeline_crossings: counter = "pipelineCrossings",
    crossing_duration: histogram = "crossingDuration",
    pipeline_compile_duration: histogram = "pipelineCompileDuration",
    pipeline_modules: updown = "pipelineModules",
    pubsub_peer_connected: updown = "pubsubPeerConnected",
    pubsub_peer_messages: counter = "pubsubPeerMessages",
    pubsub_peer_bytes: counter = "pubsubPeerBytes",
    pubsub_peer_interest: updown = "pubsubPeerInterest",
    pubsub_peer_reconnects: counter = "pubsubPeerReconnects",
    pubsub_peer_refused: counter = "pubsubPeerRefused",
    pubsub_peer_dropped: counter = "pubsubPeerDropped",
    replay_remote_requests: counter = "replayRemoteRequests",
    replay_remote_answers: counter = "replayRemoteAnswers",
    replay_remote_gaps: counter = "replayRemoteGaps",
    gossip_datagrams: counter = "gossipDatagrams",
    gossip_dropped: counter = "gossipDropped",
    gossip_members: updown = "gossipMembers",
    gossip_suspicions: counter = "gossipSuspicions",
    gossip_deaths: counter = "gossipDeaths",
    gossip_refutations: counter = "gossipRefutations",
    gossip_interest: counter = "gossipInterest",
    plugin_compile_duration: histogram = "pluginCompileDuration",
    plugin_instantiate_duration: histogram = "pluginInstantiateDuration",
    plugin_instances: updown = "pluginInstances",
}

static INSTRUMENTS: OnceLock<Instruments> = OnceLock::new();

/// The instruments in force: this connection's override when it has one,
/// else those created from the global meter on first use.
pub fn instruments() -> InstrumentsRef {
    match current_override() {
        Some(o) => InstrumentsRef::Override(o),
        None => InstrumentsRef::Global(INSTRUMENTS.get_or_init(|| create(&opentelemetry::global::meter_with_scope(scope())))),
    }
}

/// The instruments `o` records to — for work done outside a request (a
/// compile at bind), where no override is in scope.
pub fn instruments_for(o: Option<&std::sync::Arc<TelemetryOverride>>) -> InstrumentsRef {
    match o {
        Some(o) => InstrumentsRef::Override(std::sync::Arc::clone(o)),
        None => instruments(),
    }
}

static PIPELINE_METRICS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// Whether compiled pipelines time their modules — TypeScript's
/// `pipelineMetricsEnabled()`. Always with a listener's own override (the
/// napi bridge to the host's meter); otherwise as [`set_pipeline_metrics`]
/// left it, on by default.
///
/// ⚠ Where TypeScript can ask the OpenTelemetry API whether a provider is
/// registered, the Rust API cannot say whether the global provider is the
/// no-op one — so a host with no meter that wants the untimed loop says so.
/// Read when a pipeline is COMPILED, never per request.
pub fn pipeline_metrics_enabled(o: Option<&std::sync::Arc<TelemetryOverride>>) -> bool {
    o.is_some() || PIPELINE_METRICS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Turn module timing off (or back on) for pipelines compiled from now on —
/// for a host that installs no meter provider.
pub fn set_pipeline_metrics(on: bool) {
    PIPELINE_METRICS.store(on, std::sync::atomic::Ordering::Relaxed);
}

/// Milliseconds since `start`, as TypeScript's `performance.now()` deltas.
pub fn ms_since(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

/// `recordBytes`: a known, positive length only — TypeScript skips an
/// absent or zero `content-length`.
pub fn record_bytes(direction: &'static str, transport: &'static str, length: Option<u64>) {
    if let Some(n) = length.filter(|n| *n > 0) {
        instruments().bytes.add(
            n,
            &[
                KeyValue::new("direction", direction),
                KeyValue::new("transport", transport),
            ],
        );
    }
}

/// `timeStage`: wall time inside one pipeline stage.
pub fn record_stage(stage: &'static str, start: Instant) {
    instruments().stage_duration.record(
        ms_since(start),
        &[
            KeyValue::new("stage", stage),
            KeyValue::new("engine", ENGINE),
        ],
    );
}

// ── W3C trace context ───────────────────────────────────────────────────
//
// TypeScript registers the W3C propagator itself when the host has not, so
// `traceparent` is honoured and sent either way. The API crate's global
// propagator defaults to a no-op, so the same is done here by hand.

/// The remote parent named by a `traceparent` header, if it parses.
pub fn extract(traceparent: Option<&str>, tracestate: Option<&str>) -> Context {
    let Some(header) = traceparent else {
        return Context::new();
    };
    let parts: Vec<&str> = header.trim().split('-').collect();
    if parts.len() < 4
        || parts[0].len() != 2
        || parts[0] == "ff"
        || parts[1].len() != 32
        || parts[2].len() != 16
        || parts[3].len() != 2
    {
        return Context::new();
    }
    if parts[0] == "00" && parts.len() != 4 {
        return Context::new();
    }
    let (Ok(trace_id), Ok(span_id), Ok(flags)) = (
        TraceId::from_hex(parts[1]),
        SpanId::from_hex(parts[2]),
        u8::from_str_radix(parts[3], 16),
    ) else {
        return Context::new();
    };
    if trace_id == TraceId::INVALID || span_id == SpanId::INVALID {
        return Context::new();
    }
    let state = tracestate
        .and_then(|s| s.parse::<TraceState>().ok())
        .unwrap_or_default();
    let remote = SpanContext::new(
        trace_id,
        span_id,
        TraceFlags::new(flags & 0x01),
        true,
        state,
    );
    Context::new().with_remote_span_context(remote)
}

/// `traceparent` (and `tracestate`) for the span active in `cx`, if any —
/// none when this connection's override passes the caller's through.
pub fn inject(cx: &Context) -> Option<(String, Option<String>)> {
    if current_override().is_some_and(|o| !o.inject) {
        return None;
    }
    let span = cx.span();
    let sc = span.span_context();
    if !sc.is_valid() {
        return None;
    }
    let traceparent = format!(
        "00-{}-{}-{:02x}",
        sc.trace_id(),
        sc.span_id(),
        sc.trace_flags().to_u8()
    );
    let state = sc.trace_state().header();
    Some((traceparent, (!state.is_empty()).then_some(state)))
}

// ── One HTTP request, measured until its body is done ────────────────────

/// Recorded when the response body finishes (or the client goes away):
/// `proxy.http.in_flight` released, `proxy.http.requests`,
/// `proxy.http.request.duration`, bytes, and the server span ended with its
/// status — TypeScript's `finally` around the request handler.
pub(crate) struct RequestRecord {
    /// `false` for a request handed to another pipeline, which counts it.
    pub counted: bool,
    /// Released once — here, or at a hand-over (`InFlight::release`).
    pub in_flight: InFlight,
    /// Inbound bytes, recorded only for a request this pipeline served (a
    /// receiving pipeline records its own).
    pub bytes_in: Option<u64>,
    /// The override in force when the request began: the body finishes
    /// outside the request's scope, so it is carried here.
    pub telemetry: Option<std::sync::Arc<TelemetryOverride>>,
    pub route_type: &'static str,
    /// `network.protocol.version`: `1.0`, `1.1`, `2` or `3`.
    pub protocol: &'static str,
    pub method: String,
    pub started: Instant,
    pub status: u16,
    pub content_length: Option<u64>,
    pub cx: Context,
    /// The path and query the client asked for, for the `completed` debug line.
    pub url: String,
    /// The backend that answered (`host:port`, then ` (ip:port)` when the
    /// connection's address differs) — TypeScript's `upstreamOf`.
    pub upstream: Option<String>,
}

impl Drop for RequestRecord {
    fn drop(&mut self) {
        OVERRIDE.sync_scope(self.telemetry.clone(), || self.record());
        // A request handed to another pipeline is that pipeline's to report.
        if self.counted {
            gatecast_core::dp_debug!(
                "[server] completed {} {} status={} elapsed={:.2}ms{}",
                self.method,
                self.url,
                self.status,
                ms_since(self.started),
                match &self.upstream {
                    Some(upstream) => format!(" upstream={upstream}"),
                    None => String::new(),
                }
            );
        }
    }
}

/// A request's `proxy.http.in_flight` count, released exactly once: when the
/// request ends, or earlier when it is handed to another pipeline (which
/// counts it from then on).
#[derive(Clone)]
pub(crate) struct InFlight {
    pub route_type: &'static str,
    released: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl InFlight {
    /// Count a request in.
    pub fn begin(route_type: &'static str) -> InFlight {
        instruments().http_in_flight.add(1, &[KeyValue::new("route_type", route_type)]);
        InFlight { route_type, released: Default::default() }
    }

    pub fn release(&self) {
        if !self.released.swap(true, std::sync::atomic::Ordering::SeqCst) {
            instruments().http_in_flight.add(-1, &[KeyValue::new("route_type", self.route_type)]);
        }
    }
}

impl RequestRecord {
    fn record(&mut self) {
        use opentelemetry::trace::TraceContextExt;
        let i = instruments();
        self.in_flight.release();
        let span = self.cx.span();
        if !self.counted {
            span.set_attribute(KeyValue::new("gatecast.delegated", true));
            span.end();
            return;
        }
        record_bytes("in", "http", self.bytes_in);
        record_bytes("out", "http", self.content_length);
        i.http_requests.add(
            1,
            &[
                KeyValue::new("route_type", self.route_type),
                KeyValue::new("method", self.method.clone()),
                KeyValue::new("status_code", i64::from(self.status)),
                KeyValue::new("network.protocol.version", self.protocol),
            ],
        );
        i.http_request_duration.record(
            ms_since(self.started),
            &[
                KeyValue::new("route_type", self.route_type),
                KeyValue::new("method", self.method.clone()),
                KeyValue::new("network.protocol.version", self.protocol),
            ],
        );
        span.set_attribute(KeyValue::new("http.status_code", i64::from(self.status)));
        span.end();
    }
}

/// Set on a request that arrived over HTTP/3 (`serve_io`, the bridge's
/// in-memory connection), which reaches the pipeline as HTTP/1.1. An
/// extension, not a header: a client cannot claim it.
#[derive(Clone, Copy)]
pub(crate) struct ViaHttp3;

/// `network.protocol.version` (OpenTelemetry semantic conventions).
pub(crate) fn protocol_version<B>(req: &http::Request<B>) -> &'static str {
    version_name(req.extensions().get::<ViaHttp3>().is_some(), req.version())
}

/// [`protocol_version`] of a request already split into parts.
pub(crate) fn protocol_version_of(parts: &http::request::Parts) -> &'static str {
    version_name(parts.extensions.get::<ViaHttp3>().is_some(), parts.version)
}

fn version_name(via_http3: bool, version: http::Version) -> &'static str {
    if via_http3 {
        return "3";
    }
    match version {
        http::Version::HTTP_2 => "2",
        http::Version::HTTP_3 => "3",
        http::Version::HTTP_10 => "1.0",
        http::Version::HTTP_09 => "0.9",
        _ => "1.1",
    }
}

/// A response body that carries its request's record to the end.
pub(crate) struct Measured<B> {
    pub inner: B,
    pub _record: RequestRecord,
}

impl<B: http_body::Body + Unpin> http_body::Body for Measured<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        std::pin::Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// `content-length` as a number, when present and valid.
pub(crate) fn content_length(headers: &http::HeaderMap) -> Option<u64> {
    headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse().ok())
}

/// A connection's lifetime span — `proxy.ws.connection` /
/// `proxy.sse.connection` with `connection.id` and `connection.type`; ends
/// when dropped (the connection closed).
pub fn connection_span(transport: &'static str, id: &str) -> opentelemetry::global::BoxedSpan {
    use opentelemetry::trace::Tracer;
    let tracer = tracer();
    let name = if transport == "ws" {
        "proxy.ws.connection"
    } else {
        "proxy.sse.connection"
    };
    tracer
        .span_builder(name)
        .with_attributes([
            KeyValue::new("connection.id", id.to_string()),
            KeyValue::new("connection.type", transport),
        ])
        .start(&tracer)
}

/// `proxy.transcode.operations` {direction, rpc, outcome} and
/// `proxy.transcode.duration` {direction} — TypeScript's `Transcoder.timed`.
/// Give it to `gatecast_codec::transcode::Transcoder::with_observer`.
pub struct TranscodeTelemetry;

impl gatecast_codec::transcode::TranscodeObserver for TranscodeTelemetry {
    fn record(&self, direction: &str, rpc: &str, ok: bool, elapsed_ms: f64) {
        let i = instruments();
        i.transcode_operations.add(
            1,
            &[
                KeyValue::new("direction", direction.to_string()),
                KeyValue::new("rpc", rpc.to_string()),
                KeyValue::new("outcome", if ok { "ok" } else { "error" }),
            ],
        );
        i.transcode_duration.record(elapsed_ms, &[KeyValue::new("direction", direction.to_string())]);
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traceparent_round_trips_and_garbage_starts_a_new_trace() {
        let cx = extract(
            Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
            Some("k=v"),
        );
        let (tp, ts) = inject(&cx).unwrap();
        assert_eq!(
            tp,
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
        );
        assert_eq!(ts.as_deref(), Some("k=v"));
        for bad in [
            "",
            "00-xyz",
            "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "00-00000000000000000000000000000000-b7ad6b7169203331-01",
        ] {
            assert!(inject(&extract(Some(bad), None)).is_none(), "{bad}");
        }
    }
}

/// Why something was refused — `proxy.refusals`' `reason` (`docs/LIMITS.md` §7).
/// ⇄ TypeScript `RefusalReason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    Unauthorized,
    PathFiltered,
    OriginDenied,
    BodyTooLarge,
    IpDenied,
    BackendTimeout,
    RateLimited,
    ConnectionCap,
    SubscriptionCap,
}

impl Refusal {
    pub fn as_str(self) -> &'static str {
        match self {
            Refusal::Unauthorized => "unauthorized",
            Refusal::PathFiltered => "path_filtered",
            Refusal::OriginDenied => "origin_denied",
            Refusal::BodyTooLarge => "body_too_large",
            Refusal::IpDenied => "ip_denied",
            Refusal::BackendTimeout => "backend_timeout",
            Refusal::RateLimited => "rate_limited",
            Refusal::ConnectionCap => "connection_cap",
            Refusal::SubscriptionCap => "subscription_cap",
        }
    }
}

/// Count one refusal.
pub fn record_refusal(reason: Refusal) {
    instruments().refusals.add(1, &[KeyValue::new("reason", reason.as_str())]);
}


// ── the peer transport and replay across instances ─────────────────────

/// One message (and its bytes) sent to or received from a peer.
/// `direction` is `sent` or `received`.
pub fn record_peer_message(direction: &'static str, bytes: usize) {
    let i = instruments();
    let attrs = [KeyValue::new("direction", direction)];
    i.pubsub_peer_messages.add(1, &attrs);
    i.pubsub_peer_bytes.add(bytes as u64, &attrs);
}

/// A peer connection became (+1) or stopped being (−1) the active one.
pub fn record_peer_connected(delta: i64) {
    instruments().pubsub_peer_connected.add(delta, &[]);
}

/// The table of peers' interest grew or shrank by `delta` entries.
pub fn record_peer_interest(delta: i64) {
    if delta != 0 {
        instruments().pubsub_peer_interest.add(delta, &[]);
    }
}

/// A connection to a peer that had been connected before.
pub fn record_peer_reconnect() {
    instruments().pubsub_peer_reconnects.add(1, &[]);
}

/// A peer connection refused: `network` or `unauthorized`.
pub fn record_peer_refused(reason: &'static str) {
    instruments().pubsub_peer_refused.add(1, &[KeyValue::new("reason", reason)]);
}

/// Messages dropped from a peer's queue: `queue_full` or `expired`.
pub fn record_peer_dropped(reason: &'static str, count: u64) {
    if count > 0 {
        instruments().pubsub_peer_dropped.add(count, &[KeyValue::new("reason", reason)]);
    }
}

/// A resume this instance asked the others to answer.
pub fn record_replay_remote_request() {
    instruments().replay_remote_requests.add(1, &[]);
}

/// An answer to `replay.request` sent or received.
pub fn record_replay_remote_answer(direction: &'static str) {
    instruments().replay_remote_answers.add(1, &[KeyValue::new("direction", direction)]);
}

/// A resume no instance could answer.
pub fn record_replay_remote_gap() {
    instruments().replay_remote_gaps.add(1, &[]);
}

// ── gossip (docs/GOSSIP.md) ────────────────────────────────────────────

/// One gossip datagram: `direction` `sent` or `received`, `kind` its kind.
pub fn record_gossip_datagram(direction: &'static str, kind: &'static str) {
    instruments().gossip_datagrams.add(1, &[KeyValue::new("direction", direction), KeyValue::new("kind", kind)]);
}

/// A gossip datagram dropped unread, and why.
pub fn record_gossip_dropped(reason: &'static str) {
    instruments().gossip_dropped.add(1, &[KeyValue::new("reason", reason)]);
}

/// Members in `state` grew or shrank by `delta`.
pub fn record_gossip_members(state: &'static str, delta: i64) {
    if delta != 0 {
        instruments().gossip_members.add(delta, &[KeyValue::new("state", state)]);
    }
}

/// A member became suspect.
pub fn record_gossip_suspicion() {
    instruments().gossip_suspicions.add(1, &[]);
}

/// A member was declared dead.
pub fn record_gossip_death() {
    instruments().gossip_deaths.add(1, &[]);
}

/// This instance refuted a suspicion of itself.
pub fn record_gossip_refutation() {
    instruments().gossip_refutations.add(1, &[]);
}

/// A full interest list due to a peer: `sent`, or `skipped` (its view matched).
pub fn record_gossip_interest(outcome: &'static str, count: u64) {
    if count > 0 {
        instruments().gossip_interest.add(count, &[KeyValue::new("outcome", outcome)]);
    }
}
