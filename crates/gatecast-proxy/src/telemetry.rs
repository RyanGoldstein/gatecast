//! Recording — TypeScript's `getInstruments()` / `getTracer()`.
//!
//! The instruments are `gatecast_core::telemetry::INSTRUMENTS`, created from the
//! GLOBAL meter on first use. ⚠ The host installs its meter and tracer
//! providers BEFORE serving: an instrument created from the no-op provider
//! stays a no-op. Nothing here exports anything — the host application's binary owns the
//! SDK, as `the host application/src/telemetry.ts` does for TypeScript.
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

/// The tracer.
pub fn tracer() -> opentelemetry::global::BoxedTracer {
    opentelemetry::global::tracer_with_scope(scope())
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
}

static INSTRUMENTS: OnceLock<Instruments> = OnceLock::new();

/// The instruments, created from the global meter on first use.
pub fn instruments() -> &'static Instruments {
    INSTRUMENTS.get_or_init(|| create(&opentelemetry::global::meter_with_scope(scope())))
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

/// `traceparent` (and `tracestate`) for the span active in `cx`, if any.
pub fn inject(cx: &Context) -> Option<(String, Option<String>)> {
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
/// `proxy.http.request.duration`, outbound bytes, and the server span ended
/// with its status — TypeScript's `finally` around the request handler.
/// One request this pipeline served, as the HTTP instruments record it —
/// for a host whose metrics live elsewhere (the TypeScript gateway hosting the
/// native listener records it with its own SDK).
#[derive(Debug, Clone)]
pub struct RequestDone {
    pub route_type: &'static str,
    pub method: String,
    pub status: u16,
    pub protocol: &'static str,
    pub duration_ms: f64,
    pub bytes_out: Option<u64>,
}

/// Told of every request this pipeline served (not one it handed over).
pub type RequestObserver = std::sync::Arc<dyn Fn(RequestDone) + Send + Sync>;

pub(crate) struct RequestRecord {
    /// `false` for a request handed to another pipeline, which counts it.
    pub counted: bool,
    pub observer: Option<RequestObserver>,
    pub route_type: &'static str,
    /// `network.protocol.version`: `1.0`, `1.1`, `2` or `3`.
    pub protocol: &'static str,
    pub method: String,
    pub started: Instant,
    pub status: u16,
    pub content_length: Option<u64>,
    pub cx: Context,
}

impl Drop for RequestRecord {
    fn drop(&mut self) {
        use opentelemetry::trace::TraceContextExt;
        let i = instruments();
        i.http_in_flight
            .add(-1, &[KeyValue::new("route_type", self.route_type)]);
        let span = self.cx.span();
        if !self.counted {
            span.set_attribute(KeyValue::new("gatecast.delegated", true));
            span.end();
            return;
        }
        if let Some(observer) = &self.observer {
            observer(RequestDone {
                route_type: self.route_type,
                method: self.method.clone(),
                status: self.status,
                protocol: self.protocol,
                duration_ms: ms_since(self.started),
                bytes_out: self.content_length,
            });
        }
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

