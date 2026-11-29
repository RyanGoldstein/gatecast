//! What the native listener records, delivered to the host's OpenTelemetry
//! SDK in JavaScript.
//!
//! The listener's pipeline records through `gatecast_proxy::telemetry` — the
//! same instruments and spans `gatecast-server` exports itself. Here they are
//! scoped to the listener (`TelemetryOverride`) and become events: every
//! measurement (instrument key, value, attributes) and every finished span
//! (with the ids Rust gave it, so the `traceparent` a backend received names a
//! span the host exports). JavaScript applies them to its own instruments and
//! tracer (`native-telemetry.ts`).
//!
//! ⚠ Batched: events queue here and JavaScript is woken at most once per
//! batch, so a request costs no per-measurement crossing.
//!
//! A request handed to JavaScript is recorded there; its Rust server span
//! (`gatecast.delegated`) is dropped here rather than exported twice.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use napi::threadsafe_function::{ErrorStrategy, ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi::{Env, JsFunction};
use napi_derive::napi;
use opentelemetry::metrics::{
    Counter, Histogram, HistogramBuilder, InstrumentBuilder, InstrumentProvider, SyncInstrument, UpDownCounter,
};
use opentelemetry::trace::{SpanKind, Status};
use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SpanData, SpanProcessor};

/// One measurement or one finished span.
#[napi(object)]
pub struct TelemetryEvent {
    /// `counter` | `updown` | `histogram` | `span`.
    pub kind: String,
    /// The instrument's TypeScript key (`httpRequests`), for a measurement.
    pub key: Option<String>,
    pub value: Option<f64>,
    /// JSON object of attributes.
    pub attributes: String,
    /// The span's name, kind (`server` | `client` | `internal` | `producer` |
    /// `consumer`), ids (hex), times (milliseconds since the epoch) and status
    /// (`0` unset, `1` ok, `2` error).
    pub name: Option<String>,
    pub span_kind: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub parent_span_id: Option<String>,
    pub parent_remote: Option<bool>,
    pub sampled: Option<bool>,
    pub start_ms: Option<f64>,
    pub end_ms: Option<f64>,
    pub status_code: Option<u32>,
    pub status_message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Traces {
    Exact,
    Flattened,
    Off,
}

/// The queue JavaScript drains.
pub(crate) struct Sink {
    /// `exact` | `flattened` | `off` — see `NativeTelemetry::new`.
    traces: Traces,
    events: Mutex<Vec<TelemetryEvent>>,
    pending: AtomicBool,
    wake: ThreadsafeFunction<(), ErrorStrategy::Fatal>,
}

impl Sink {
    pub(crate) fn new(wake: ThreadsafeFunction<(), ErrorStrategy::Fatal>, traces: Traces) -> Arc<Sink> {
        Arc::new(Sink { traces, events: Mutex::new(Vec::new()), pending: AtomicBool::new(false), wake })
    }

    fn push(&self, event: TelemetryEvent) {
        if let Ok(mut events) = self.events.lock() {
            events.push(event);
        }
        if !self.pending.swap(true, Ordering::SeqCst) {
            self.wake.call((), ThreadsafeFunctionCallMode::NonBlocking);
        }
    }

    /// Everything queued since the last drain.
    pub(crate) fn take(&self) -> Vec<TelemetryEvent> {
        // Cleared BEFORE draining: an event pushed meanwhile wakes again
        // rather than waiting for the next one.
        self.pending.store(false, Ordering::SeqCst);
        self.events.lock().map(|mut e| std::mem::take(&mut *e)).unwrap_or_default()
    }

    /// The override the listener records to.
    pub(crate) fn override_for(self: &Arc<Self>) -> gatecast_proxy::telemetry::TelemetryOverride {
        let spans = self.traces != Traces::Off;
        let meter = opentelemetry::metrics::Meter::new(Arc::new(Meters(Arc::clone(self))));
        let provider = spans.then(|| {
            opentelemetry_sdk::trace::SdkTracerProvider::builder()
                .with_span_processor(Spans(Arc::clone(self)))
                .with_sampler(opentelemetry_sdk::trace::Sampler::ParentBased(Box::new(
                    opentelemetry_sdk::trace::Sampler::AlwaysOn,
                )))
                .build()
        });
        gatecast_proxy::telemetry::TelemetryOverride::new(&meter, move || match &provider {
            Some(p) => {
                use opentelemetry::trace::TracerProvider;
                opentelemetry::global::BoxedTracer::new(Box::new(p.tracer(gatecast_core::telemetry::DEFAULT_SCOPE)))
            }
            // Spans off: the no-op tracer carries the caller's `traceparent`
            // through to the backend unchanged, as before.
            None => opentelemetry::global::BoxedTracer::new(Box::new(opentelemetry::trace::noop::NoopTracer::new())),
        }, self.traces == Traces::Exact)
    }
}

fn attributes_json(attributes: &[KeyValue]) -> String {
    let mut map = serde_json::Map::new();
    for kv in attributes {
        let value = match &kv.value {
            Value::Bool(b) => serde_json::Value::Bool(*b),
            Value::I64(i) => serde_json::Value::from(*i),
            Value::F64(f) => serde_json::Value::from(*f),
            other => serde_json::Value::String(other.to_string()),
        };
        map.insert(kv.key.to_string(), value);
    }
    serde_json::Value::Object(map).to_string()
}

fn measurement(kind: &str, key: &'static str, value: f64, attributes: &[KeyValue]) -> TelemetryEvent {
    TelemetryEvent {
        kind: kind.into(),
        key: Some(key.into()),
        value: Some(value),
        attributes: attributes_json(attributes),
        name: None,
        span_kind: None,
        trace_id: None,
        span_id: None,
        parent_span_id: None,
        parent_remote: None,
        sampled: None,
        start_ms: None,
        end_ms: None,
        status_code: None,
        status_message: None,
    }
}

/// Instruments that queue each measurement under its TypeScript key.
struct Meters(Arc<Sink>);

struct Instrument {
    sink: Arc<Sink>,
    kind: &'static str,
    /// `None` for a name not in the shared table: recorded nowhere. Every
    /// instrument the pipeline creates is in it.
    key: Option<&'static str>,
}

impl Instrument {
    fn push(&self, value: f64, attributes: &[KeyValue]) {
        if let Some(key) = self.key {
            self.sink.push(measurement(self.kind, key, value, attributes));
        }
    }
}

impl SyncInstrument<u64> for Instrument {
    fn measure(&self, value: u64, attributes: &[KeyValue]) {
        self.push(value as f64, attributes);
    }
}
impl SyncInstrument<i64> for Instrument {
    fn measure(&self, value: i64, attributes: &[KeyValue]) {
        self.push(value as f64, attributes);
    }
}
impl SyncInstrument<f64> for Instrument {
    fn measure(&self, value: f64, attributes: &[KeyValue]) {
        self.push(value, attributes);
    }
}

impl Meters {
    /// The TypeScript key of the instrument this OpenTelemetry name is. Every
    /// instrument the pipeline creates is in the shared table.
    fn key(name: &str) -> Option<&'static str> {
        gatecast_core::telemetry::INSTRUMENTS.iter().find(|s| s.name == name).map(|s| s.key)
    }

    fn instrument(&self, kind: &'static str, name: &str) -> Arc<Instrument> {
        Arc::new(Instrument { sink: Arc::clone(&self.0), kind, key: Self::key(name) })
    }
}

impl InstrumentProvider for Meters {
    fn u64_counter(&self, builder: InstrumentBuilder<'_, Counter<u64>>) -> Counter<u64> {
        Counter::new(self.instrument("counter", &builder.name))
    }
    fn i64_up_down_counter(&self, builder: InstrumentBuilder<'_, UpDownCounter<i64>>) -> UpDownCounter<i64> {
        UpDownCounter::new(self.instrument("updown", &builder.name))
    }
    fn f64_histogram(&self, builder: HistogramBuilder<'_, Histogram<f64>>) -> Histogram<f64> {
        Histogram::new(self.instrument("histogram", &builder.name))
    }
}

/// Finished spans, queued with their ids.
#[derive(Debug)]
struct Spans(Arc<Sink>);

impl std::fmt::Debug for Sink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Sink")
    }
}

fn epoch_ms(t: SystemTime) -> f64 {
    t.duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64() * 1000.0).unwrap_or(0.0)
}

impl SpanProcessor for Spans {
    fn on_start(&self, _span: &mut opentelemetry_sdk::trace::Span, _cx: &opentelemetry::Context) {}

    fn on_end(&self, span: SpanData) {
        // Handed over: JavaScript records this request itself.
        if span.attributes.iter().any(|kv| kv.key.as_str() == "gatecast.delegated") {
            return;
        }
        let (status_code, status_message) = match &span.status {
            Status::Unset => (0, None),
            Status::Ok => (1, None),
            Status::Error { description } => (2, Some(description.to_string())),
        };
        let parent = span.parent_span_id;
        self.0.push(TelemetryEvent {
            kind: "span".into(),
            key: None,
            value: None,
            attributes: attributes_json(&span.attributes),
            name: Some(span.name.to_string()),
            span_kind: Some(
                match span.span_kind {
                    SpanKind::Server => "server",
                    SpanKind::Client => "client",
                    SpanKind::Producer => "producer",
                    SpanKind::Consumer => "consumer",
                    SpanKind::Internal => "internal",
                }
                .into(),
            ),
            trace_id: Some(span.span_context.trace_id().to_string()),
            span_id: Some(span.span_context.span_id().to_string()),
            parent_span_id: (parent != opentelemetry::trace::SpanId::INVALID).then(|| parent.to_string()),
            parent_remote: Some(span.parent_span_is_remote),
            sampled: Some(span.span_context.is_sampled()),
            start_ms: Some(epoch_ms(span.start_time)),
            end_ms: Some(epoch_ms(span.end_time)),
            status_code: Some(status_code),
            status_message,
        });
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: std::time::Duration) -> OTelSdkResult {
        Ok(())
    }
}

static SINKS: std::sync::OnceLock<Mutex<std::collections::HashMap<u32, Arc<Sink>>>> = std::sync::OnceLock::new();
static NEXT_SINK: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1);

fn sinks() -> &'static Mutex<std::collections::HashMap<u32, Arc<Sink>>> {
    SINKS.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

/// The sink registered under `id`.
pub(crate) fn telemetry(id: u32) -> Option<Arc<Sink>> {
    sinks().lock().ok()?.get(&id).cloned()
}

/// Where a native listener records: `onReady()` is called (at most once per
/// batch) when events are queued; `take()` returns them.
#[napi]
pub struct NativeTelemetry {
    id: u32,
}

#[napi]
impl NativeTelemetry {
    /// `traces`: `exact` — spans recorded, and backends sent their ids, which
    /// the host's spans take; `flattened` — spans recorded, backends sent the
    /// caller's `traceparent` unchanged (the host's SDK cannot take ids);
    /// `off` — no spans (the host does not trace). ⚠ The wake-up is unref'd:
    /// telemetry never holds the process open.
    #[napi(constructor)]
    pub fn new(env: Env, on_ready: JsFunction, traces: String) -> napi::Result<Self> {
        let traces = match traces.as_str() {
            "exact" => Traces::Exact,
            "flattened" => Traces::Flattened,
            "off" => Traces::Off,
            other => return Err(napi::Error::from_reason(format!("traces: {other:?} (exact | flattened | off)"))),
        };
        let mut wake: ThreadsafeFunction<(), ErrorStrategy::Fatal> =
            on_ready.create_threadsafe_function(0, |_ctx: napi::threadsafe_function::ThreadSafeCallContext<()>| Ok(Vec::<napi::JsUndefined>::new()))?;
        wake.unref(&env)?;
        let id = NEXT_SINK.fetch_add(1, Ordering::Relaxed);
        sinks().lock().map_err(|_| napi::Error::from_reason("poisoned"))?.insert(id, Sink::new(wake, traces));
        Ok(NativeTelemetry { id })
    }

    #[napi(getter)]
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Everything recorded since the last call.
    #[napi]
    pub fn take(&self) -> Vec<TelemetryEvent> {
        telemetry(self.id).map(|s| s.take()).unwrap_or_default()
    }

    /// Stop delivering. A listener still holding the sink queues into it
    /// unread until it stops.
    #[napi]
    pub fn release(&self) {
        if let Ok(mut map) = sinks().lock() {
            if let Some(sink) = map.remove(&self.id) {
                let _ = sink.wake.clone().abort();
            }
        }
    }
}
