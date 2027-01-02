//! Install the OpenTelemetry SDK for a Rust host (feature `otel`,
//! `docs/OTEL.md`) — the Rust twin of TypeScript's `gatecast/otel`.
//!
//! gatecast records into the OpenTelemetry API (`crate::telemetry`) and never
//! installs a provider by itself, so without a host that does, every metric
//! and span goes nowhere. This is that host's part, from the standard
//! OpenTelemetry variables, with the same names and defaults as TypeScript's
//! `setupTelemetry` (both held to `packages/gatecast/test/fixtures/otel-env.json`):
//!
//! - `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` / `…_TRACES_ENDPOINT` — full
//!   OTLP/HTTP (protobuf) URLs, used as given;
//! - `OTEL_EXPORTER_OTLP_ENDPOINT` — a base; `/v1/metrics`, `/v1/traces`
//!   appended for a signal without its own;
//! - `OTEL_EXPORTER_OTLP_HEADERS` (and `…_METRICS_HEADERS`, `…_TRACES_HEADERS`,
//!   which win per key) — `k=v,k2=v2`;
//! - `OTEL_METRIC_EXPORT_INTERVAL` — ms, default 60000; cumulative temporality;
//! - `OTEL_SERVICE_NAME` — default [`SetupOptions::service_name`].
//!
//! An empty or blank variable is unset. ⚠ Call [`setup`] BEFORE serving: the
//! pipeline creates its instruments from the provider installed when it first
//! records, and one installed later is picked up by nothing.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;

/// `OTEL_METRIC_EXPORT_INTERVAL`'s default: the specification's. ⇄ TypeScript
/// `DEFAULT_METRIC_EXPORT_INTERVAL_MS`.
pub const DEFAULT_METRIC_EXPORT_INTERVAL_MS: u64 = 60_000;

/// Where one signal goes. ⇄ TypeScript `OtlpSignal`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtlpSignal {
    pub url: String,
    pub headers: BTreeMap<String, String>,
}

/// What the variables ask for — the decisions of [`setup`], pure. ⇄
/// TypeScript `OtlpSettings`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtlpSettings {
    pub service_name: String,
    /// `None` exports nothing for the signal.
    pub metrics: Option<OtlpSignal>,
    pub traces: Option<OtlpSignal>,
    pub metric_export_interval_ms: u64,
}

/// `k=v,k2=v2` — the OTLP specification's header encoding. A pair without a
/// name is skipped; a repeated name keeps its last value. ⇄ TypeScript
/// `parseOtlpHeaders`.
pub fn parse_otlp_headers(raw: Option<&str>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for pair in raw.unwrap_or("").split(',') {
        if let Some(eq) = pair.find('=').filter(|eq| *eq > 0) {
            out.insert(pair[..eq].trim().to_string(), pair[eq + 1..].trim().to_string());
        }
    }
    out
}

/// The settings from the variables `lookup` answers, pure. ⇄ TypeScript
/// `otlpSettings(env, defaultServiceName)`.
pub fn otlp_settings(lookup: Lookup<'_>, default_service_name: &str) -> OtlpSettings {
    let get = |name: &str| lookup(name).filter(|v| !v.trim().is_empty());
    let base_headers = parse_otlp_headers(get("OTEL_EXPORTER_OTLP_HEADERS").as_deref());
    let signal = |name: &str| {
        let upper = name.to_ascii_uppercase();
        let url = get(&format!("OTEL_EXPORTER_OTLP_{upper}_ENDPOINT"))
            .or_else(|| get("OTEL_EXPORTER_OTLP_ENDPOINT").map(|base| format!("{}/v1/{name}", base.trim_end_matches('/'))))?;
        let mut headers = base_headers.clone();
        headers.extend(parse_otlp_headers(get(&format!("OTEL_EXPORTER_OTLP_{upper}_HEADERS")).as_deref()));
        Some(OtlpSignal { url, headers })
    };
    // Digits only, as TypeScript's `/^\d+$/`: `u64::from_str` alone would also take `+15000`.
    let interval = get("OTEL_METRIC_EXPORT_INTERVAL")
        .map(|v| v.trim().to_string())
        .filter(|v| v.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|ms| *ms > 0);
    OtlpSettings {
        service_name: get("OTEL_SERVICE_NAME").unwrap_or_else(|| default_service_name.to_string()),
        metrics: signal("metrics"),
        traces: signal("traces"),
        metric_export_interval_ms: interval.unwrap_or(DEFAULT_METRIC_EXPORT_INTERVAL_MS),
    }
}

/// Answers an environment variable: its value, or `None`.
pub type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// [`setup`]'s options. ⇄ TypeScript `SetupTelemetryOptions`.
#[derive(Default)]
pub struct SetupOptions<'a> {
    /// `service.name` unless `OTEL_SERVICE_NAME` says otherwise; also names
    /// gatecast's meter and tracer (`telemetry::init`).
    pub service_name: String,
    /// `service.version` — the server's `version`, typically.
    pub service_version: Option<String>,
    /// More resource attributes (`service.instance.id`,
    /// `deployment.environment.name`, …), after `service.name` and
    /// `service.version`, so one of the same key wins.
    pub resource_attributes: Vec<(String, String)>,
    /// The variables. Default: the process environment.
    pub lookup: Option<Lookup<'a>>,
    /// The tokio runtime the exports run on. Default: the current one, so
    /// call inside it; needed only when something is exported.
    pub runtime: Option<tokio::runtime::Handle>,
}

/// Why [`setup`] installed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetupError {
    /// A signal has an endpoint, but there is no tokio runtime to export on:
    /// not called inside one, and [`SetupOptions::runtime`] not given.
    NoRuntime,
}

impl std::fmt::Display for SetupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SetupError::NoRuntime => f.write_str("OTLP export needs a tokio runtime: call setup inside one, or pass SetupOptions::runtime"),
        }
    }
}

impl std::error::Error for SetupError {}

/// What [`setup`] installed. Flushes and stops the providers on
/// [`shutdown`](Self::shutdown), or on drop. ⇄ TypeScript `TelemetrySetup`.
///
/// ⚠ Both block until the last export finishes, and that export runs on the
/// runtime: call from a blocking thread (`spawn_blocking`) while the runtime
/// still runs, after the server has drained so the last window is exported.
pub struct TelemetryGuard {
    pub settings: OtlpSettings,
    /// The metrics URL, when a MeterProvider was installed.
    pub metrics: Option<String>,
    /// The traces URL, when a TracerProvider was installed.
    pub traces: Option<String>,
    /// Exporters that could not be built (that signal is off), as
    /// `metrics exporter not built: <why>`, for the host to log.
    pub errors: Vec<String>,
    meters: Option<SdkMeterProvider>,
    tracers: Option<SdkTracerProvider>,
}

impl TelemetryGuard {
    pub fn metrics_enabled(&self) -> bool {
        self.meters.is_some()
    }

    pub fn traces_enabled(&self) -> bool {
        self.tracers.is_some()
    }

    /// Flush and stop. Returns what failed, as `metrics shutdown: <why>` /
    /// `traces shutdown: <why>`; empty when both stopped cleanly. Blocking.
    pub fn shutdown(mut self) -> Vec<String> {
        self.stop()
    }

    fn stop(&mut self) -> Vec<String> {
        let mut failed = Vec::new();
        if let Some(m) = self.meters.take() {
            if let Err(e) = m.shutdown() {
                failed.push(format!("metrics shutdown: {e}"));
            }
        }
        if let Some(t) = self.tracers.take() {
            if let Err(e) = t.shutdown() {
                failed.push(format!("traces shutdown: {e}"));
            }
        }
        failed
    }
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        for failed in self.stop() {
            gatecast_core::dp_error!("{}: {failed}", self.settings.service_name);
        }
    }
}

/// The exporters' HTTP client: hyper + rustls (ring), http or https.
///
/// ⚠ The SDK exports from its own thread, where there is no tokio reactor and
/// a hyper client cannot run, so each export is SPAWNED onto the host's
/// runtime (captured at setup) and awaited through a channel.
#[derive(Debug, Clone)]
struct OtlpClient {
    runtime: tokio::runtime::Handle,
    client: hyper_util::client::legacy::Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        http_body_util::Full<bytes::Bytes>,
    >,
}

#[async_trait::async_trait]
impl opentelemetry_http::HttpClient for OtlpClient {
    async fn send_bytes(&self, request: http::Request<bytes::Bytes>) -> Result<http::Response<bytes::Bytes>, opentelemetry_http::HttpError> {
        use http_body_util::BodyExt;
        let client = self.client.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.runtime.spawn(async move {
            let result = async {
                let (parts, body) = request.into_parts();
                let response = tokio::time::timeout(Duration::from_secs(10), client.request(http::Request::from_parts(parts, http_body_util::Full::new(body))))
                    .await
                    .map_err(|_| "OTLP export timed out".to_string())?
                    .map_err(|e| e.to_string())?;
                let (parts, body) = response.into_parts();
                let bytes = body.collect().await.map_err(|e| e.to_string())?.to_bytes();
                Ok::<_, String>(http::Response::from_parts(parts, bytes))
            }
            .await;
            let _ = tx.send(result);
        });
        rx.await.map_err(|_| "OTLP export task stopped".to_string())?.map_err(Into::into)
    }
}

fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// Install the providers the variables ask for, and name gatecast's meter
/// and tracer after the service (`telemetry::init`). Call BEFORE serving.
///
/// It installs, as TypeScript's `setupTelemetry` does: a MeterProvider with a
/// periodic OTLP/HTTP reader (cumulative) when metrics have an endpoint, and a
/// TracerProvider with a batch OTLP/HTTP exporter when traces have one, each
/// as the global provider. The resource is the SDK's defaults (which include
/// `OTEL_RESOURCE_ATTRIBUTES` from the process environment), then
/// `service.name`, `service.version` when given, and `resource_attributes`.
/// With no endpoint it installs nothing, and needs no runtime.
pub fn setup(options: SetupOptions<'_>) -> Result<TelemetryGuard, SetupError> {
    let default_lookup: Lookup<'_> = &process_env;
    let lookup = options.lookup.unwrap_or(default_lookup);
    let settings = otlp_settings(lookup, &options.service_name);
    crate::telemetry::init(&settings.service_name, options.service_version.as_deref());
    let mut guard = TelemetryGuard { settings, metrics: None, traces: None, errors: Vec::new(), meters: None, tracers: None };
    if guard.settings.metrics.is_none() && guard.settings.traces.is_none() {
        return Ok(guard);
    }
    let runtime = match options.runtime {
        Some(runtime) => runtime,
        None => tokio::runtime::Handle::try_current().map_err(|_| SetupError::NoRuntime)?,
    };
    // The client below builds a rustls config, which needs the process's provider.
    crate::ensure_crypto_provider();
    let mut attributes = Vec::new();
    if let Some(version) = &options.service_version {
        attributes.push(KeyValue::new("service.version", version.clone()));
    }
    attributes.extend(options.resource_attributes.into_iter().map(|(k, v)| KeyValue::new(k, v)));
    let resource = Resource::builder().with_service_name(guard.settings.service_name.clone()).with_attributes(attributes).build();
    let client = OtlpClient {
        runtime,
        client: hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build(
            hyper_rustls::HttpsConnectorBuilder::new().with_webpki_roots().https_or_http().enable_http1().build(),
        ),
    };
    let headers = |signal: &OtlpSignal| -> HashMap<String, String> { signal.headers.clone().into_iter().collect() };

    if let Some(signal) = guard.settings.metrics.clone() {
        let built = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_endpoint(signal.url.clone())
            .with_headers(headers(&signal))
            .with_http_client(client.clone())
            .with_temporality(Temporality::Cumulative)
            .build();
        match built {
            Ok(exporter) => {
                let interval = Duration::from_millis(guard.settings.metric_export_interval_ms);
                let reader = PeriodicReader::builder(exporter).with_interval(interval).build();
                let provider = SdkMeterProvider::builder().with_resource(resource.clone()).with_reader(reader).build();
                opentelemetry::global::set_meter_provider(provider.clone());
                guard.meters = Some(provider);
                guard.metrics = Some(signal.url);
            }
            Err(e) => guard.errors.push(format!("metrics exporter not built: {e}")),
        }
    }
    if let Some(signal) = guard.settings.traces.clone() {
        let built = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_endpoint(signal.url.clone())
            .with_headers(headers(&signal))
            .with_http_client(client)
            .build();
        match built {
            Ok(exporter) => {
                let provider = SdkTracerProvider::builder().with_resource(resource).with_batch_exporter(exporter).build();
                opentelemetry::global::set_tracer_provider(provider.clone());
                guard.tracers = Some(provider);
                guard.traces = Some(signal.url);
            }
            Err(e) => guard.errors.push(format!("traces exporter not built: {e}")),
        }
    }
    Ok(guard)
}
