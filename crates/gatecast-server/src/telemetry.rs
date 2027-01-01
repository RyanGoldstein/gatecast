//! OTLP export for the standalone binary.
//!
//! The gatecast crates record into the OpenTelemetry API and never install a
//! provider — the host does. This binary is its own host, so it installs one
//! from the standard OpenTelemetry variables (the same ones the TypeScript
//! runtime's host reads), and records nowhere without them:
//!
//! - `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`
//!   — full OTLP/HTTP (protobuf) URLs, used as given;
//! - `OTEL_EXPORTER_OTLP_ENDPOINT` — a base URL; `/v1/metrics` and
//!   `/v1/traces` are appended for a signal with no endpoint of its own;
//! - `OTEL_EXPORTER_OTLP_HEADERS` (and `…_METRICS_HEADERS`, `…_TRACES_HEADERS`,
//!   which win per key) — `k=v,k2=v2`;
//! - `OTEL_METRIC_EXPORT_INTERVAL` — ms, default 60000 (the specification's);
//!   cumulative temporality;
//! - `OTEL_SERVICE_NAME` — default `gatecast-server`; also names the meter
//!   and tracer (`gatecast_proxy::telemetry::init`).
//!
//! An empty variable is unset. ⚠ Installed BEFORE anything is served: the
//! pipeline creates its instruments from the provider installed when it first
//! records, and one installed later is picked up by nothing.

use std::collections::HashMap;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;

/// `k=v,k2=v2` — the OTLP specification's header encoding.
pub fn parse_headers(raw: Option<&str>) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for pair in raw.unwrap_or("").split(',') {
        if let Some(eq) = pair.find('=').filter(|eq| *eq > 0) {
            out.insert(pair[..eq].trim().to_string(), pair[eq + 1..].trim().to_string());
        }
    }
    out
}

/// Where one signal goes: its own endpoint as given, else the base endpoint
/// with the signal's path (`v1/metrics`, `v1/traces`) appended.
pub fn signal_endpoint(lookup: &dyn Fn(&str) -> Option<String>, signal: &str) -> Option<String> {
    let own = lookup(&format!("OTEL_EXPORTER_OTLP_{}_ENDPOINT", signal.to_ascii_uppercase()));
    if own.is_some() {
        return own;
    }
    lookup("OTEL_EXPORTER_OTLP_ENDPOINT").map(|base| format!("{}/v1/{signal}", base.trim_end_matches('/')))
}

/// Which providers [`setup`] installed: (metrics, traces), for the policy summary.
static INSTALLED: std::sync::OnceLock<(bool, bool)> = std::sync::OnceLock::new();

/// The policy summary's telemetry line — the TypeScript summary's wording
/// (without the OTLP variables, the line `fixtures/policy-summary.json` pins).
pub fn summary_line() -> String {
    match INSTALLED.get().copied().unwrap_or((false, false)) {
        (false, false) => "  telemetry: NO SDK REGISTERED — every metric and span is a no-op and NOTHING is \
             exported (gatecast-server installs no MeterProvider or TracerProvider)"
            .to_string(),
        (meters, tracers) => format!(
            "  telemetry: metrics {}; traces {}",
            if meters { "recorded (a MeterProvider is registered)" } else { "NOT recorded (no MeterProvider)" },
            if tracers { "recorded (a TracerProvider is registered)" } else { "NOT recorded (no TracerProvider)" },
        ),
    }
}

/// What [`setup`] installed, to flush on shutdown.
pub struct Telemetry {
    pub metrics: Option<String>,
    pub traces: Option<String>,
    meters: Option<SdkMeterProvider>,
    tracers: Option<SdkTracerProvider>,
}

impl Telemetry {
    /// The startup line: whether export is on, and where.
    pub fn summary(&self) -> String {
        match (&self.metrics, &self.traces) {
            (None, None) => "gatecast-server: telemetry export: off (no OTEL_EXPORTER_OTLP_*ENDPOINT)".into(),
            (m, t) => format!(
                "gatecast-server: telemetry export: on (OTLP/HTTP; metrics {}, traces {})",
                m.as_deref().unwrap_or("off"),
                t.as_deref().unwrap_or("off"),
            ),
        }
    }

    /// Flush and stop — after the drain, so the last window is exported.
    /// Blocking: call from a blocking thread.
    pub fn shutdown(self) {
        if let Some(m) = self.meters {
            if let Err(e) = m.shutdown() {
                gatecast_core::dp_error!("gatecast-server: metrics shutdown: {e}");
            }
        }
        if let Some(t) = self.tracers {
            if let Err(e) = t.shutdown() {
                gatecast_core::dp_error!("gatecast-server: traces shutdown: {e}");
            }
        }
    }
}

/// The exporters' HTTP client: hyper + rustls (ring), http or https.
///
/// ⚠ The SDK exports from its own thread, where there is no tokio reactor and
/// a hyper client cannot run, so each export is SPAWNED onto the server's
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

/// Install the providers the variables ask for. Call inside the tokio
/// runtime, before serving.
pub fn setup(lookup: &dyn Fn(&str) -> Option<String>, service_version: &str) -> Telemetry {
    let service_name = lookup("OTEL_SERVICE_NAME").unwrap_or_else(|| "gatecast-server".into());
    gatecast_proxy::telemetry::init(&service_name, Some(service_version));
    let metrics = signal_endpoint(lookup, "metrics");
    let traces = signal_endpoint(lookup, "traces");
    if metrics.is_none() && traces.is_none() {
        return Telemetry { metrics, traces, meters: None, tracers: None };
    }
    let resource = Resource::builder()
        .with_service_name(service_name)
        .with_attributes([KeyValue::new("service.version", service_version.to_string())])
        .build();
    let base_headers = parse_headers(lookup("OTEL_EXPORTER_OTLP_HEADERS").as_deref());
    let headers_for = |signal: &str| {
        let mut headers = base_headers.clone();
        headers.extend(parse_headers(lookup(&format!("OTEL_EXPORTER_OTLP_{}_HEADERS", signal.to_ascii_uppercase())).as_deref()));
        headers
    };
    let client = OtlpClient {
        runtime: tokio::runtime::Handle::current(),
        client: hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build(
            hyper_rustls::HttpsConnectorBuilder::new().with_webpki_roots().https_or_http().enable_http1().build(),
        ),
    };

    let meters = metrics.clone().and_then(|url| {
        let exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_endpoint(url)
            .with_headers(headers_for("metrics"))
            .with_http_client(client.clone())
            .with_temporality(Temporality::Cumulative)
            .build()
            .map_err(|e| gatecast_core::dp_error!("gatecast-server: metrics exporter not built: {e}"))
            .ok()?;
        let interval = lookup("OTEL_METRIC_EXPORT_INTERVAL").and_then(|v| v.trim().parse::<u64>().ok()).filter(|ms| *ms > 0).unwrap_or(60_000);
        let reader = PeriodicReader::builder(exporter).with_interval(Duration::from_millis(interval)).build();
        let provider = SdkMeterProvider::builder().with_resource(resource.clone()).with_reader(reader).build();
        opentelemetry::global::set_meter_provider(provider.clone());
        Some(provider)
    });
    let tracers = traces.clone().and_then(|url| {
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_endpoint(url)
            .with_headers(headers_for("traces"))
            .with_http_client(client.clone())
            .build()
            .map_err(|e| gatecast_core::dp_error!("gatecast-server: traces exporter not built: {e}"))
            .ok()?;
        let provider = SdkTracerProvider::builder().with_resource(resource.clone()).with_batch_exporter(exporter).build();
        opentelemetry::global::set_tracer_provider(provider.clone());
        Some(provider)
    });
    let _ = INSTALLED.set((meters.is_some(), tracers.is_some()));
    Telemetry {
        metrics: meters.as_ref().and(metrics),
        traces: tracers.as_ref().and(traces),
        meters,
        tracers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_parse_as_the_otlp_specification_encodes_them() {
        let h = parse_headers(Some("Authorization=Bearer abc==, x-k = v ,=bad,novalue"));
        assert_eq!(h.get("Authorization").map(String::as_str), Some("Bearer abc=="));
        assert_eq!(h.get("x-k").map(String::as_str), Some("v"));
        assert_eq!(h.len(), 2);
        assert!(parse_headers(None).is_empty());
    }

    #[test]
    fn a_signal_endpoint_wins_over_the_base_which_gets_the_signal_path() {
        let vars = |pairs: &'static [(&'static str, &'static str)]| move |name: &str| pairs.iter().find(|(k, _)| *k == name).map(|(_, v)| v.to_string());
        let base = vars(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318/")]);
        assert_eq!(signal_endpoint(&base, "metrics").as_deref(), Some("http://collector:4318/v1/metrics"));
        assert_eq!(signal_endpoint(&base, "traces").as_deref(), Some("http://collector:4318/v1/traces"));
        let own = vars(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://a:4318"), ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://b/m")]);
        assert_eq!(signal_endpoint(&own, "metrics").as_deref(), Some("http://b/m"));
        assert_eq!(signal_endpoint(&vars(&[]), "metrics"), None);
    }
}
