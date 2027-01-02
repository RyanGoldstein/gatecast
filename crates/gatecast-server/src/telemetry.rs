//! OTLP export for the standalone binary: `gatecast_proxy::otel` (feature
//! `otel`, `docs/OTEL.md`), which any Rust host can use the same way.
//!
//! The gatecast crates record into the OpenTelemetry API and never install a
//! provider — the host does. This binary is its own host, so it installs one
//! from the standard OpenTelemetry variables (`OTEL_EXPORTER_OTLP_*ENDPOINT`,
//! `…_HEADERS`, `OTEL_METRIC_EXPORT_INTERVAL`, `OTEL_SERVICE_NAME` — default
//! `gatecast-server`), and records nowhere without them. What is left here is
//! the binary's own: its log lines and the policy summary's telemetry line.

use gatecast_proxy::otel::{self, SetupOptions, TelemetryGuard};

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

/// The startup line: whether export is on, and where.
pub fn summary(telemetry: &TelemetryGuard) -> String {
    match (&telemetry.metrics, &telemetry.traces) {
        (None, None) => "gatecast-server: telemetry export: off (no OTEL_EXPORTER_OTLP_*ENDPOINT)".into(),
        (m, t) => format!(
            "gatecast-server: telemetry export: on (OTLP/HTTP; metrics {}, traces {})",
            m.as_deref().unwrap_or("off"),
            t.as_deref().unwrap_or("off"),
        ),
    }
}

/// Install the providers the variables ask for. Call inside the tokio
/// runtime, before serving.
pub fn setup(lookup: &dyn Fn(&str) -> Option<String>, service_version: &str) -> TelemetryGuard {
    let options = SetupOptions {
        service_name: "gatecast-server".to_string(),
        service_version: Some(service_version.to_string()),
        lookup: Some(lookup),
        ..SetupOptions::default()
    };
    let telemetry = otel::setup(options).unwrap_or_else(|e| {
        gatecast_core::dp_error!("gatecast-server: telemetry: {e}");
        std::process::exit(2);
    });
    for failed in &telemetry.errors {
        gatecast_core::dp_error!("gatecast-server: {failed}");
    }
    let _ = INSTALLED.set((telemetry.metrics_enabled(), telemetry.traces_enabled()));
    telemetry
}

/// Flush and stop — after the drain, so the last window is exported.
/// Blocking: call from a blocking thread.
pub fn shutdown(telemetry: TelemetryGuard) {
    for failed in telemetry.shutdown() {
        gatecast_core::dp_error!("gatecast-server: {failed}");
    }
}
