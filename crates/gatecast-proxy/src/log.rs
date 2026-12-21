//! `overrideConsole` — every line the proxy prints also becomes an
//! OpenTelemetry log record, as TypeScript's `initTelemetry({ overrideConsole:
//! true })` makes of `console.log` / `warn` / `error`.
//!
//! The lines come from `gatecast_core`'s console ([`gatecast_core::dp_info!`] and
//! friends), which keep printing exactly as before; this installs the sink
//! that also emits them. Opt-in, as in TypeScript — and since the Rust API has
//! no global logger provider, the host passes its own (built with the SDK and
//! an exporter it chose). The library depends on the API alone.

use std::sync::Arc;

use gatecast_core::log::{set_sink, Level};
use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry::InstrumentationScope;

/// Emit every printed line through `provider`, under the instrumentation
/// scope `service_name` / `service_version` (TypeScript's
/// `logs.getLogger(serviceName, serviceVersion)`): `INFO` for `dp_info!`,
/// `WARN` for `dp_warn!`, `ERROR` for `dp_error!`, the line as the body.
/// Replaces any earlier override.
pub fn override_console<P>(provider: &P, service_name: &str, service_version: Option<&str>)
where
    P: LoggerProvider,
    P::Logger: Send + Sync + 'static,
{
    let mut scope = InstrumentationScope::builder(service_name.to_string());
    if let Some(version) = service_version {
        scope = scope.with_version(version.to_string());
    }
    let logger = provider.logger_with_scope(scope.build());
    set_sink(Some(Arc::new(move |level: Level, line: &str| {
        let (number, text) = match level {
            Level::Info => (Severity::Info, "INFO"),
            Level::Warn => (Severity::Warn, "WARN"),
            Level::Error => (Severity::Error, "ERROR"),
        };
        let mut record = logger.create_log_record();
        record.set_severity_number(number);
        record.set_severity_text(text);
        record.set_body(AnyValue::from(line.to_string()));
        logger.emit(record);
    })));
}

/// Stop emitting — TypeScript's `restoreConsole`. Printing continues.
pub fn restore_console() {
    set_sink(None);
}

/// The rejection line (`gatecast_core::rejection_log`, `docs/REJECTIONS.md`)
/// for a request this proxy refused: one warning, on by default.
/// ⇄ TypeScript `logRejection`.
pub fn rejected(
    status: http::StatusCode,
    refusal: gatecast_core::rejection_log::Refusal,
    kind: gatecast_core::rejection_log::Kind,
    method: &http::Method,
    path: &str,
    route: Option<&str>,
) {
    gatecast_core::rejection_log::emit(&gatecast_core::rejection_log::Rejection {
        prefix: "gatecast-proxy",
        status: status.as_u16(),
        reason: refusal.reason,
        kind,
        method: method.as_str(),
        path,
        route,
        expired_seconds_ago: refusal.expired_seconds_ago,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLoggerProvider};

    #[test]
    fn every_printed_line_becomes_a_log_record_until_restored() {
        let exporter = InMemoryLogExporter::default();
        let provider = SdkLoggerProvider::builder().with_simple_exporter(exporter.clone()).build();
        override_console(&provider, "gatecast", Some("9.9.9"));
        gatecast_core::dp_info!("info {}", 1);
        gatecast_core::dp_warn!("careful");
        gatecast_core::dp_error!("broken");
        restore_console();
        gatecast_core::dp_error!("not exported");

        let records = exporter.get_emitted_logs().unwrap();
        let mine: Vec<(Option<Severity>, Option<&'static str>, String, String)> = records
            .iter()
            .filter(|r| r.instrumentation.name() == "gatecast")
            .map(|r| {
                let body = match r.record.body() {
                    Some(AnyValue::String(s)) => s.to_string(),
                    _ => String::new(),
                };
                (r.record.severity_number(), r.record.severity_text(), body, r.instrumentation.version().unwrap_or_default().to_string())
            })
            .filter(|(_, _, body, _)| ["info 1", "careful", "broken", "not exported"].contains(&body.as_str()))
            .collect();
        assert_eq!(
            mine,
            vec![
                (Some(Severity::Info), Some("INFO"), "info 1".to_string(), "9.9.9".to_string()),
                (Some(Severity::Warn), Some("WARN"), "careful".to_string(), "9.9.9".to_string()),
                (Some(Severity::Error), Some("ERROR"), "broken".to_string(), "9.9.9".to_string()),
            ]
        );
    }
}
