//! `gatecast_proxy::otel` (feature `otel`, docs/OTEL.md): the settings from
//! the standard variables, held to `fixtures/otel-env.json` — the file
//! TypeScript's `otlpSettings` is held to — and `setup` exporting to a
//! collector with the resource it was given.
#![cfg(feature = "otel")]

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use gatecast_proxy::otel::{otlp_settings, parse_otlp_headers, setup, OtlpSignal, SetupOptions, DEFAULT_METRIC_EXPORT_INTERVAL_MS};

#[test]
fn settings_match_the_shared_fixture() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!("../../../packages/gatecast/test/fixtures/otel-env.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let env: HashMap<String, String> = serde_json::from_value(case["env"].clone()).unwrap();
        let lookup = |name: &str| env.get(name).cloned();
        let got = otlp_settings(&lookup, case["defaultServiceName"].as_str().unwrap());
        let signal = |s: &Option<OtlpSignal>| match s {
            None => serde_json::Value::Null,
            Some(OtlpSignal { url, headers }) => serde_json::json!({ "url": url, "headers": headers }),
        };
        let got = serde_json::json!({
            "serviceName": got.service_name,
            "metrics": signal(&got.metrics),
            "traces": signal(&got.traces),
            "metricExportIntervalMs": got.metric_export_interval_ms,
        });
        assert_eq!(got, case["settings"], "{}", case["name"]);
    }
}

#[test]
fn headers_parse_as_the_otlp_specification_encodes_them() {
    let h = parse_otlp_headers(Some("Authorization=Bearer abc==, x-k = v ,=bad,novalue"));
    assert_eq!(h.get("Authorization").map(String::as_str), Some("Bearer abc=="));
    assert_eq!(h.get("x-k").map(String::as_str), Some("v"));
    assert_eq!(h.len(), 2);
    assert!(parse_otlp_headers(None).is_empty());
}

#[test]
fn with_no_endpoint_nothing_is_installed_and_no_runtime_is_needed() {
    let lookup = |_: &str| None;
    let guard = setup(SetupOptions { service_name: "svc".into(), lookup: Some(&lookup), ..SetupOptions::default() }).unwrap();
    assert!(!guard.metrics_enabled() && !guard.traces_enabled());
    assert_eq!((guard.metrics.as_deref(), guard.traces.as_deref()), (None, None));
    assert_eq!(guard.settings.metric_export_interval_ms, DEFAULT_METRIC_EXPORT_INTERVAL_MS);
    assert!(guard.shutdown().is_empty());
}

#[test]
fn an_endpoint_without_a_runtime_is_refused() {
    let lookup = |name: &str| (name == "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").then(|| "http://127.0.0.1:9/v1/metrics".to_string());
    let err = setup(SetupOptions { service_name: "svc".into(), lookup: Some(&lookup), ..SetupOptions::default() }).err();
    assert_eq!(err, Some(gatecast_proxy::otel::SetupError::NoRuntime));
}

/// One POST a collector received: (path, headers, body).
type Received = (String, BTreeMap<String, String>, Vec<u8>);

/// A collector that answers every POST 200 and hands over what it received.
fn collector() -> (u16, mpsc::Receiver<Received>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let tx = tx.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut stream = stream;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let path = line.split_whitespace().nth(1).unwrap_or("").to_string();
                    let mut headers = BTreeMap::new();
                    loop {
                        let mut header = String::new();
                        if reader.read_line(&mut header).unwrap_or(0) == 0 {
                            return;
                        }
                        if header == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = header.split_once(':') {
                            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
                        }
                    }
                    let length = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0usize);
                    let mut body = vec![0; length];
                    if reader.read_exact(&mut body).is_err() {
                        return;
                    }
                    let _ = tx.send((path, headers, body));
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: 0\r\n\r\n");
                }
            });
        }
    });
    (port, rx)
}

/// One test installs the global providers: they are process-wide.
#[test]
fn setup_exports_metrics_with_the_resource_headers_and_interval() {
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let (port, received) = collector();
    let env: HashMap<&str, String> = HashMap::from([
        ("OTEL_EXPORTER_OTLP_ENDPOINT", format!("http://127.0.0.1:{port}/")),
        ("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "x-collector-key=k1".to_string()),
        ("OTEL_METRIC_EXPORT_INTERVAL", "100".to_string()),
    ]);
    let lookup = |name: &str| env.get(name).cloned();
    let guard = setup(SetupOptions {
        service_name: "otel-lib-test".into(),
        service_version: Some("9.9.9".into()),
        resource_attributes: vec![("service.instance.id".into(), "pod-7".into()), ("deployment.environment.name".into(), "env-x".into())],
        lookup: Some(&lookup),
        runtime: Some(runtime.handle().clone()),
    })
    .unwrap();
    assert!(guard.metrics_enabled() && guard.traces_enabled());
    assert_eq!(guard.metrics.as_deref(), Some(format!("http://127.0.0.1:{port}/v1/metrics").as_str()));
    assert_eq!(guard.traces.as_deref(), Some(format!("http://127.0.0.1:{port}/v1/traces").as_str()));
    assert!(guard.errors.is_empty(), "{:?}", guard.errors);
    assert_eq!(guard.settings.metric_export_interval_ms, 100);

    // gatecast's own instruments record into what was installed.
    gatecast_proxy::telemetry::instruments().http_requests.add(1, &[]);

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let left = deadline.checked_duration_since(Instant::now()).expect("no metrics export within 10s");
        let (path, headers, body) = received.recv_timeout(left).expect("no metrics export within 10s");
        if path != "/v1/metrics" {
            continue;
        }
        let has = |needle: &str| body.windows(needle.len()).any(|w| w == needle.as_bytes());
        assert_eq!(headers.get("x-collector-key").map(String::as_str), Some("k1"));
        for needle in ["otel-lib-test", "9.9.9", "service.instance.id", "pod-7", "deployment.environment.name", "env-x"] {
            assert!(has(needle), "the exported resource carries {needle}");
        }
        if has("proxy.http.requests") {
            break;
        }
    }
    let failed = runtime.block_on(async { tokio::task::spawn_blocking(move || guard.shutdown()).await.unwrap() });
    assert!(failed.is_empty(), "{failed:?}");
}
