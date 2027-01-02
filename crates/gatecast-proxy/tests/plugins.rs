//! A route with a WebAssembly plugin, through the Rust proxy — ⇄ TypeScript
//! `test/plugins-metrics.test.ts`: the plugin's modules in the compiled array
//! (`auth:<name>` after `authorize`, `plugin:<name>` before `forward`, both
//! `engine: wasm`), what they do to a request and its response, and what
//! they record — the crossings, each call's marshal and unmarshal steps, and
//! the host's `proxy.plugin.*`.
//!
//! One test, because the meter provider is process-global.
#![cfg(feature = "components")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::plugin::{route_plugins, MetricsObserver};
use gatecast_proxy::{Backend, ProxyConfig};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Empty};
use opentelemetry::Value;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn points(metrics: &[opentelemetry_sdk::metrics::data::ResourceMetrics], name: &str) -> Vec<(BTreeMap<String, String>, f64)> {
    let mut out = Vec::new();
    for rm in metrics {
        for sm in rm.scope_metrics() {
            for m in sm.metrics().filter(|m| m.name() == name) {
                let attrs = |kvs: &mut dyn Iterator<Item = &opentelemetry::KeyValue>| {
                    kvs.map(|kv| {
                        let value = match &kv.value {
                            Value::String(s) => s.to_string(),
                            other => other.to_string(),
                        };
                        (kv.key.to_string(), value)
                    })
                    .collect::<BTreeMap<_, _>>()
                };
                match m.data() {
                    AggregatedMetrics::U64(MetricData::Sum(s)) => {
                        out.extend(s.data_points().map(|p| (attrs(&mut p.attributes()), p.value() as f64)))
                    }
                    AggregatedMetrics::I64(MetricData::Sum(s)) => {
                        out.extend(s.data_points().map(|p| (attrs(&mut p.attributes()), p.value() as f64)))
                    }
                    AggregatedMetrics::F64(MetricData::Histogram(h)) => {
                        out.extend(h.data_points().map(|p| (attrs(&mut p.attributes()), p.count() as f64)))
                    }
                    _ => {}
                }
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

/// A backend answering 200 "ok" to anything.
async fn backend() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
                    .await;
            });
        }
    });
    authority
}

async fn get(config: &Arc<ProxyConfig>, headers: &[(&str, &str)]) -> http::Response<gatecast_proxy::ProxyBody> {
    let mut builder = Request::builder().uri("/w/x").header("host", "api.example.com");
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = builder.body(Empty::<Bytes>::new().map_err(|never| match never {}).boxed()).unwrap();
    gatecast_proxy::serve_routed_for_bench(request, Arc::clone(config), gatecast_proxy::upstream_client(None, None), None).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_route_runs_its_plugin_and_records_it() {
    let exporter = InMemoryMetricExporter::default();
    let meters = SdkMeterProvider::builder().with_periodic_exporter(exporter.clone()).build();
    opentelemetry::global::set_meter_provider(meters.clone());

    let wasm = std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/../gatecast-components/tests/fixtures/sandbox.wasm")).unwrap();
    let set = gatecast_components::load(
        vec![(PathBuf::from("sandbox.wasm"), wasm)],
        gatecast_components::Limits::default(),
        Arc::new(MetricsObserver { telemetry: None }),
    )
    .await
    .unwrap();

    let mut config = ProxyConfig::new(Backend::http(backend().await));
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::new(&[], &[], 404),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![Route::new("wasm", ShouldHandle::path("/w/**"))]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.route_plugins.insert("wasm".into(), route_plugins(&set, "wasm", &["sandbox".to_string()]).unwrap());
    let config = Arc::new(config);

    let table = config.pipelines.table(&config);
    let names: Vec<&str> = table.route(0).modules().iter().map(|m| m.name()).collect();
    assert_eq!(names, ["respond", "authorize", "auth:sandbox", "plugin:sandbox", "forward"]);

    // Through the backend: the response phase ran.
    let res = get(&config, &[]).await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers().get("x-plugin-response").map(|v| v.to_str().unwrap()), Some("GET"));
    // The plugin's refusals.
    assert_eq!(get(&config, &[("authorization", "Bearer bad")]).await.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(get(&config, &[("x-deny", "no")]).await.status(), StatusCode::FORBIDDEN);

    meters.force_flush().unwrap();
    let metrics = exporter.get_finished_metrics().unwrap();
    let route = |name: &str| points(&metrics, name).into_iter().filter(|(a, _)| a.get("route").map(String::as_str) == Some("wasm")).collect::<Vec<_>>();

    let modules: Vec<String> = route("proxy.pipeline.module.duration")
        .iter()
        .map(|(a, _)| format!("{}:{}:{}", a["module"], a["phase"], a["engine"]))
        .collect();
    for expected in ["auth:sandbox:request:wasm", "plugin:sandbox:request:wasm", "plugin:sandbox:response:wasm"] {
        assert!(modules.contains(&expected.to_string()), "{expected} in {modules:?}");
    }

    let steps = route("proxy.pipeline.crossing.duration");
    let step = |from: &str, to: &str, direction: &str, step: &str| {
        let wanted = attrs(&[("route", "wasm"), ("from_engine", from), ("to_engine", to), ("direction", direction), ("boundary", "module"), ("step", step)]);
        steps.iter().find(|(a, _)| *a == wanted).map(|(_, n)| *n)
    };
    // Three requests reached authenticate; the first and the x-deny one reached on-request; only the first, on-response.
    assert_eq!(step("native", "wasm", "request", "marshal"), Some(5.0));
    assert_eq!(step("wasm", "native", "request", "unmarshal"), Some(5.0));
    assert_eq!(step("native", "wasm", "response", "marshal"), Some(1.0));
    assert_eq!(step("wasm", "native", "response", "unmarshal"), Some(1.0));

    let crossings = route("proxy.pipeline.crossings");
    assert!(
        crossings.iter().any(|(a, _)| *a == attrs(&[("route", "wasm"), ("from_engine", "native"), ("to_engine", "wasm"), ("direction", "request"), ("boundary", "module")])),
        "{crossings:?}"
    );

    assert_eq!(points(&metrics, "proxy.plugin.compile.duration"), vec![(attrs(&[("plugin", "sandbox")]), 1.0)]);
    let instantiated = points(&metrics, "proxy.plugin.instantiate.duration");
    assert_eq!(instantiated.len(), 1);
    assert!(instantiated[0].1 >= 1.0);
    let instances: BTreeMap<String, f64> = points(&metrics, "proxy.plugin.instances").into_iter().map(|(a, n)| (a["state"].clone(), n)).collect();
    assert_eq!(instances.get("busy"), Some(&0.0), "{instances:?}");
    assert!(instances.get("idle").copied().unwrap_or(0.0) >= 1.0, "{instances:?}");
}
