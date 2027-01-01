//! What a compiled pipeline RECORDS, read back through an in-memory SDK —
//! ⇄ TypeScript `test/pipeline-metrics.test.ts`: one
//! `proxy.pipeline.module.duration` point per module and phase that RAN, and
//! one `proxy.pipeline.crossings` per engine boundary the request REACHED,
//! each way.
//!
//! One test, because the meter provider is process-global and the
//! instruments are created once from whatever provider is installed first.

use std::collections::BTreeMap;
use std::sync::Arc;

use gatecast_proxy::exchange::{self, Delegate, DelegateFuture, RequestHead};
use gatecast_proxy::module::{Context, Engine, Flow, Module, Pipeline};
use gatecast_proxy::{Backend, ProxyConfig, UpstreamBody};
use http::{HeaderMap, Method, StatusCode};
use opentelemetry::Value;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};

struct Step {
    name: &'static str,
    engine: Engine,
    refuses: bool,
    responds: bool,
}

#[async_trait::async_trait]
impl Module for Step {
    fn name(&self) -> &str {
        self.name
    }
    fn engine(&self) -> Engine {
        self.engine
    }
    fn has_response_phase(&self) -> bool {
        self.responds
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        if self.refuses {
            Flow::reject(StatusCode::FORBIDDEN, "no")
        } else {
            Flow::Next
        }
    }
}

fn step(name: &'static str, engine: Engine, refuses: bool, responds: bool) -> Arc<dyn Module> {
    Arc::new(Step { name, engine, refuses, responds })
}

/// Answers every hand-over with an empty 200, built by `exchange::reply` —
/// the unmarshal step.
struct Answers;

impl Delegate for Answers {
    fn exchange(&self, _head: RequestHead, _body: UpstreamBody, _upgrade: Option<hyper::upgrade::OnUpgrade>) -> DelegateFuture {
        Box::pin(async move {
            let (sink, source) = gatecast_proxy::chunks::chunk_pipe(1);
            sink.finish();
            exchange::reply(200, &[], source, Arc::default())
        })
    }
}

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

#[tokio::test]
async fn a_pipeline_records_its_modules_and_the_crossings_it_reached() {
    let exporter = InMemoryMetricExporter::default();
    let meters = SdkMeterProvider::builder().with_periodic_exporter(exporter.clone()).build();
    opentelemetry::global::set_meter_provider(meters.clone());

    // native → js → native → js: three boundaries, but the js `auth` refuses,
    // so the request reaches only the first.
    let pipeline = Pipeline::with_metrics(
        "api",
        vec![
            step("respond", Engine::Native, false, true),
            step("auth", Engine::Js, true, false),
            step("hooks", Engine::Native, false, false),
            step("forward", Engine::Js, false, false),
        ],
        true,
    );
    assert_eq!(pipeline.crossings(), 3);
    for _ in 0..2 {
        let mut ctx = Context::new(Method::GET, "/x".into(), HeaderMap::new());
        pipeline.run(&mut ctx).await;
    }
    // Untimed: records nothing.
    let untimed = Pipeline::with_metrics("quiet", vec![step("respond", Engine::Native, false, true)], false);
    untimed.run(&mut Context::new(Method::GET, "/x".into(), HeaderMap::new())).await;

    // A hand-over: the native listener gives a request no route matched to
    // the other pipeline — one crossing each way, marshal and unmarshal timed.
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:9"));
    config.delegate_exchange = Some(Arc::new(Answers));
    config.policy = Some(Arc::new(gatecast_core::pipeline::PolicySet {
        filter: gatecast_core::paths::PathFilter::new(&[], &[], 404),
        auth_paths: gatecast_core::paths::AuthPathPolicy::default(),
        router: gatecast_core::route::Router::new(vec![gatecast_core::route::Route::new("api", gatecast_core::route::ShouldHandle::path("/api/**"))]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    let config = Arc::new(config);
    let request = http::Request::builder()
        .uri("/elsewhere")
        .body(http_body_util::BodyExt::boxed(http_body_util::BodyExt::map_err(http_body_util::Empty::<bytes::Bytes>::new(), |never| match never {})))
        .unwrap();
    let response = gatecast_proxy::serve_routed_for_bench(request, Arc::clone(&config), gatecast_proxy::upstream_client(None, None), None)
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    meters.force_flush().unwrap();
    let metrics = exporter.get_finished_metrics().unwrap();
    let latest = &metrics[metrics.len() - 1..];

    let module = |name: &str, engine: &str, phase: &str| {
        (attrs(&[("engine", engine), ("module", name), ("phase", phase), ("route", "api")]), 2.0)
    };
    let mut want = vec![
        module("respond", "native", "request"),
        module("auth", "js", "request"),
        module("respond", "native", "response"),
    ];
    want.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(points(latest, "proxy.pipeline.module.duration"), want);

    let mut crossings = vec![
        (attrs(&[("boundary", "module"), ("direction", "request"), ("from_engine", "native"), ("route", "api"), ("to_engine", "js")]), 2.0),
        (attrs(&[("boundary", "module"), ("direction", "response"), ("from_engine", "js"), ("route", "api"), ("to_engine", "native")]), 2.0),
        (attrs(&[("boundary", "listener"), ("direction", "request"), ("from_engine", "native"), ("route", "(unrouted)"), ("to_engine", "js")]), 1.0),
        (attrs(&[("boundary", "listener"), ("direction", "response"), ("from_engine", "js"), ("route", "(unrouted)"), ("to_engine", "native")]), 1.0),
    ];
    crossings.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(points(latest, "proxy.pipeline.crossings"), crossings);
    let mut steps = vec![
        (attrs(&[("boundary", "listener"), ("direction", "request"), ("from_engine", "native"), ("route", "(unrouted)"), ("step", "marshal"), ("to_engine", "js")]), 1.0),
        (attrs(&[("boundary", "listener"), ("direction", "response"), ("from_engine", "js"), ("route", "(unrouted)"), ("step", "unmarshal"), ("to_engine", "native")]), 1.0),
    ];
    steps.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(points(latest, "proxy.pipeline.crossing.duration"), steps);
}
