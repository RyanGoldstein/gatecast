//! What one routed request costs in the Rust pipeline's own code — routing,
//! the context, the module array, a Rust hook that answers, and building the
//! reply — with nothing on the network. The twin of TypeScript's
//! `bench/request-path-loop.mjs`.
//!
//! ```text
//! cargo bench -p gatecast-proxy --bench request_path
//! GATECAST_BENCH_METRICS=1 cargo bench -p gatecast-proxy --bench request_path
//! GATECAST_BENCH_UNTIMED=1 cargo bench -p gatecast-proxy --bench request_path
//! ```
//!
//! With `GATECAST_BENCH_METRICS=1` a real SDK `MeterProvider` (a manual
//! exporter, not exported during the run) is the global one, so every instrument records;
//! without it the global provider is OpenTelemetry's no-op.
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::handler::{hook, RouteHandler};
use gatecast_proxy::module::{Context, Flow};
use gatecast_proxy::{Backend, ProxyConfig};
use http::{HeaderMap, Request, StatusCode};
use http_body_util::{BodyExt, Empty};

struct Answers(&'static str, &'static str);

#[async_trait::async_trait]
impl RouteHandler for Answers {
    fn name(&self) -> &str {
        self.0
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path(self.1)
    }
    fn hook_mask(&self) -> u8 {
        hook::REQUEST
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/json"));
        Flow::Respond { status: StatusCode::OK, headers, body: Bytes::from_static(b"{\"ok\":true}") }
    }
}

fn config() -> Arc<ProxyConfig> {
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:9".to_string()));
    let mut api = Route::new("api", ShouldHandle::path("/v1/**"));
    api.backend = None;
    let mut web = Route::new("web", ShouldHandle::path("/web/**"));
    web.cors = Some(gatecast_core::cors::CorsPolicy::from_json(&serde_json::json!({ "origins": ["app.example.com"] })).unwrap());
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::new(&[], &[], 404),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![api, web]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.handlers = vec![Arc::new(Answers("api", "/v1/**")), Arc::new(Answers("web", "/web/**"))];
    Arc::new(config)
}

fn request(path: &str, origin: Option<&str>) -> Request<gatecast_proxy::UpstreamBody> {
    let mut builder = Request::builder().uri(path).header("host", "api.example.com");
    if let Some(origin) = origin {
        builder = builder.header("origin", origin);
    }
    builder.body(Empty::<Bytes>::new().map_err(|never| match never {}).boxed()).unwrap()
}

fn main() {
    if std::env::var("GATECAST_BENCH_METRICS").as_deref() == Ok("1") {
        // An in-memory exporter on the default (60 s) interval: every
        // instrument records; nothing is exported during the run.
        let exporter = opentelemetry_sdk::metrics::InMemoryMetricExporter::default();
        let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder().with_periodic_exporter(exporter).build();
        opentelemetry::global::set_meter_provider(provider);
        println!("metrics: SdkMeterProvider registered (in-memory exporter)");
    } else {
        println!("metrics: no MeterProvider (OpenTelemetry no-op)");
    }
    // The untimed loop, as a host with no meter chooses it.
    if std::env::var("GATECAST_BENCH_UNTIMED").as_deref() == Ok("1") {
        gatecast_proxy::telemetry::set_pipeline_metrics(false);
        println!("pipelines: untimed (set_pipeline_metrics(false))");
    }
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let config = config();
    let client = gatecast_proxy::upstream_client(None, None);
    let peer = Some("127.0.0.1:50000".parse().unwrap());
    let iterations = 300_000u32;

    let measure = |label: &str, path: &'static str, origin: Option<&'static str>| {
        rt.block_on(async {
            for _ in 0..30_000 {
                let response = gatecast_proxy::serve_routed_for_bench(request(path, origin), Arc::clone(&config), client.clone(), peer).await.unwrap();
                black_box(response);
            }
        });
        let mut runs = Vec::new();
        for _ in 0..5 {
            let started = Instant::now();
            rt.block_on(async {
                for _ in 0..iterations {
                    let response = gatecast_proxy::serve_routed_for_bench(request(path, origin), Arc::clone(&config), client.clone(), peer).await.unwrap();
                    black_box(response);
                }
            });
            runs.push(started.elapsed().as_nanos() as f64 / f64::from(iterations));
        }
        runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
        println!(
            "{label:<40} median {:>6.0} ns/request  (runs {})",
            runs[2],
            runs.iter().map(|n| format!("{n:.0}")).collect::<Vec<_>>().join(" ")
        );
    };
    measure("hooks · forward (hook answers)", "/v1/things/42", None);
    measure("cors · hooks · forward (hook answers)", "/web/page", Some("https://app.example.com"));
}
