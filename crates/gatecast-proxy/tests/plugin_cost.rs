//! What a plugin costs under the Rust host (docs/PERFORMANCE.md, "Plugins") —
//! a measurement, not a check, so ignored by default:
//!
//! ```text
//! GATECAST_NOOP_WASM=/path/to/noop.wasm \
//!   cargo test --release -p gatecast-proxy --features components --test plugin_cost -- --ignored --nocapture
//! ```
//!
//! `noop.wasm` is `packages/gatecast/test/fixtures/plugins/noop.ts` compiled
//! with `gatecast compile`; without it only the Rust-authored component is
//! measured. Each is called through the module a route compiles
//! (`plugin:<name>`, marshal and unmarshal included), on a request with four
//! headers, against a native module doing nothing.
#![cfg(feature = "components")]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use gatecast_proxy::module::{Context, Engine, Flow, Module};
use gatecast_proxy::plugin::{route_plugins, MetricsObserver};
use http::{HeaderMap, HeaderValue, Method};

struct Noop;

#[async_trait::async_trait]
impl Module for Noop {
    fn name(&self) -> &str {
        "noop"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::Next
    }
}

fn context() -> Context {
    let mut headers = HeaderMap::new();
    for (name, value) in [("host", "api.example.com"), ("accept", "application/json"), ("user-agent", "measure/1"), ("x-request-id", "abc123")] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    Context::new(Method::GET, "/noop".into(), headers)
}

async fn per_call(module: &dyn Module, calls: u32) -> f64 {
    for _ in 0..1000 {
        let mut ctx = context();
        assert!(matches!(module.on_request(&mut ctx).await, Flow::Next));
    }
    let started = Instant::now();
    for _ in 0..calls {
        let mut ctx = context();
        let _ = module.on_request(&mut ctx).await;
    }
    started.elapsed().as_nanos() as f64 / f64::from(calls)
}

async fn measure(label: &str, file: PathBuf, name: &str) {
    let bytes = std::fs::read(&file).unwrap();
    let size = bytes.len();
    let started = Instant::now();
    let set = gatecast_components::load(vec![(file, bytes)], gatecast_components::Limits::default(), Arc::new(MetricsObserver { telemetry: None }))
        .await
        .unwrap();
    let load_ms = started.elapsed().as_secs_f64() * 1000.0;
    let plugin = set.get(name).unwrap();
    let plugins = route_plugins(&set, "measure", &[name.to_string()]).unwrap();
    let module = plugins[0].hook_module("measure", 0, false).unwrap();
    let ns = per_call(module.as_ref(), 20_000).await;
    println!(
        "{label}: {size} bytes; load (compile + link + first instance) {load_ms:.1} ms, of which compile {:.1} ms; per call {:.2} µs",
        plugin.compile_ms(),
        ns / 1000.0
    );
    // A cold instance: made on first use when none is idle.
    let started = Instant::now();
    let fresh = gatecast_components::load(
        vec![(PathBuf::from("again.wasm"), std::fs::read(plugin.file()).unwrap())],
        gatecast_components::Limits::default(),
        Arc::new(MetricsObserver { telemetry: None }),
    )
    .await
    .unwrap();
    drop(fresh);
    println!("{label}: a second load of the same bytes {:.1} ms", started.elapsed().as_secs_f64() * 1000.0);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: run with --release --ignored --nocapture"]
async fn what_a_plugin_costs() {
    println!("native module (does nothing): per call {:.3} µs", per_call(&Noop, 1_000_000).await / 1000.0);
    measure(
        "Rust-authored component (sandbox.wasm, /noop)",
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../gatecast-components/tests/fixtures/sandbox.wasm")),
        "sandbox",
    )
    .await;
    if let Ok(path) = std::env::var("GATECAST_NOOP_WASM") {
        measure("TypeScript plugin compiled with ComponentizeJS (noop.wasm)", PathBuf::from(path), "noop").await;
    }
}
