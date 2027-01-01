//! Does the module array cost anything meaningful in an ALL-NATIVE pipeline?
//!
//! ⚠ The suspicion worth testing: `async_trait` desugars to `Box::pin(async
//! move { .. })`, so every module call HEAP-ALLOCATES a future. Four modules is
//! four allocations per request that an inline version does not make.
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use gatecast_proxy::module::{Context, Engine, Flow, Module, Pipeline};
use http::{HeaderMap, Method};

struct Stage(&'static str, fn(&mut Context));

/// Same work, but via the allocation-free path.
struct SyncStage(&'static str, fn(&mut Context));

#[async_trait::async_trait]
impl Module for SyncStage {
    fn name(&self) -> &str { self.0 }
    fn engine(&self) -> Engine { Engine::Native }
    fn on_request_sync(&self, ctx: &mut Context) -> Option<Flow> {
        (self.1)(ctx);
        Some(Flow::Next)
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow { unreachable!() }
}

#[async_trait::async_trait]
impl Module for Stage {
    fn name(&self) -> &str {
        self.0
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        (self.1)(ctx);
        Flow::Next
    }
}

fn auth(ctx: &mut Context) {
    ctx.principal = Some(gatecast_proxy::module::Principal { id: "u".into(), claims: "{}".into(), ..Default::default() });
}
fn hook(ctx: &mut Context) {
    ctx.headers.insert("x-hook", http::HeaderValue::from_static("1"));
}
fn route(ctx: &mut Context) {
    ctx.backend = Some("api".into());
}
fn forward(ctx: &mut Context) {
    ctx.response = Some(gatecast_proxy::module::ResponseParts { status: http::StatusCode::OK, headers: HeaderMap::new(), body: None, trailers: None });
}

fn ctx() -> Context {
    Context::new(Method::GET, "/v1/thing".into(), HeaderMap::new())
}

fn main() {
    // The controller's own cost, as with no meter: the untimed loop
    // (`GATECAST_BENCH_TIMED=1` measures the timed one).
    gatecast_proxy::telemetry::set_pipeline_metrics(std::env::var("GATECAST_BENCH_TIMED").as_deref() == Ok("1"));
    let iter = 1_000_000u32;
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();

    // 1. Inline: what the code looked like before modules.
    let inline = || {
        let mut c = ctx();
        auth(&mut c);
        hook(&mut c);
        route(&mut c);
        forward(&mut c);
        black_box(&c);
    };
    for _ in 0..100_000 { inline(); }
    let t = Instant::now();
    for _ in 0..iter { inline(); }
    let a = t.elapsed().as_nanos() as f64 / iter as f64;

    // 2. The module array, dyn-dispatched, async_trait futures and all.
    let pipeline = Pipeline::new(
        "bench",
        vec![
            Arc::new(Stage("auth", auth)) as Arc<dyn Module>,
            Arc::new(Stage("hook", hook)),
            Arc::new(Stage("route", route)),
            Arc::new(Stage("forward", forward)),
        ],
    );
    rt.block_on(async {
        for _ in 0..100_000 {
            let mut c = ctx();
            black_box(pipeline.run(&mut c).await);
        }
    });
    let t = Instant::now();
    rt.block_on(async {
        for _ in 0..iter {
            let mut c = ctx();
            black_box(pipeline.run(&mut c).await);
        }
    });
    let b = t.elapsed().as_nanos() as f64 / iter as f64;

    // 3. The same array, modules using the sync path.
    let sync_pipeline = Pipeline::new(
        "bench",
        vec![
            Arc::new(SyncStage("auth", auth)) as Arc<dyn Module>,
            Arc::new(SyncStage("hook", hook)),
            Arc::new(SyncStage("route", route)),
            Arc::new(SyncStage("forward", forward)),
        ],
    );
    rt.block_on(async {
        for _ in 0..100_000 { let mut c = ctx(); black_box(sync_pipeline.run(&mut c).await); }
    });
    let t = Instant::now();
    rt.block_on(async {
        for _ in 0..iter { let mut c = ctx(); black_box(sync_pipeline.run(&mut c).await); }
    });
    let d = t.elapsed().as_nanos() as f64 / iter as f64;

    println!("all-native pipeline, 4 stages, {iter} iterations\n");
    println!("  inline (pre-module)          {a:>7.1} ns/request");
    println!("  Pipeline::run (dyn + async)  {b:>7.1} ns/request");
    println!("  Pipeline::run (sync path)    {d:>7.1} ns/request");
    println!("\n  async_trait overhead: {:.1} ns/request ({:.1} ns/module)", b - a, (b - a) / 4.0);
    println!("  sync path overhead:   {:.1} ns/request ({:.1} ns/module)", d - a, (d - a) / 4.0);
}
