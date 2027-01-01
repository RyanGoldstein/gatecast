//! The module contract: a pipeline is an array, and the array IS the plan.
#![allow(non_snake_case)]

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

use bytes::Bytes;
use gatecast_proxy::module::{Context, Engine, Flow, Module, Pipeline};
use http::{HeaderMap, Method, StatusCode};

/// Records the order it was called in, so a test can assert SEQUENCE and not
/// merely that something ran.
struct Recorder {
    name: &'static str,
    engine: Engine,
    log: Arc<Mutex<Vec<String>>>,
    request: fn() -> Flow,
    responds: bool,
}

impl Recorder {
    fn new(name: &'static str, engine: Engine, log: Arc<Mutex<Vec<String>>>) -> Self {
        Recorder { name, engine, log, request: || Flow::Next, responds: false }
    }
    fn returning(mut self, request: fn() -> Flow) -> Self {
        self.request = request;
        self
    }
    fn with_response(mut self) -> Self {
        self.responds = true;
        self
    }
    fn arc(self) -> Arc<dyn Module> {
        Arc::new(self)
    }
}

#[async_trait::async_trait]
impl Module for Recorder {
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
        self.log.lock().unwrap().push(format!("{}:request", self.name));
        (self.request)()
    }
    async fn on_response(&self, _ctx: &mut Context) -> Flow {
        self.log.lock().unwrap().push(format!("{}:response", self.name));
        Flow::Next
    }
}

fn ctx() -> Context {
    Context::new(Method::GET, "/v1/thing".into(), HeaderMap::new())
}

fn log() -> Arc<Mutex<Vec<String>>> {
    Arc::new(Mutex::new(Vec::new()))
}

#[tokio::test]
async fn request_modules_run_in_ARRAY_ORDER() {
    let seen = log();
    let pipeline = Pipeline::new(
        "route",
        vec![
            Recorder::new("auth", Engine::Native, seen.clone()).arc(),
            Recorder::new("hook", Engine::Native, seen.clone()).arc(),
            Recorder::new("forward", Engine::Native, seen.clone()).arc(),
        ],
    );

    pipeline.run(&mut ctx()).await;

    // ⚠ Not `contains` — the whole point of an array is that position is
    // meaningful. auth must precede the hook, or a hook sees an unauthenticated
    // principal.
    assert_eq!(
        *seen.lock().unwrap(),
        vec!["auth:request", "hook:request", "forward:request"]
    );
}

#[tokio::test]
async fn response_modules_run_in_REVERSE_so_a_wrapper_unwraps_AFTER_what_it_wrapped() {
    let seen = log();
    let pipeline = Pipeline::new(
        "route",
        vec![
            Recorder::new("outer", Engine::Native, seen.clone()).with_response().arc(),
            Recorder::new("inner", Engine::Native, seen.clone()).with_response().arc(),
        ],
    );

    pipeline.run(&mut ctx()).await;

    // Requests forward, responses backward. If responses ran forwards, `outer`
    // would finish before `inner` — a module could not wrap another, and the
    // array would be an inconsistent mix of nesting and sequencing.
    assert_eq!(
        *seen.lock().unwrap(),
        vec!["outer:request", "inner:request", "inner:response", "outer:response"]
    );
}

#[tokio::test]
async fn a_SHORT_CIRCUIT_skips_later_modules_but_still_unwinds_the_ones_that_RAN() {
    let seen = log();
    let pipeline = Pipeline::new(
        "route",
        vec![
            Recorder::new("ran", Engine::Native, seen.clone()).with_response().arc(),
            Recorder::new("refused", Engine::Native, seen.clone())
                .returning(|| Flow::reject(StatusCode::FORBIDDEN, "no"))
                .with_response()
                .arc(),
            // ⚠ This one has a response phase and MUST NOT get it: it never
            // ran, so it has nothing to undo. A controller looping over the
            // whole array instead of the reached prefix would call it, running
            // cleanup for work that never happened — and that bug is invisible
            // in any test whose trailing module is response-less.
            Recorder::new("never", Engine::Native, seen.clone()).with_response().arc(),
        ],
    );

    let outcome = pipeline.run(&mut ctx()).await;

    assert!(matches!(outcome, Flow::Reject { status, .. } if status == StatusCode::FORBIDDEN));
    assert_eq!(
        *seen.lock().unwrap(),
        vec!["ran:request", "refused:request", "refused:response", "ran:response"]
    );
}

#[tokio::test]
async fn a_module_sees_what_an_EARLIER_module_wrote() {
    struct Authenticates;
    #[async_trait::async_trait]
    impl Module for Authenticates {
        fn name(&self) -> &str {
            "auth"
        }
        fn engine(&self) -> Engine {
            Engine::Native
        }
        async fn on_request(&self, ctx: &mut Context) -> Flow {
            ctx.principal = Some(gatecast_proxy::module::Principal {
                id: "user-1".into(),
                claims: "{}".into(),
                ..Default::default()
            });
            ctx.backend = Some("api".into());
            Flow::Next
        }
    }

    let saw = Arc::new(AtomicUsize::new(0));
    struct Reads(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl Module for Reads {
        fn name(&self) -> &str {
            "forward"
        }
        fn engine(&self) -> Engine {
            Engine::Native
        }
        async fn on_request(&self, ctx: &mut Context) -> Flow {
            if ctx.principal.as_ref().map(|p| p.id.as_str()) == Some("user-1")
                && ctx.backend.as_deref() == Some("api")
            {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            Flow::Next
        }
    }

    let pipeline = Pipeline::new("route", vec![Arc::new(Authenticates), Arc::new(Reads(saw.clone()))]);
    pipeline.run(&mut ctx()).await;

    // The context is the contract. If mutations did not carry forward, modules
    // could not compose at all.
    assert_eq!(saw.load(Ordering::SeqCst), 1);
}

#[test]
fn crossings_counts_ENGINE_CHANGES_not_engines() {
    let seen = log();
    let make = |name: &'static str, engine| Recorder::new(name, engine, seen.clone()).arc();

    // Three TS modules in a row cross ONCE on the way in, not three times.
    // Counting engines rather than changes would say 2 here and mispredict the
    // cost by the thing that actually dominates it.
    let grouped = Pipeline::new(
        "grouped",
        vec![
            make("a", Engine::Native),
            make("b", Engine::Js),
            make("c", Engine::Js),
            make("d", Engine::Js),
        ],
    );
    assert_eq!(grouped.crossings(), 1);

    // Same four modules, same two engines, interleaved: five times the cost.
    let interleaved = Pipeline::new(
        "interleaved",
        vec![
            make("a", Engine::Native),
            make("b", Engine::Js),
            make("c", Engine::Native),
            make("d", Engine::Js),
        ],
    );
    assert_eq!(interleaved.crossings(), 3);

    // ⚠ Wasm and Native are NOT the same engine, though both are Rust. A
    // contract that collapsed them would report 0 here and hide a real
    // boundary — WASM cannot hold a socket, so the crossing is unavoidable.
    let rust_only = Pipeline::new(
        "rust",
        vec![make("a", Engine::Native), make("b", Engine::Wasm)],
    );
    assert_eq!(rust_only.crossings(), 1);

    // A single-engine pipeline is the fast path and must cost nothing.
    let pure = Pipeline::new("pure", vec![make("a", Engine::Native), make("b", Engine::Native)]);
    assert_eq!(pure.crossings(), 0);

    // Degenerate shapes: `windows(2)` yields nothing below length 2.
    assert_eq!(Pipeline::new("one", vec![make("a", Engine::Js)]).crossings(), 0);
    assert_eq!(Pipeline::new("none", vec![]).crossings(), 0);
}

/// Counts how many times the underlying source was actually read.
struct CountingBody(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl gatecast_proxy::module::BodySource for CountingBody {
    async fn read(&self) -> std::io::Result<Bytes> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Bytes::from_static(b"payload"))
    }
}

/// A module that reads the body on the way in.
struct ReadsBody(&'static str);

#[async_trait::async_trait]
impl Module for ReadsBody {
    fn name(&self) -> &str {
        self.0
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        ctx.body().await.expect("body");
        Flow::Next
    }
}

#[tokio::test]
async fn the_body_is_NOT_read_when_no_module_asks_so_the_request_can_STREAM() {
    let reads = Arc::new(AtomicUsize::new(0));
    let mut ctx = ctx().with_body(Arc::new(CountingBody(reads.clone())));

    let seen = log();
    let pipeline = Pipeline::new(
        "route",
        vec![
            Recorder::new("auth", Engine::Native, seen.clone()).arc(),
            Recorder::new("forward", Engine::Native, seen.clone()).arc(),
        ],
    );
    pipeline.run(&mut ctx).await;

    // ⚠ The property the whole streaming path rests on. If merely HAVING a body
    // caused a read, every upload through every route would be held in memory —
    // which is exactly what a declared `wants_body` flag would have done.
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert!(!ctx.body_was_read());
}

#[tokio::test]
async fn the_body_is_read_at_most_ONCE_however_many_modules_ask() {
    let reads = Arc::new(AtomicUsize::new(0));
    let mut ctx = ctx().with_body(Arc::new(CountingBody(reads.clone())));

    let pipeline = Pipeline::new(
        "route",
        vec![
            Arc::new(ReadsBody("a")) as Arc<dyn Module>,
            Arc::new(ReadsBody("b")),
            Arc::new(ReadsBody("c")),
        ],
    );
    pipeline.run(&mut ctx).await;

    // A request stream can only be consumed once; a second read would come back
    // empty and silently truncate whatever the second module saw.
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert!(ctx.body_was_read());
}

#[tokio::test]
async fn a_body_that_was_read_reports_the_SAME_bytes_to_every_reader() {
    let reads = Arc::new(AtomicUsize::new(0));
    let mut ctx = ctx().with_body(Arc::new(CountingBody(reads.clone())));

    let first = ctx.body().await.expect("body");
    let second = ctx.body().await.expect("body");

    // Caching the fact of the read without the bytes would pass the count
    // assertion above and hand the second caller nothing.
    assert_eq!(first, Bytes::from_static(b"payload"));
    assert_eq!(second, first);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_context_with_NO_body_source_reads_empty_rather_than_failing() {
    let mut ctx = ctx();

    // A GET has no body. Returning an error here would make every module that
    // defensively reads the body fail on exactly the requests that are fine.
    assert_eq!(ctx.body().await.expect("body"), Bytes::new());
    // ⚠ And it must NOT count as read — an absent body still streams.
    assert!(!ctx.body_was_read());
}

#[tokio::test]
async fn a_RESPOND_answers_without_running_later_modules() {
    let seen = log();
    let pipeline = Pipeline::new(
        "route",
        vec![
            Recorder::new("cache", Engine::Native, seen.clone())
                .returning(|| Flow::Respond {
                    status: StatusCode::OK,
                    headers: HeaderMap::new(),
                    body: Bytes::from_static(b"hit"),
                })
                .arc(),
            Recorder::new("forward", Engine::Native, seen.clone()).arc(),
        ],
    );

    let outcome = pipeline.run(&mut ctx()).await;

    assert!(matches!(outcome, Flow::Respond { ref body, .. } if body == "hit"));
    // The backend must not be contacted — that is what a cache module IS.
    assert_eq!(*seen.lock().unwrap(), vec!["cache:request"]);
}

#[test]
fn describe_MARKS_the_boundaries_an_operator_is_paying_for() {
    let seen = log();
    let pipeline = Pipeline::new(
        "POST /v1/publish",
        vec![
            Recorder::new("auth", Engine::Native, seen.clone()).arc(),
            Recorder::new("onRequest", Engine::Js, seen.clone()).arc(),
            // ⚠ A wasm module belongs in THIS test specifically. `crossings()`
            // compares enum variants, so a test that only counts would pass
            // even if every engine rendered under the same name — which a
            // mutation of the `Wasm` arm of `as_str` proved: all 8 tests passed
            // with wasm printing as "native". The rendered name is only ever
            // checked here, so every variant has to appear here.
            Recorder::new("topics", Engine::Wasm, seen.clone()).arc(),
            Recorder::new("forward", Engine::Native, seen.clone()).arc(),
        ],
    );

    let rendered = pipeline.describe().join("\n");

    assert!(rendered.contains("3 crossing(s)"));
    // An arrow on exactly the modules that begin a different engine — the
    // summary has to show WHERE the cost is, not just how much.
    assert!(rendered.contains("→ onRequest        js"));
    assert!(rendered.contains("→ topics           wasm"));
    assert!(rendered.contains("→ forward          native"));
    assert!(rendered.contains("  auth             native"));
}

#[test]
fn every_engine_renders_under_its_OWN_name() {
    // ⚠ The startup summary is how an operator confirms which combination is
    // actually running. Two engines sharing a printed name would make an
    // experiment unfalsifiable — you would read "native" and conclude the
    // native path was measured when wasm ran.
    //
    // Needed in Rust and not in TypeScript: there `Engine` is a string union,
    // so the name IS the value and cannot drift. Here it is a mapping, and a
    // mapping can be wrong.
    assert_eq!(Engine::Native.as_str(), "native");
    assert_eq!(Engine::Wasm.as_str(), "wasm");
    assert_eq!(Engine::Js.as_str(), "js");

    // And the three must stay DISTINCT — the assertions above pin the spelling,
    // this pins the property that actually matters.
    let names = [Engine::Native.as_str(), Engine::Wasm.as_str(), Engine::Js.as_str()];
    let mut unique = names.to_vec();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), names.len(), "two engines share a printed name");
}

#[tokio::test]
async fn REPLACING_the_body_means_the_request_can_no_longer_stream() {
    let reads = Arc::new(AtomicUsize::new(0));
    let mut ctx = ctx().with_body(Arc::new(CountingBody(reads.clone())));

    ctx.set_body(Bytes::from_static(b"rewritten"));

    // ⚠ The controller decides stream-or-buffer from `body_was_read`. If a
    // REPLACEMENT did not set it, the controller would pipe the ORIGINAL
    // upstream body to the backend and throw the rewrite away — a hook that
    // re-signs or redacts a payload would silently do nothing.
    assert!(ctx.body_was_read());
    assert_eq!(ctx.body().await.expect("body"), Bytes::from_static(b"rewritten"));
    // And the original was never read — replacing does not consume it first.
    assert_eq!(reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_replacement_AFTER_a_read_wins() {
    let reads = Arc::new(AtomicUsize::new(0));
    let mut ctx = ctx().with_body(Arc::new(CountingBody(reads.clone())));

    assert_eq!(ctx.body().await.expect("body"), Bytes::from_static(b"payload"));
    ctx.set_body(Bytes::from_static(b"rewritten"));

    // Order matters: the later writer wins. If the cached original survived a
    // replacement, two modules would disagree about the body and the one that
    // ran second would win only by accident.
    assert_eq!(ctx.body().await.expect("body"), Bytes::from_static(b"rewritten"));
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}

/// A response-phase module that refuses whatever it sees.
struct AuditReject;

#[async_trait::async_trait]
impl Module for AuditReject {
    fn name(&self) -> &str {
        "audit"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    fn has_response_phase(&self) -> bool {
        true
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::Next
    }
    async fn on_response(&self, _ctx: &mut Context) -> Flow {
        Flow::reject(StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS, "response failed audit")
    }
}

/// A response-phase module that records the status it saw.
struct Observer(Arc<Mutex<Option<StatusCode>>>);

#[async_trait::async_trait]
impl Module for Observer {
    fn name(&self) -> &str {
        "observer"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    fn has_response_phase(&self) -> bool {
        true
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::Next
    }
    async fn on_response(&self, ctx: &mut Context) -> Flow {
        *self.0.lock().unwrap() = ctx.response.as_ref().map(|r| r.status);
        Flow::Next
    }
}

// ── a short circuit is MATERIALIZED into the context ────────────────────────

#[tokio::test]
async fn a_respond_flow_lands_in_ctx_response_WITH_PROVENANCE() {
    let seen = log();
    let pipeline = Pipeline::new(
        "route",
        vec![
            Recorder::new("cache", Engine::Native, seen.clone())
                .returning(|| Flow::Respond {
                    status: StatusCode::OK,
                    headers: HeaderMap::new(),
                    body: Bytes::from_static(b"hit"),
                })
                .arc(),
            Recorder::new("forward", Engine::Native, seen.clone()).arc(),
        ],
    );
    let mut ctx = ctx();
    pipeline.run(&mut ctx).await;

    // ⚠ Without this, the response existed only as the returned Flow —
    // invisible to every response-phase module and to a terminal respond
    // stage, which would have had nothing to deliver.
    let response = ctx.response.as_ref().expect("materialized");
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body.as_deref(), Some(&b"hit"[..]));
    assert_eq!(ctx.responded_by.as_deref(), Some("cache"));
}

#[tokio::test]
async fn a_reject_lands_as_a_response_whose_body_does_NOT_carry_the_reason() {
    // The reason names the rule that fired — written for an operator, and
    // exactly what a caller probing the edge wants to learn.
    let pipeline = Pipeline::new(
        "route",
        vec![Recorder::new("guard", Engine::Native, log())
            .returning(|| Flow::reject(StatusCode::FORBIDDEN, "internal rule R-17 matched"))
            .arc()],
    );
    let mut ctx = ctx();
    pipeline.run(&mut ctx).await;

    let response = ctx.response.as_ref().expect("materialized");
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    let body = String::from_utf8(response.body.clone().expect("body").to_vec()).unwrap();
    assert!(!body.contains("R-17"), "reason leaked into the body: {body}");
    assert_eq!(ctx.responded_by.as_deref(), Some("guard"));
}

#[tokio::test]
async fn a_response_phase_SEES_the_materialized_short_circuit() {
    // The point of materializing: a wrapper on the way out can read what was
    // decided, whoever decided it.
    let saw = Arc::new(Mutex::new(None));
    let pipeline = Pipeline::new(
        "route",
        vec![
            Arc::new(Observer(saw.clone())) as Arc<dyn Module>,
            Recorder::new("guard", Engine::Native, log())
                .returning(|| Flow::reject(StatusCode::FORBIDDEN, "no"))
                .arc(),
        ],
    );
    pipeline.run(&mut ctx()).await;
    assert_eq!(*saw.lock().unwrap(), Some(StatusCode::FORBIDDEN));
}

#[tokio::test]
async fn a_refusal_on_the_way_OUT_replaces_the_response_and_the_unwind_CONTINUES() {
    // The old executor returned the moment a response-phase module rejected.
    // With `respond` as a module that is a refusal nobody delivers — a hung
    // socket. The modules outside the refusing one must still get their pass.
    let seen = log();
    let pipeline = Pipeline::new(
        "route",
        vec![
            Recorder::new("deliver", Engine::Native, seen.clone()).with_response().arc(),
            Arc::new(AuditReject) as Arc<dyn Module>,
            Recorder::new("forward", Engine::Native, seen.clone())
                .returning(|| Flow::Respond {
                    status: StatusCode::OK,
                    headers: HeaderMap::new(),
                    body: Bytes::from_static(b"ok"),
                })
                .arc(),
        ],
    );
    let mut ctx = ctx();
    let outcome = pipeline.run(&mut ctx).await;

    assert!(matches!(outcome, Flow::Reject { .. }));
    assert_eq!(ctx.response.as_ref().map(|r| r.status), Some(StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS));
    assert_eq!(ctx.responded_by.as_deref(), Some("audit"));
    assert!(seen.lock().unwrap().contains(&"deliver:response".to_string()));
}

/// The timed loop (metrics on) and the untimed one must be the same pipeline:
/// same order, same short circuit, same unwind over what was reached.
#[tokio::test]
async fn the_timed_and_untimed_loops_run_the_same_pipeline() {
    async fn run(timed: bool) -> (Vec<String>, u16, Option<String>) {
        let seen = log();
        let pipeline = Pipeline::with_metrics(
            "route",
            vec![
                Recorder::new("outer", Engine::Native, seen.clone()).with_response().arc(),
                Recorder::new("auth", Engine::Js, seen.clone())
                    .returning(|| Flow::reject(StatusCode::FORBIDDEN, "no"))
                    .with_response()
                    .arc(),
                Recorder::new("never", Engine::Native, seen.clone()).with_response().arc(),
            ],
            timed,
        );
        assert_eq!(pipeline.timed(), timed);
        let mut ctx = ctx();
        pipeline.run(&mut ctx).await;
        let status = ctx.response.as_ref().map(|r| r.status.as_u16()).unwrap_or(0);
        let log = seen.lock().unwrap().clone();
        (log, status, ctx.responded_by)
    }
    let untimed = run(false).await;
    assert_eq!(
        untimed.0,
        ["outer:request", "auth:request", "auth:response", "outer:response"]
    );
    assert_eq!(untimed.1, 403);
    assert_eq!(untimed.2.as_deref(), Some("auth"));
    assert_eq!(run(true).await, untimed);
}

/// Per-request module state lives in the context, by slot.
#[test]
fn locals_are_per_context_slots() {
    let mut first = ctx();
    let second = ctx();
    assert_eq!(first.local(2), None);
    first.set_local(2, "https://app.example.com".into());
    assert_eq!(first.local(2), Some("https://app.example.com"));
    assert_eq!(second.local(2), None);
    assert_eq!(first.take_local(2).as_deref(), Some("https://app.example.com"));
    assert_eq!(first.local(2), None);
}
