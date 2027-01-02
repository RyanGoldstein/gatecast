//! A pipeline is an array of modules.
//!
//! ## The shape
//!
//! ```text
//!   shared prefix          per-route pipeline
//!   ┌──────────┬────────┐  ┌──────┬───────────┬─────────┬────────────┐
//!   │ listener │ router │→ │ auth │ onRequest │ forward │ onResponse │
//!   └──────────┴────────┘  └──────┴───────────┴─────────┴────────────┘
//!        global, once         one array per RouteHandler
//! ```
//!
//! `listener` and `router` are the shared prefix because neither can be
//! per-route: the listener accepts before anything is matched, and the router
//! *is* the matching. What they produce is the choice of which array runs.
//!
//! ## ⚠ What this replaces, and why it is simpler
//!
//! The engine selection grew in layers, and each layer added a concept:
//!
//! | before | now |
//! |---|---|
//! | `EngineConfig` + `ListenerConfig` stage→engine maps | the array |
//! | `activeEngine()` read at scattered dispatch sites | each module carries its own engine |
//! | `STAGE_ENGINES` / `STAGE_IMPLEMENTED` capability tables | a module exists or it does not |
//! | `planPipeline` computing a plan reported but partly unacted-on | the array IS the plan |
//! | `HookMask` and hooks invoked inline in `forward()` | hooks are modules |
//! | crossing count as a separate calculation | [`Pipeline::crossings`] counts engine changes |
//!
//! **Hooks being modules is the part that collapses the most.** `on_request`
//! stops being a special mechanism with its own mask and its own call site, and
//! becomes an element sitting between `auth` and `forward`. "Does this route
//! have hooks?" becomes "is there a hook module in its array?"
//!
//! LIVE: `forward()` in `lib.rs` runs the route's COMPILED array (`compiled.rs`)
//! through [`Pipeline::run`] — the same array, order and provenance rule as
//! `gatecast/src/stages.ts`.
//!
//! ## Compiled once, run per request
//!
//! A route's array is built ONCE — when the listener binds, and again on a
//! reconfigure, which swaps the whole table in one assignment — never per
//! request. So a module is a request-independent value: it holds only what
//! the configuration gave it, and everything about one request reaches it
//! through the [`Context`]:
//!
//! - its marshallable DATA — method, path, headers, backend choice,
//!   principal, response, provenance, and [`Context::locals`], the
//!   per-request state a module keeps between its two phases (as strings, in
//!   a slot the compiler assigned it);
//! - an opaque, engine-local REQUEST HANDLE ([`Context::request`],
//!   `stages::RequestHandle`) — the host calls: the request body stream, the
//!   reply slot, the client path, the auth selector, the HTTP client. Never
//!   marshalled: a module in another engine gets host calls, not the handle.
//!
//! Plain data plus explicit host calls, no closures — so the context can be
//! described as a WIT record later.
//!
//! ## Which host a module needs
//!
//! Every module is `portable` (context and host calls only — any runtime) or
//! `node` (it uses Node APIs, so it runs only when gatecast is hosted by Node).
//! Every module here is Rust, so [`Module::host`] defaults to portable; the
//! rule and its messages are `gatecast_core::module_host`.
//!
//! ## ⚠ No `next()` module
//!
//! A `next` element was considered, for uniformity. It was not taken: it makes
//! the array heterogeneous — most elements do work, that one does plumbing —
//! and the controller already knows how to advance. Uniformity that adds a
//! concept is not uniformity.
//!
//! ## ⚠ The context is the real contract
//!
//! Where modules of one engine sit next to each other, [`Context`] is passed by
//! reference and nothing is copied. The moment two adjacent modules differ, the
//! controller must MARSHAL it — and everything a module can read or change has
//! to survive that round trip. That is the cost of being able to put any module
//! anywhere, and it is why the context is deliberately small: method, path,
//! headers, principal, backend choice, and a body that is borrowed rather than
//! owned unless a module asks for it.

use std::sync::Arc;

use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use opentelemetry::KeyValue;

pub use gatecast_core::module_host::Host;

/// Which implementation runs a module.
///
/// ⚠ `Rust` is not a value. Rust compiled to WebAssembly and Rust compiled
/// native have different capabilities and different costs — WASM cannot hold a
/// socket, native costs ~1.2µs per call against WASM's ~240ns — so one name
/// covering both would hide the distinction the array exists to express.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    /// In-process Rust. No marshalling between adjacent native modules.
    Native,
    /// Rust compiled to WebAssembly. Cannot own sockets or timers.
    Wasm,
    /// JavaScript, reached through the host. The most expensive boundary —
    /// measured at 11.5–26µs per crossing.
    ///
    /// ⚠ `Js`, not `Ts`, and it matches the TypeScript half's `Engine` and the
    /// `ENGINE_*` configuration exactly. A module may be AUTHORED in
    /// TypeScript; what runs is JavaScript on V8, and the runtime is what costs
    /// the crossing.
    Js,
}

impl Engine {
    pub fn as_str(self) -> &'static str {
        match self {
            Engine::Native => "native",
            Engine::Wasm => "wasm",
            Engine::Js => "js",
        }
    }
}

/// What a module decided.
#[derive(Debug)]
pub enum Flow {
    /// Carry on to the next module. Mutations to the context are kept.
    Next,
    /// Answer here. Later modules do not run.
    ///
    /// ⚠ Modules BEFORE this one still get their response pass, if the
    /// controller is running one — a short-circuit must not skip the cleanup of
    /// work already done.
    Respond {
        status: StatusCode,
        headers: HeaderMap,
        body: Bytes,
    },
    /// Refuse. Distinct from `Respond` so a refusal is countable and loggable
    /// as one — a module rejecting one request in ten thousand is invisible in
    /// a status-code graph.
    Reject { status: StatusCode, reason: String },
}

impl Flow {
    pub fn reject(status: StatusCode, reason: impl Into<String>) -> Self {
        Flow::Reject {
            status,
            reason: reason.into(),
        }
    }
}

/// Who the caller is, once something has verified it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Principal {
    pub id: String,
    /// Verified claims, as JSON. A string rather than a parsed value because
    /// most modules never read them and every one that does wants a different
    /// shape — and because this has to survive marshalling.
    pub claims: String,
    /// The raw credential, when verification had one — TypeScript's
    /// `Principal.token`.
    pub token: Option<String>,
    /// Established by PROVENANCE (an internal listener or trusted network)
    /// rather than a presented credential — TypeScript's `Principal.internal`.
    pub internal: bool,
}

/// Everything a module may read or change.
///
/// ⚠ Deliberately small. Every field here is a field that must survive being
/// marshalled across an engine boundary, so each one earns its place. Anything
/// a single module needs privately should stay inside that module.
pub struct Context {
    pub method: Method,
    pub path: String,
    pub headers: HeaderMap,
    /// The named backend this will be forwarded to. A module may change it.
    pub backend: Option<String>,
    /// Set by whichever module authenticated the request.
    pub principal: Option<Principal>,
    /// The socket's peer — what the `internal` method decides on. Never a header.
    pub peer: Option<std::net::SocketAddr>,
    /// The body, read on demand through [`Context::body`].
    body: Body,
    /// The response, once something has produced one — the backend via
    /// `forward`, or any module that short-circuited. Response-phase modules
    /// read and change it; the `respond` stage delivers it.
    pub response: Option<ResponseParts>,
    /// Which module produced `response` — `"forward"` for an upstream answer,
    /// the module's own name for a short circuit.
    ///
    /// ⚠ Exists because behaviour legitimately depends on it: the response
    /// hook must not run over a response its own request hook generated, and
    /// telemetry wants to count short circuits per module. Without provenance
    /// every response-phase module would need private per-request state to
    /// answer "did I cause this?", and modules are shared across requests.
    pub responded_by: Option<String>,
    /// Where the response body can be read from while it is still a stream —
    /// set by `forward`, consumed by [`Context::response_body`]. The response
    /// side's `BodySource`, for the same reason the request side has one.
    pub response_source: Option<Arc<dyn BodySource>>,
    /// The engine-local request handle: the host calls a module makes for
    /// this request. `None` for a context built without a listener (tests, a
    /// module driven directly). ⚠ Never marshalled — see the header.
    pub request: Option<crate::stages::RequestHandle>,
    /// Per-request module state, by the slot the compiler assigned each
    /// module that keeps any. Strings, so it marshals. Empty until a module
    /// sets one — a request no module keeps state for allocates nothing.
    pub locals: Vec<Option<String>>,
}

/// The response half of the context.
pub struct ResponseParts {
    pub status: StatusCode,
    pub headers: HeaderMap,
    /// A buffered body, when one is in hand. `None` is an empty body — or,
    /// for the native forwarder, a body still streaming from upstream that the
    /// controller pipes without any module holding it. The TypeScript half
    /// carries the stream itself (`bodyStream`); a stream does not marshal, so
    /// here its absence is the signal.
    pub body: Option<Bytes>,
    /// HTTP trailers sent after a held `body` — native gRPC's `grpc-status`.
    /// Ignored when the response streams from the forwarder.
    pub trailers: Option<HeaderMap>,
}

/// Where a request body comes from, read at most once.
#[async_trait::async_trait]
pub trait BodySource: Send + Sync {
    async fn read(&self) -> std::io::Result<Bytes>;
}

/// What [`Context::body_peek`] sees.
#[cfg_attr(not(feature = "components"), allow(dead_code))]
pub(crate) enum BodyPeek {
    Absent,
    Unread(Arc<dyn BodySource>),
    Buffered(Bytes),
}

/// The body's state. Private so the only way in is [`Context::body`], which
/// cannot forget to record that a read happened.
enum Body {
    /// No body source was attached (a GET, or a controller that never offers one).
    Absent,
    /// A source exists but nothing has asked for it. The request can still stream.
    Unread(Arc<dyn BodySource>),
    /// Somebody asked. The request can no longer stream and must be sent as bytes.
    Buffered(Bytes),
}

impl Context {
    pub fn new(method: Method, path: String, headers: HeaderMap) -> Self {
        Context {
            method,
            path,
            headers,
            backend: None,
            principal: None,
            peer: None,
            body: Body::Absent,
            response: None,
            responded_by: None,
            response_source: None,
            request: None,
            locals: Vec::new(),
        }
    }

    /// The state module slot `slot` kept for this request, if any.
    pub fn local(&self, slot: usize) -> Option<&str> {
        self.locals.get(slot).and_then(|value| value.as_deref())
    }

    /// Keep `value` in slot `slot` for this request's response phase.
    pub fn set_local(&mut self, slot: usize, value: String) {
        if self.locals.len() <= slot {
            self.locals.resize(slot + 1, None);
        }
        self.locals[slot] = Some(value);
    }

    /// Take what slot `slot` kept, leaving it empty.
    pub fn take_local(&mut self, slot: usize) -> Option<String> {
        self.locals.get_mut(slot).and_then(Option::take)
    }

    /// Attach a body that will be read only if a module asks for it.
    pub fn with_body(mut self, source: Arc<dyn BodySource>) -> Self {
        self.body = Body::Unread(source);
        self
    }

    /// Read the request body, buffering on first call.
    ///
    /// ⚠ LAZY, matching `createLazyBody` in the TypeScript `proxy.ts`, which
    /// this contract has to preserve because it is load-bearing today. A module
    /// that never calls this costs nothing: the controller sees
    /// [`Context::body_was_read`] is false after the request phase and streams
    /// the request straight to the backend instead of holding it in memory.
    ///
    /// There is no mid-stream hazard — the controller decides AFTER the request
    /// phase returns and BEFORE forwarding starts, so no stream is in progress.
    ///
    /// ⚠ Where TypeScript must cache the PROMISE to stop two concurrent callers
    /// each starting a read, this takes `&mut self`, so the borrow checker makes
    /// a second concurrent call impossible to write. Same guarantee, enforced
    /// by a different mechanism — which is why the two test suites differ here
    /// while the behaviour does not.
    pub async fn body(&mut self) -> std::io::Result<Bytes> {
        match &self.body {
            Body::Buffered(bytes) => Ok(bytes.clone()),
            Body::Absent => Ok(Bytes::new()),
            Body::Unread(source) => {
                let source = Arc::clone(source);
                let bytes = source.read().await?;
                self.body = Body::Buffered(bytes.clone());
                Ok(bytes)
            }
        }
    }

    /// Read the RESPONSE body, buffering on first call — the counterpart of
    /// the TypeScript response hook's `res.body()`.
    ///
    /// ⚠ Lazy for the same reason as the request side: a response-phase module
    /// that never asks leaves the upstream body STREAMING to the client. One
    /// that asks gets the bytes, and `respond` sends those bytes (or whatever
    /// the module put in `response.body` afterwards) instead of the stream.
    pub async fn response_body(&mut self) -> std::io::Result<Bytes> {
        if let Some(bytes) = self.response.as_ref().and_then(|r| r.body.clone()) {
            return Ok(bytes);
        }
        let Some(source) = self.response_source.take() else {
            return Ok(Bytes::new());
        };
        let bytes = source.read().await?;
        if let Some(response) = self.response.as_mut() {
            response.body = Some(bytes.clone());
        }
        Ok(bytes)
    }

    /// The body as the context holds it, without reading it — for a module
    /// in another engine that hands its guest a lazy read (`plugin.rs`) and
    /// applies what the guest did afterwards with [`Context::set_body`].
    #[cfg_attr(not(feature = "components"), allow(dead_code))]
    pub(crate) fn body_peek(&self) -> BodyPeek {
        match &self.body {
            Body::Absent => BodyPeek::Absent,
            Body::Unread(source) => BodyPeek::Unread(Arc::clone(source)),
            Body::Buffered(bytes) => BodyPeek::Buffered(bytes.clone()),
        }
    }

    /// Whether the body has been read OR replaced — either way the request can
    /// no longer stream, so the controller must send bytes.
    pub fn body_was_read(&self) -> bool {
        matches!(self.body, Body::Buffered(_))
    }

    /// Replace the body that will be sent onward.
    ///
    /// ⚠ Parity with the TypeScript `ProxyRequestResult.body`: a hook that
    /// rewrites a payload (re-signing it, stripping a field) must be able to
    /// send something other than what arrived. Replacing implies buffering —
    /// there is no upstream stream left to pipe — so this makes
    /// [`Context::body_was_read`] true even if nothing ever read the original.
    ///
    /// The original is DISCARDED unread. A module wanting both must call
    /// [`Context::body`] first.
    pub fn set_body(&mut self, body: Bytes) {
        self.body = Body::Buffered(body);
    }
}

/// One stage.
///
/// ⚠ Object-safe on purpose: a pipeline is a `Vec<Arc<dyn Module>>`, and the
/// whole design rests on being able to put any module at any position.
#[async_trait::async_trait]
pub trait Module: Send + Sync {
    /// For the startup summary and for logs. Must be stable — an operator reads
    /// it to decide whether a pipeline is the one they configured.
    fn name(&self) -> &str;

    /// Where this module runs. The controller compares adjacent values to
    /// decide where marshalling is needed.
    fn engine(&self) -> Engine;

    /// What this module needs from the process hosting gatecast. A Rust
    /// module reads the context and calls the host through the request
    /// handle, so it is portable.
    fn host(&self) -> Host {
        Host::Portable
    }

    /// Run on the way in WITHOUT allocating a future, when this module can.
    ///
    /// ⚠ `async_trait` desugars to `Box::pin(async move { .. })`, so every
    /// `on_request` call HEAP-ALLOCATES. Measured at 27ns per module against
    /// an inline call — more per module than the TypeScript pipeline's 8.5ns,
    /// because V8 has no equivalent allocation for a synchronous body.
    ///
    /// Returning `None` (the default) means "use the async path". A module that
    /// does not await anything — a header rewrite, route selection, an auth
    /// check against an already-cached key — should implement this instead and
    /// skip the allocation entirely.
    fn on_request_sync(&self, _ctx: &mut Context) -> Option<Flow> {
        None
    }

    /// Run on the way in.
    ///
    /// Only reached when [`Module::on_request_sync`] returns `None`, so a
    /// module implementing the sync path may leave this unreachable.
    async fn on_request(&self, ctx: &mut Context) -> Flow;

    /// Run on the way back out.
    ///
    /// ⚠ Response modules run in REVERSE order, so a module that changed
    /// something on the way in gets to undo it after the modules it wrapped.
    /// Running them forwards would make a pipeline an inconsistent mix of
    /// nesting and sequencing.
    async fn on_response(&self, _ctx: &mut Context) -> Flow {
        Flow::Next
    }

    /// Whether this module does anything on the way out. Lets the controller
    /// skip the reverse pass entirely for a pipeline of pure request modules.
    fn has_response_phase(&self) -> bool {
        false
    }
}

/// A module's `proxy.pipeline.module.duration` attributes, one set per
/// phase — built when the pipeline is compiled, never per request.
struct ModuleAttributes {
    request: [KeyValue; 4],
    response: [KeyValue; 4],
}

/// Where `modules[index - 1]` and `modules[index]` differ in engine, with the
/// crossing's `proxy.pipeline.crossings` attributes.
struct Crossing {
    index: usize,
    request: [KeyValue; 5],
    response: [KeyValue; 5],
}

/// An ordered array of modules, for one route — compiled once, run per
/// request.
pub struct Pipeline {
    name: String,
    modules: Vec<Arc<dyn Module>>,
    /// Does ANY module have a response phase? ⇄ TypeScript `anyResponsePhase`.
    any_response_phase: bool,
    /// Whether [`Pipeline::run`] records module durations and crossings.
    timed: bool,
    attributes: Vec<ModuleAttributes>,
    crossings_at: Vec<Crossing>,
}

impl Pipeline {
    /// Compile `modules` for the route `name`. Records metrics when
    /// [`crate::telemetry::pipeline_metrics_enabled`] says a meter is there.
    pub fn new(name: impl Into<String>, modules: Vec<Arc<dyn Module>>) -> Self {
        Self::with_metrics(name, modules, crate::telemetry::pipeline_metrics_enabled(None))
    }

    /// As [`Pipeline::new`], recording metrics or not as `timed` says.
    pub fn with_metrics(name: impl Into<String>, modules: Vec<Arc<dyn Module>>, timed: bool) -> Self {
        let name = name.into();
        // ⚠ Built here and borrowed by every record call: recording allocates
        // nothing of ours, and the cardinality is fixed by configuration
        // (routes × modules) — never by anything a request carries.
        let attrs = |module: &Arc<dyn Module>, phase: &'static str| {
            [
                KeyValue::new("route", name.clone()),
                KeyValue::new("module", module.name().to_string()),
                KeyValue::new("phase", phase),
                KeyValue::new("engine", module.engine().as_str()),
            ]
        };
        let attributes = modules
            .iter()
            .map(|module| ModuleAttributes { request: attrs(module, "request"), response: attrs(module, "response") })
            .collect();
        let crossing = |from: Engine, to: Engine, direction: &'static str| {
            [
                KeyValue::new("route", name.clone()),
                KeyValue::new("from_engine", from.as_str()),
                KeyValue::new("to_engine", to.as_str()),
                KeyValue::new("direction", direction),
                KeyValue::new("boundary", "module"),
            ]
        };
        let crossings_at = (1..modules.len())
            .filter(|&i| modules[i - 1].engine() != modules[i].engine())
            .map(|index| {
                let (from, to) = (modules[index - 1].engine(), modules[index].engine());
                Crossing {
                    index,
                    request: crossing(from, to, "request"),
                    // On the way back the context crosses the same boundary the other way.
                    response: crossing(to, from, "response"),
                }
            })
            .collect();
        Pipeline {
            any_response_phase: modules.iter().any(|m| m.has_response_phase()),
            name,
            modules,
            timed,
            attributes,
            crossings_at,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn modules(&self) -> &[Arc<dyn Module>] {
        &self.modules
    }

    /// Whether [`Pipeline::run`] records metrics.
    pub fn timed(&self) -> bool {
        self.timed
    }

    /// How many times a request changes engine.
    ///
    /// ⚠ The number that predicts cost, and the reason the array is the right
    /// representation: it is COUNTED from the pipeline rather than modelled
    /// separately, so it cannot disagree with what actually runs. At ~20ns of
    /// work per cheap module against 243ns (WASM) or 1249ns (napi) per
    /// crossing, this matters more than which engines appear.
    pub fn crossings(&self) -> usize {
        self.crossings_at.len()
    }

    /// The modules whose host is `node` — what `gatecast-server` refuses.
    pub fn node_modules(&self) -> Vec<&Arc<dyn Module>> {
        self.modules.iter().filter(|m| m.host() == Host::Node).collect()
    }

    /// Render for the startup summary, marking where the boundary is crossed.
    pub fn describe(&self) -> Vec<String> {
        let mut lines = vec![format!(
            "  {} ({} module(s), {} crossing(s))",
            self.name,
            self.modules.len(),
            self.crossings()
        )];
        let mut previous: Option<Engine> = None;
        for module in &self.modules {
            let crosses = previous.is_some_and(|before| before != module.engine());
            let host = if module.host() == Host::Node { " (node)" } else { "" };
            lines.push(format!(
                "    {} {:<16} {}{host}",
                if crosses { "→" } else { " " },
                module.name(),
                module.engine().as_str()
            ));
            previous = Some(module.engine());
        }
        lines
    }

    /// Run the pipeline.
    ///
    /// Request modules in order; then, if any declares one, response modules in
    /// reverse — but only over the modules that actually RAN, so a short-circuit
    /// does not trigger the cleanup of work that never happened.
    pub async fn run(&self, ctx: &mut Context) -> Flow {
        // ⚠ Chosen once per compile, not a branch per module: the untimed
        // loop is the pre-metrics loop exactly.
        if self.timed {
            self.run_timed(ctx).await
        } else {
            self.run_untimed(ctx).await
        }
    }

    async fn run_untimed(&self, ctx: &mut Context) -> Flow {
        let mut reached = 0usize;
        let mut outcome = Flow::Next;

        for module in &self.modules {
            reached += 1;
            // ⚠ Try the allocation-free path first — see `on_request_sync`.
            let flow = match module.on_request_sync(ctx) {
                Some(flow) => flow,
                None => module.on_request(ctx).await,
            };
            match flow {
                Flow::Next => continue,
                other => {
                    materialize(ctx, module.name(), &other);
                    outcome = other;
                    break;
                }
            }
        }

        if !self.any_response_phase {
            return outcome;
        }
        // ⚠ `reached`, not `len()`. A module that never ran must not be given a
        // response phase — it has nothing to undo, and calling it would run
        // cleanup for work that was never done.
        for module in self.modules[..reached].iter().rev() {
            if !module.has_response_phase() {
                continue;
            }
            let flow = module.on_response(ctx).await;
            // A response module may still refuse — an `on_response` that finds
            // something wrong has to be able to say so. ⚠ Its refusal REPLACES
            // the response and the unwind CONTINUES: the modules outside it
            // still get their pass, and the terminal `respond` stage is one of
            // them. Returning early here would leave a refusal nobody delivers
            // — a hung socket.
            if !matches!(flow, Flow::Next) {
                materialize(ctx, module.name(), &flow);
                outcome = flow;
            }
        }

        outcome
    }

    /// [`Pipeline::run_untimed`], recording each module's wall time (its
    /// awaits included: a module that does I/O is as slow as its I/O) and
    /// each crossing the request made. Same order, short circuit and unwind.
    async fn run_timed(&self, ctx: &mut Context) -> Flow {
        let instruments = crate::telemetry::instruments();
        let duration = &instruments.module_duration;
        let mut reached = 0usize;
        let mut outcome = Flow::Next;

        for (i, module) in self.modules.iter().enumerate() {
            reached += 1;
            let started = std::time::Instant::now();
            let flow = match module.on_request_sync(ctx) {
                Some(flow) => flow,
                None => module.on_request(ctx).await,
            };
            duration.record(crate::telemetry::ms_since(started), &self.attributes[i].request);
            match flow {
                Flow::Next => continue,
                other => {
                    materialize(ctx, module.name(), &other);
                    outcome = other;
                    break;
                }
            }
        }

        if self.any_response_phase {
            for i in (0..reached).rev() {
                let module = &self.modules[i];
                if !module.has_response_phase() {
                    continue;
                }
                let started = std::time::Instant::now();
                let flow = module.on_response(ctx).await;
                duration.record(crate::telemetry::ms_since(started), &self.attributes[i].response);
                if !matches!(flow, Flow::Next) {
                    materialize(ctx, module.name(), &flow);
                    outcome = flow;
                }
            }
        }

        // Only the boundaries the request REACHED: a crossing into a module
        // that never ran was never made. The context comes back across each
        // one it went out across.
        for crossing in self.crossings_at.iter().take_while(|c| c.index < reached) {
            instruments.pipeline_crossings.add(1, &crossing.request);
            instruments.pipeline_crossings.add(1, &crossing.response);
        }

        outcome
    }
}

/// Put a short circuit into the context, with provenance.
///
/// ⚠ MATERIALIZED before unwinding, so the response phase runs over the
/// actual response whoever produced it, and a terminal `respond` stage has
/// something to deliver for a 403 as much as for a 200. Without this a
/// rejection existed only as the returned [`Flow`], invisible to every module
/// on the way out.
fn materialize(ctx: &mut Context, module: &str, flow: &Flow) {
    match flow {
        Flow::Next => return,
        Flow::Respond {
            status,
            headers,
            body,
        } => {
            ctx.response = Some(ResponseParts {
                status: *status,
                headers: headers.clone(),
                body: Some(body.clone()),
                trailers: None,
            });
        }
        Flow::Reject { status, reason } => {
            // ⚠ The reason goes to the LOG, never the response. It is written
            // for an operator and routinely names the rule that fired —
            // exactly what a caller probing the edge wants to learn. Same
            // rule as the TypeScript half and the forwarder's own refusals.
            // `authorize` has already logged its rejection line
            // (`docs/REJECTIONS.md`), without the query this path carries.
            // Never the query: it can carry a credential.
            let path = ctx.path.split_once('?').map_or(ctx.path.as_str(), |(p, _)| p);
            if module != "authorize" {
                gatecast_core::dp_error!("gatecast-proxy: {module} rejected {} {path}: {reason}", ctx.method);
            }
            gatecast_core::dp_debug!("[pipeline] {module} rejected {} {path}: {reason}", ctx.method);
            let mut headers = HeaderMap::new();
            headers.insert(
                http::header::CONTENT_TYPE,
                http::HeaderValue::from_static("application/json"),
            );
            ctx.response = Some(ResponseParts {
                status: *status,
                headers,
                body: Some(Bytes::from_static(REJECT_BODY)),
                trailers: None,
            });
        }
    }
    ctx.responded_by = Some(module.to_string());
}

/// What a refused request is told. Byte-identical to the TypeScript half's
/// `JSON.stringify({ error: 'Forbidden' })`, which the conformance test checks.
pub const REJECT_BODY: &[u8] = b"{\"error\":\"Forbidden\"}";
