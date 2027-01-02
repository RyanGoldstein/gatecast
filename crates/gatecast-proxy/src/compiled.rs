//! Every route's module array, COMPILED once. ⇄ TypeScript `PipelineTable`
//! and `compileRoutePipeline` in `proxy.ts`.
//!
//! ```text
//!   bind / first request ──compile──▶ PipelineTable ◀── forward() reads it per request
//!   reconfigure ─────────compile──▶ PipelineTable'  (swapped in one assignment)
//! ```
//!
//! ⚠ A request holds the table it started with (an `Arc`), so a reconfigure
//! never changes the array under a request in flight: the old table lives
//! until its last request finishes.
//!
//! The order is the TypeScript half's: `respond` first (so its response phase
//! runs last), CORS before authentication (a preflight carries no
//! credentials), `authorize`, rate limits, GraphQL, hooks, transcoding, and
//! `forward` last. The IP lists, the session endpoint and the control plane
//! run in the shared prefix (`forward()` in `lib.rs`) before any array.

use std::sync::{Arc, RwLock};
use std::time::Instant;

use opentelemetry::KeyValue;

use crate::module::{Host, Module, Pipeline};
use crate::ProxyConfig;

/// The name the array for a request no route matched runs under — the
/// delegate, or the default backend with `fallback: false`.
pub const UNROUTED: &str = "(unrouted)";

/// A hand-over's attributes: the native listener giving a request to the
/// other pipeline (`exchange::hand_over`) and taking its answer back.
pub struct HandoverAttributes {
    pub(crate) request: [KeyValue; 5],
    pub(crate) response: [KeyValue; 5],
    pub(crate) marshal: [KeyValue; 6],
    pub(crate) unmarshal: [KeyValue; 6],
}

impl HandoverAttributes {
    fn new(route: &str) -> Self {
        let crossing = |from: &'static str, to: &'static str, direction: &'static str| {
            [
                KeyValue::new("route", route.to_string()),
                KeyValue::new("from_engine", from),
                KeyValue::new("to_engine", to),
                KeyValue::new("direction", direction),
                // A hand-over is the LISTENER's crossing, not a module's: it is
                // there under `engine.modules: "js"` too, where no module crosses.
                KeyValue::new("boundary", "listener"),
            ]
        };
        let step = |from: &'static str, to: &'static str, direction: &'static str, step: &'static str| {
            let [a, b, c, d, e] = crossing(from, to, direction);
            [a, b, c, d, e, KeyValue::new("step", step)]
        };
        HandoverAttributes {
            request: crossing("native", "js", "request"),
            response: crossing("js", "native", "response"),
            marshal: step("native", "js", "request", "marshal"),
            unmarshal: step("js", "native", "response", "unmarshal"),
        }
    }
}

/// Every route's compiled array, by route index, and the unrouted one.
pub struct PipelineTable {
    routes: Vec<Arc<Pipeline>>,
    unrouted: Arc<Pipeline>,
    handovers: Vec<Arc<HandoverAttributes>>,
    unrouted_handover: Arc<HandoverAttributes>,
    /// Modules by host, as `proxy.pipeline.modules` counts them — added when
    /// compiled, taken away when the table is dropped.
    counted: [(Host, i64); 2],
    telemetry: Option<Arc<crate::telemetry::TelemetryOverride>>,
}

impl PipelineTable {
    /// The array for route `index` — the unrouted one for a route with none.
    pub fn route(&self, index: usize) -> &Arc<Pipeline> {
        self.routes.get(index).unwrap_or(&self.unrouted)
    }

    /// The array for a request no route matched.
    pub fn unrouted(&self) -> &Arc<Pipeline> {
        &self.unrouted
    }

    /// Every routed array, in route order.
    pub fn routes(&self) -> &[Arc<Pipeline>] {
        &self.routes
    }

    /// The hand-over attributes for route `index`, or for no route.
    pub fn handover(&self, index: Option<usize>) -> Arc<HandoverAttributes> {
        Arc::clone(index.and_then(|i| self.handovers.get(i)).unwrap_or(&self.unrouted_handover))
    }
}

impl Drop for PipelineTable {
    fn drop(&mut self) {
        let instruments = crate::telemetry::instruments_for(self.telemetry.as_ref());
        for (host, count) in self.counted {
            if count != 0 {
                instruments.pipeline_modules.add(-count, &[KeyValue::new("host", host.as_str()), KeyValue::new("engine", "native")]);
            }
        }
    }
}

/// The table slot on a [`ProxyConfig`].
#[derive(Default)]
pub struct CompiledPipelines {
    table: RwLock<Option<Arc<PipelineTable>>>,
}

impl Clone for CompiledPipelines {
    /// Empty: a cloned configuration compiles its own (see `ProxyConfig::pipelines`).
    fn clone(&self) -> Self {
        CompiledPipelines::default()
    }
}

impl CompiledPipelines {
    /// The table in force, compiling it (reason `startup`) if nothing has yet.
    pub fn table(&self, config: &ProxyConfig) -> Arc<PipelineTable> {
        if let Some(table) = self.table.read().ok().and_then(|slot| slot.clone()) {
            return table;
        }
        let Ok(mut slot) = self.table.write() else {
            return Arc::new(compile(config, "startup"));
        };
        // Checked again under the lock: two first requests compile once.
        if let Some(table) = slot.as_ref() {
            return Arc::clone(table);
        }
        let table = Arc::new(compile(config, "startup"));
        *slot = Some(Arc::clone(&table));
        table
    }

    /// Compile every array again and swap the table in one assignment —
    /// `reason` is `startup` or `reconfigure`.
    pub fn compile(&self, config: &ProxyConfig, reason: &'static str) -> Arc<PipelineTable> {
        let table = Arc::new(compile(config, reason));
        if let Ok(mut slot) = self.table.write() {
            *slot = Some(Arc::clone(&table));
        }
        table
    }
}

/// Compile every route's array, recording `proxy.pipeline.compile.duration`
/// and adding the modules to `proxy.pipeline.modules`.
pub fn compile(config: &ProxyConfig, reason: &'static str) -> PipelineTable {
    let started = Instant::now();
    let timed = crate::telemetry::pipeline_metrics_enabled(config.telemetry.as_ref());
    let routes: Vec<Arc<Pipeline>> = config
        .policy
        .as_ref()
        .map(|policy| {
            policy
                .router
                .routes()
                .iter()
                .enumerate()
                .map(|(index, route)| Arc::new(compile_route(config, index, route, timed)))
                .collect()
        })
        .unwrap_or_default();
    let handovers = config
        .policy
        .as_ref()
        .map(|policy| policy.router.routes().iter().map(|route| Arc::new(HandoverAttributes::new(&route.name))).collect())
        .unwrap_or_default();
    let unrouted = Arc::new(Pipeline::with_metrics(
        UNROUTED,
        vec![crate::stages::RespondModule::new(), crate::stages::ForwardModule::new(None)],
        timed,
    ));
    let mut counted = [(Host::Portable, 0i64), (Host::Node, 0i64)];
    // ⚠ Counted only where they can RUN. Under a native listener with an
    // exchange delegate, a `jsOnly` route and an unmatched request are handed
    // over before any module here — so with `engine.modules: "js"` (every route
    // `jsOnly`) this counts nothing, as it should.
    let handed_over = config.delegate_exchange.is_some();
    let js_only = |index: usize| {
        config.policy.as_ref().and_then(|policy| policy.router.routes().get(index)).is_some_and(|route| route.js_only)
    };
    let runnable = routes
        .iter()
        .enumerate()
        .filter(|(index, _)| !(handed_over && js_only(*index)))
        .map(|(_, pipeline)| pipeline)
        .chain(std::iter::once(&unrouted).filter(|_| !handed_over));
    for pipeline in runnable {
        for module in pipeline.modules() {
            let slot = if module.host() == Host::Node { 1 } else { 0 };
            counted[slot].1 += 1;
        }
    }
    // Each messaging route's messaging modules (docs/MODULES.md "Messaging
    // modules"), compiled with the arrays. Not counted in
    // `proxy.pipeline.modules`, which counts the HTTP arrays.
    if let Some(control) = config.control.as_ref() {
        let messaging: Vec<(String, Option<gatecast_core::by_reference::ByReferenceRule>)> = config
            .policy
            .as_ref()
            .map(|policy| policy.router.routes().iter().filter(|route| route.messaging).map(|route| (route.name.clone(), route.by_reference)).collect())
            .unwrap_or_default();
        control.compile_messaging(&messaging, timed);
    }
    let instruments = crate::telemetry::instruments_for(config.telemetry.as_ref());
    for (host, count) in counted {
        if count != 0 {
            instruments.pipeline_modules.add(count, &[KeyValue::new("host", host.as_str()), KeyValue::new("engine", "native")]);
        }
    }
    instruments
        .pipeline_compile_duration
        .record(crate::telemetry::ms_since(started), &[KeyValue::new("reason", reason)]);
    PipelineTable {
        routes,
        unrouted,
        handovers,
        unrouted_handover: Arc::new(HandoverAttributes::new(UNROUTED)),
        counted,
        telemetry: config.telemetry.clone(),
    }
}

/// One route's array, in the TypeScript half's order. Request-independent:
/// what differs per request (the auth selector, the backend, the body, the
/// client path) reaches the modules through the request handle.
pub fn compile_route(config: &ProxyConfig, index: usize, route: &gatecast_core::route::Route, timed: bool) -> Pipeline {
    let handler = config.handlers.get(index).cloned();
    let mut locals = 0usize;
    let mut slot = || {
        locals += 1;
        locals - 1
    };
    // ⚠ `respond` FIRST, so its response phase runs LAST — see `stages.rs`.
    let mut modules: Vec<Arc<dyn Module>> = vec![crate::stages::RespondModule::new()];
    // CORS before authentication: a preflight never carries credentials.
    if let Some(policy) = route.cors.clone() {
        modules.push(crate::stages::CorsModule::new(policy, handler.clone(), slot()));
    }
    modules.push(crate::stages::AuthModule::for_route(route.name.clone()));
    // A route's plugins (`plugin.rs`): each one's `authenticate` right after
    // the route's own authentication…
    let plugins = config.route_plugins.get(&route.name).map(Vec::as_slice).unwrap_or(&[]);
    modules.extend(crate::plugin::auth_modules(plugins, &route.name, timed));
    // The route's own allow lists, after authentication.
    if let Some(allow) = route.allow.clone() {
        modules.push(crate::stages::AllowModule::new(allow, route.name.clone()));
    }
    // Rate limits on requests, after authentication (a `user` key needs the
    // caller) and before anything that costs work.
    if let Some(limiter) = config.limiter.as_ref().filter(|l| l.counts(gatecast_core::rate_limit::Counted::Requests)) {
        modules.push(crate::stages::RateLimitModule::new(Arc::clone(limiter), route.name.clone()));
    }
    // What the CLIENT sent is judged, after authentication and before hooks.
    if let Some(policy) = config.graphql.get(&route.name) {
        modules.push(crate::graphql::GraphqlModule::new(Arc::clone(policy)));
    }
    // …and its request and response phases where the route's hooks run,
    // before them, in the order the route names them.
    for plugin in plugins.iter().filter(|plugin| plugin.has_hooks()) {
        if let Some(module) = plugin.hook_module(&route.name, slot(), timed) {
            modules.push(module);
        }
    }
    if let Some(handler) = handler {
        if handler.hook_mask() & (crate::handler::hook::REQUEST | crate::handler::hook::RESPONSE) != 0 {
            modules.push(crate::stages::HookModule::new(handler));
        }
    }
    // gRPC ⇄ REST, last before the wire: hooks see what the client sent.
    if let Some(transcode) = config.transcodes.get(&route.name) {
        if transcode.expose() == crate::transcode::Expose::Rest {
            // A gRPC backend for REST clients: answered by the module itself.
            modules.push(crate::transcode::RestExposeModule::new(Arc::clone(transcode)));
        } else {
            modules.push(crate::transcode::TranscodeModule::new(Arc::clone(transcode), slot()));
        }
    }
    // SigV4 over the final request, last before the wire.
    if let Some(rule) = route.sign_aws.clone() {
        modules.push(sign_aws_module(config, rule, &route.name));
    }
    modules.push(crate::stages::ForwardModule::new(route.log_upstream.clone().map(|log| (route.name.clone(), log))));
    Pipeline::with_metrics(route.name.clone(), modules, timed)
}

#[cfg(feature = "aws")]
fn sign_aws_module(config: &ProxyConfig, rule: gatecast_core::route::SignAws, route: &str) -> Arc<dyn Module> {
    match config.aws_credentials.clone() {
        Some(credentials) => crate::aws::SignAwsModule::new(rule, credentials, route.to_string()),
        None => crate::stages::Refuse502::new(format!("signAws on route {route:?}: no AWS credentials configured")),
    }
}

/// Built without the `aws` feature: a route asking to be signed is never
/// forwarded unsigned.
#[cfg(not(feature = "aws"))]
fn sign_aws_module(_config: &ProxyConfig, _rule: gatecast_core::route::SignAws, route: &str) -> Arc<dyn Module> {
    crate::stages::Refuse502::new(format!("signAws on route {route:?}: built without the `aws` feature"))
}
