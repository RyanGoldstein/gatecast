//! Plugins in a route's array — WebAssembly components from the plugins
//! folder (`docs/PLUGINS.md`). ⇄ TypeScript `plugins/stage.ts`.
//!
//! A route names its plugins (`"plugins": ["tenant"]`); each becomes up to
//! two modules of the route's COMPILED array:
//!
//! ```text
//!   respond · cors · authorize · auth:<name>… · rateLimit · graphql · plugin:<name>… · hooks · transcode · forward
//! ```
//!
//! - `auth:<name>` — the plugin's `authenticate` phase, right after the
//!   route's own authentication: it sees the principal that established (if
//!   any) and may replace it (`allow`), refuse (`unauthenticated` → 401,
//!   `deny` → its status), or `pass`.
//! - `plugin:<name>` — its `on-request` phase on the way in and its
//!   `on-response` phase on the way out, where the route's hooks run. As for
//!   hooks, `on-response` runs only over the backend's response
//!   (`respondedBy == "forward"`).
//!
//! The modules are `engine: wasm` and `host: portable`; the pipeline counts
//! the crossings into and out of them, and each call records its
//! `marshal`/`unmarshal` steps (`proxy.pipeline.crossing.duration`).
//!
//! A plugin that traps, runs past its time limit or answers something
//! invalid (a status outside 100–599, a header that is not a token, claims
//! that are not a JSON object) fails the request with 500
//! `{"error":"plugin failed"}`; the reason goes to the log only. TypeScript
//! answers the same.
//!
//! This file's types are always compiled (a configuration carries
//! [`RoutePlugin`]s whether or not this build can load components); the
//! wasmtime host is behind the `components` feature, which gatecast-server
//! enables and the napi addon never does.

use std::sync::Arc;

use crate::module::Module;

/// A plugin as a route's compile sees it: the modules it contributes.
pub trait RoutePlugin: Send + Sync {
    /// The plugin's name.
    fn name(&self) -> &str;
    /// The module at the authorize position, if the plugin authenticates.
    fn auth_module(&self, route: &str, timed: bool) -> Option<Arc<dyn Module>>;
    /// Whether the plugin has request or response phases.
    fn has_hooks(&self) -> bool;
    /// The module at the hooks position, keeping its per-request value in
    /// `ctx.locals[local]`.
    fn hook_module(&self, route: &str, local: usize, timed: bool) -> Option<Arc<dyn Module>>;
}

/// What a plugin failure answers. Byte-identical to TypeScript's.
pub const PLUGIN_FAILED_BODY: &[u8] = b"{\"error\":\"plugin failed\"}";

#[cfg(feature = "components")]
pub use component::{route_plugins, ComponentPlugin, MetricsObserver};

#[cfg(feature = "components")]
mod component {
    use std::sync::Arc;
    use std::time::Instant;

    use bytes::Bytes;
    use gatecast_components as wasm;
    use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
    use opentelemetry::KeyValue;

    use super::{RoutePlugin, PLUGIN_FAILED_BODY};
    use crate::module::{BodyPeek, Context, Engine, Flow, Module, Principal};

    /// Records the host's measurements as `proxy.plugin.*`.
    pub struct MetricsObserver {
        pub telemetry: Option<Arc<crate::telemetry::TelemetryOverride>>,
    }

    impl wasm::Observer for MetricsObserver {
        fn compiled(&self, plugin: &str, ms: f64) {
            crate::telemetry::instruments_for(self.telemetry.as_ref())
                .plugin_compile_duration
                .record(ms, &[KeyValue::new("plugin", plugin.to_string())]);
        }
        fn instantiated(&self, plugin: &str, ms: f64) {
            crate::telemetry::instruments_for(self.telemetry.as_ref())
                .plugin_instantiate_duration
                .record(ms, &[KeyValue::new("plugin", plugin.to_string())]);
        }
        fn instances(&self, plugin: &str, state: wasm::InstanceState, delta: i64) {
            crate::telemetry::instruments_for(self.telemetry.as_ref())
                .plugin_instances
                .add(delta, &[KeyValue::new("plugin", plugin.to_string()), KeyValue::new("state", state.as_str())]);
        }
    }

    /// A loaded component, as a [`RoutePlugin`].
    pub struct ComponentPlugin {
        plugin: Arc<wasm::Plugin>,
    }

    impl ComponentPlugin {
        pub fn new(plugin: Arc<wasm::Plugin>) -> Arc<Self> {
            Arc::new(ComponentPlugin { plugin })
        }
    }

    /// The plugins a route names, from the loaded set — or why not: a name
    /// the folder does not have is an error at startup, never a route served
    /// without it.
    pub fn route_plugins(set: &wasm::PluginSet, route: &str, names: &[String]) -> Result<Vec<Arc<dyn RoutePlugin>>, String> {
        names
            .iter()
            .map(|name| match set.get(name) {
                Some(plugin) => Ok(ComponentPlugin::new(Arc::clone(plugin)) as Arc<dyn RoutePlugin>),
                None => {
                    let known = set.names();
                    Err(format!(
                        "route {route:?} names plugin {name:?}, which the plugins folder does not have ({})",
                        if known.is_empty() { "it has none".to_string() } else { format!("it has {}", known.join(", ")) }
                    ))
                }
            })
            .collect()
    }

    impl RoutePlugin for ComponentPlugin {
        fn name(&self) -> &str {
            self.plugin.name()
        }

        fn auth_module(&self, route: &str, timed: bool) -> Option<Arc<dyn Module>> {
            self.plugin.implements(wasm::Phase::Authenticate).then(|| {
                Arc::new(PluginModule::new(Arc::clone(&self.plugin), route, format!("auth:{}", self.plugin.name()), None, timed))
                    as Arc<dyn Module>
            })
        }

        fn has_hooks(&self) -> bool {
            self.plugin.implements(wasm::Phase::OnRequest) || self.plugin.implements(wasm::Phase::OnResponse)
        }

        fn hook_module(&self, route: &str, local: usize, timed: bool) -> Option<Arc<dyn Module>> {
            self.has_hooks().then(|| {
                Arc::new(PluginModule::new(Arc::clone(&self.plugin), route, format!("plugin:{}", self.plugin.name()), Some(local), timed))
                    as Arc<dyn Module>
            })
        }
    }

    /// `proxy.pipeline.crossing.duration`'s attributes for one phase.
    struct Steps {
        marshal: [KeyValue; 6],
        unmarshal: [KeyValue; 6],
    }

    impl Steps {
        fn new(route: &str, direction: &'static str) -> Self {
            let attrs = |from: &'static str, to: &'static str, step: &'static str| {
                [
                    KeyValue::new("route", route.to_string()),
                    KeyValue::new("from_engine", from),
                    KeyValue::new("to_engine", to),
                    KeyValue::new("direction", direction),
                    KeyValue::new("boundary", "module"),
                    KeyValue::new("step", step),
                ]
            };
            Steps { marshal: attrs("native", "wasm", "marshal"), unmarshal: attrs("wasm", "native", "unmarshal") }
        }
    }

    /// One plugin's phases as a module: `auth:<name>` (no `local`) or
    /// `plugin:<name>`.
    struct PluginModule {
        plugin: Arc<wasm::Plugin>,
        name: String,
        route: String,
        /// `Some`: the hooks module, keeping its value in this slot.
        local: Option<usize>,
        timed: bool,
        request: Steps,
        response: Steps,
    }

    impl PluginModule {
        fn new(plugin: Arc<wasm::Plugin>, route: &str, name: String, local: Option<usize>, timed: bool) -> Self {
            PluginModule {
                plugin,
                name,
                route: route.to_string(),
                local,
                timed,
                request: Steps::new(route, "request"),
                response: Steps::new(route, "response"),
            }
        }

        fn record(&self, steps: &[KeyValue; 6], started: Option<Instant>) {
            if let Some(started) = started {
                crate::telemetry::instruments().crossing_duration.record(crate::telemetry::ms_since(started), steps);
            }
        }

        fn fail(&self, ctx: &Context, why: &str) -> Flow {
            let path = ctx.path.split_once('?').map_or(ctx.path.as_str(), |(p, _)| p);
            gatecast_core::dp_error!("gatecast-proxy: plugin {} on route {:?} failed for {} {path}: {why}", self.plugin.name(), self.route, ctx.method);
            let mut headers = HeaderMap::new();
            headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
            Flow::Respond { status: StatusCode::INTERNAL_SERVER_ERROR, headers, body: Bytes::from_static(PLUGIN_FAILED_BODY) }
        }

        /// The context as the guest sees it, and the request handle's state.
        fn marshal(&self, ctx: &Context, response_phase: bool) -> (wasm::Context, wasm::RequestState) {
            let wit = wasm::Context {
                method: ctx.method.as_str().to_string(),
                path: ctx.path.clone(),
                headers: headers_out(&ctx.headers),
                backend: ctx.backend.clone(),
                principal: ctx.principal.as_ref().map(|p| wasm::Principal {
                    id: p.id.clone(),
                    claims: if p.claims.trim().is_empty() { "{}".into() } else { p.claims.clone() },
                    internal: p.internal,
                }),
                response: if response_phase {
                    ctx.response.as_ref().map(|r| wasm::ResponseHead { status: r.status.as_u16(), headers: headers_out(&r.headers) })
                } else {
                    None
                },
                responded_by: ctx.responded_by.clone(),
                local: self.local.and_then(|slot| ctx.local(slot).map(str::to_string)),
            };
            let (url, address) = match ctx.request.as_ref() {
                Some(handle) => (
                    handle.client_path.clone(),
                    handle.config.client_address.of(ctx.peer.map(|p| p.ip().to_string()).as_deref(), &ctx.headers),
                ),
                None => (ctx.path.split_once('?').map_or(ctx.path.as_str(), |(p, _)| p).to_string(), ctx.peer.map(|p| p.ip().to_string())),
            };
            let mut state = wasm::RequestState::new(url, address);
            state.body = match ctx.body_peek() {
                BodyPeek::Absent => wasm::BodyState::Absent,
                BodyPeek::Buffered(bytes) => wasm::BodyState::Buffered(bytes),
                BodyPeek::Unread(source) => wasm::BodyState::Unread(Box::new(move || Box::pin(async move { source.read().await }))),
            };
            if response_phase {
                state.response_body = match (ctx.response.as_ref().and_then(|r| r.body.clone()), ctx.response_source.clone()) {
                    (Some(bytes), _) => wasm::BodyState::Buffered(bytes),
                    (None, Some(source)) => wasm::BodyState::Unread(Box::new(move || Box::pin(async move { source.read().await }))),
                    (None, None) => wasm::BodyState::Absent,
                };
            }
            (wit, state)
        }

        /// Put back what the guest did to the request handle.
        fn apply_request(ctx: &mut Context, state: wasm::RequestState) {
            if state.body_touched {
                if let wasm::BodyState::Buffered(bytes) = state.body {
                    ctx.set_body(bytes);
                }
            }
            if state.response_body_touched {
                if let wasm::BodyState::Buffered(bytes) = state.response_body {
                    ctx.response_source = None;
                    if let Some(response) = ctx.response.as_mut() {
                        response.body = Some(bytes);
                    }
                }
            }
        }

        /// Put back the context the guest returned. `Err`: it is not valid.
        fn apply_context(&self, ctx: &mut Context, wit: wasm::Context, response_phase: bool) -> Result<(), String> {
            let method = valid_method(&wit.method)?;
            let path = valid_path(&wit.path)?;
            let headers = headers_in(&wit.headers)?;
            // ⚠ An unchanged principal is kept as it was: its token does not
            // cross, and a plugin that did not touch it must not lose it.
            let principal = match wit.principal {
                None => None,
                Some(p) => match ctx.principal.as_ref() {
                    Some(current) if same_principal(current, &p) => Some(current.clone()),
                    _ => Some(principal_in(p)?),
                },
            };
            let response = if response_phase {
                match (wit.response, ctx.response.as_ref()) {
                    (Some(head), Some(_)) => Some((valid_status(head.status)?, headers_in(&head.headers)?)),
                    _ => None,
                }
            } else {
                None
            };
            ctx.method = method;
            ctx.path = path;
            ctx.headers = headers;
            ctx.backend = wit.backend;
            ctx.principal = principal;
            if let (Some((status, headers)), Some(current)) = (response, ctx.response.as_mut()) {
                current.status = status;
                current.headers = headers;
            }
            if let Some(slot) = self.local {
                match wit.local {
                    Some(value) => ctx.set_local(slot, value),
                    None => {
                        ctx.take_local(slot);
                    }
                }
            }
            Ok(())
        }

        fn flow_of(&self, ctx: &mut Context, result: wasm::PhaseResult, response_phase: bool) -> Flow {
            if let Some(wit) = result.context {
                if let Err(why) = self.apply_context(ctx, wit, response_phase) {
                    return self.fail(ctx, &why);
                }
            }
            match result.flow {
                wasm::Flow::Continue => Flow::Next,
                wasm::Flow::Reply(reply) => match (valid_status(reply.status), headers_in(&reply.headers)) {
                    (Ok(status), Ok(headers)) => Flow::Respond { status, headers, body: Bytes::from(reply.body) },
                    (Err(why), _) | (_, Err(why)) => self.fail(ctx, &why),
                },
                wasm::Flow::Deny(denial) => match valid_status(denial.status) {
                    Ok(status) => Flow::reject(status, denial.reason),
                    Err(why) => self.fail(ctx, &why),
                },
            }
        }

        async fn phase(&self, ctx: &mut Context, response_phase: bool) -> Flow {
            let steps = if response_phase { &self.response } else { &self.request };
            let started = self.timed.then(Instant::now);
            let (wit, state) = self.marshal(ctx, response_phase);
            self.record(&steps.marshal, started);
            let call = if response_phase {
                self.plugin.on_response(wit, state).await
            } else {
                self.plugin.on_request(wit, state).await
            };
            let started = self.timed.then(Instant::now);
            let flow = match call {
                Err(err) => self.fail(ctx, &err.to_string()),
                Ok(call) => {
                    Self::apply_request(ctx, call.request);
                    self.flow_of(ctx, call.result, response_phase)
                }
            };
            self.record(&steps.unmarshal, started);
            flow
        }

        async fn authenticate(&self, ctx: &mut Context) -> Flow {
            let started = self.timed.then(Instant::now);
            let (wit, state) = self.marshal(ctx, false);
            self.record(&self.request.marshal, started);
            let call = self.plugin.authenticate(wit, state).await;
            let started = self.timed.then(Instant::now);
            let flow = match call {
                Err(err) => self.fail(ctx, &err.to_string()),
                Ok(call) => {
                    Self::apply_request(ctx, call.request);
                    match call.result {
                        wasm::AuthResult::Pass => Flow::Next,
                        wasm::AuthResult::Allow(principal) => match principal_in(principal) {
                            Ok(principal) => {
                                ctx.principal = Some(principal);
                                Flow::Next
                            }
                            Err(why) => self.fail(ctx, &why),
                        },
                        wasm::AuthResult::Unauthenticated => {
                            Flow::reject(StatusCode::UNAUTHORIZED, format!("plugin {} did not authenticate the caller", self.plugin.name()))
                        }
                        wasm::AuthResult::Deny(denial) => match valid_status(denial.status) {
                            Ok(status) => Flow::reject(status, denial.reason),
                            Err(why) => self.fail(ctx, &why),
                        },
                    }
                }
            };
            self.record(&self.request.unmarshal, started);
            flow
        }
    }

    #[async_trait::async_trait]
    impl Module for PluginModule {
        fn name(&self) -> &str {
            &self.name
        }

        fn engine(&self) -> Engine {
            Engine::Wasm
        }

        fn has_response_phase(&self) -> bool {
            self.local.is_some() && self.plugin.implements(wasm::Phase::OnResponse)
        }

        fn on_request_sync(&self, _ctx: &mut Context) -> Option<Flow> {
            // A hooks module with only a response phase does nothing on the way in.
            (self.local.is_some() && !self.plugin.implements(wasm::Phase::OnRequest)).then_some(Flow::Next)
        }

        async fn on_request(&self, ctx: &mut Context) -> Flow {
            if self.local.is_none() {
                self.authenticate(ctx).await
            } else {
                self.phase(ctx, false).await
            }
        }

        async fn on_response(&self, ctx: &mut Context) -> Flow {
            // ⚠ Only over a response from LATER in the pipeline — the backend's
            // answer — as for the route's hooks (`HookModule`).
            if ctx.responded_by.as_deref() != Some(crate::stages::FORWARD) || ctx.response.is_none() {
                return Flow::Next;
            }
            self.phase(ctx, true).await
        }
    }

    // ── Validation: the same rules as TypeScript `plugins/marshal.ts` ─────

    fn headers_out(headers: &HeaderMap) -> Vec<(String, String)> {
        headers
            .iter()
            .map(|(name, value)| (name.as_str().to_string(), String::from_utf8_lossy(value.as_bytes()).into_owned()))
            .collect()
    }

    fn headers_in(list: &[(String, String)]) -> Result<HeaderMap, String> {
        let mut headers = HeaderMap::with_capacity(list.len());
        for (name, value) in list {
            let lower = name.to_ascii_lowercase();
            if !gatecast_core::plugin_values::header_name_valid(&lower) {
                return Err(format!("header name {name:?} is not a token"));
            }
            if !gatecast_core::plugin_values::header_value_valid(value) {
                return Err(format!("header {name:?} has a value with a control character"));
            }
            let name = HeaderName::from_bytes(lower.as_bytes()).map_err(|_| format!("header name {name:?} is not a token"))?;
            let value = HeaderValue::from_str(value).map_err(|_| format!("header {name:?} has an invalid value"))?;
            headers.append(name, value);
        }
        Ok(headers)
    }

    fn valid_status(status: u16) -> Result<StatusCode, String> {
        if !gatecast_core::plugin_values::status_valid(status) {
            return Err(format!("status {status} is outside 100-599"));
        }
        StatusCode::from_u16(status).map_err(|_| format!("status {status} is outside 100-599"))
    }

    fn valid_method(method: &str) -> Result<Method, String> {
        if !gatecast_core::plugin_values::method_valid(method) {
            return Err(format!("method {method:?} is not a token"));
        }
        Method::from_bytes(method.as_bytes()).map_err(|_| format!("method {method:?} is not a token"))
    }

    fn valid_path(path: &str) -> Result<String, String> {
        if !gatecast_core::plugin_values::path_valid(path) {
            return Err(format!("path {path:?} is not a request target"));
        }
        Ok(path.to_string())
    }

    /// Whether the guest handed back the principal it was given.
    fn same_principal(current: &Principal, p: &wasm::Principal) -> bool {
        let claims = if current.claims.trim().is_empty() { "{}" } else { current.claims.as_str() };
        current.id == p.id && claims == p.claims && current.internal == p.internal
    }

    fn principal_in(p: wasm::Principal) -> Result<Principal, String> {
        if p.id.is_empty() {
            return Err("a principal needs an id".into());
        }
        if !gatecast_core::plugin_values::claims_valid(&p.claims) {
            return Err("a principal's claims must be a JSON object".into());
        }
        Ok(Principal { id: p.id, claims: p.claims, token: None, internal: p.internal })
    }
}

/// The modules a route's plugins contribute at the authorize position.
pub(crate) fn auth_modules(plugins: &[Arc<dyn RoutePlugin>], route: &str, timed: bool) -> Vec<Arc<dyn Module>> {
    plugins.iter().filter_map(|plugin| plugin.auth_module(route, timed)).collect()
}
