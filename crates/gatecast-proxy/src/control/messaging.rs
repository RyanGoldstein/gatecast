//! The messaging control plane as modules (docs/MODULES.md "Messaging
//! modules"). ⇄ TypeScript `messaging-pipeline.ts` and `messaging-modules.ts`.
//!
//! ```text
//! frames · mesh · leadership · state · presence · byReference
//! ```
//!
//! A route's realtime features are modules in a per-route array, COMPILED
//! once (when the HTTP arrays are: at bind, again on reconfigure) and run for
//! each client frame, join, leave and connection. The order is a contract in
//! both runtimes. A module is in a route's array only when the route uses its
//! feature: `frames` on every messaging route; `byReference` when the route
//! sets `messaging.byReference`; `mesh`, `leadership`, `state` and `presence`
//! when the control plane has them (their rules are one policy for the
//! gateway, so they apply on every messaging route).
//!
//! Phases ([`MessagingPhase`]), each over the modules that have it, in order:
//! `action` (a client frame whose action a module claims — compiled into a
//! table, so a frame reaches only its claimants; the first answer wins, and a
//! frame every claimant passes is a publish), `subscribe` (a join, before
//! anything is sent), `subscribed` (after what is sent, before the reply),
//! `unsubscribe`, and `connect` (once, as a connection opens). Each records
//! `proxy.pipeline.module.duration` with the phase's name when timed.
//!
//! The context is plain data ([`MessagingContext`], [`MessagingJoin`],
//! [`ConnectContext`]); the host is the control plane, reached through the
//! context's handle and never marshalled — the shape a WIT interface maps
//! onto later (docs/MODULES.md).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use gatecast_core::by_reference::ByReferenceRule;
use gatecast_core::json::{Map, Value};
use gatecast_core::leadership::TopicState;
use opentelemetry::KeyValue;

use super::{ControlPlane, SignalOutcome};
use crate::leadership::Leadership;
use crate::module::Engine;
use crate::presence::Presence;
use crate::replay::Replay;

/// The messaging modules, in their contract order. ⇄ TypeScript `MESSAGING_MODULE_ORDER`.
pub const MESSAGING_MODULE_ORDER: [&str; 6] = ["frames", "mesh", "leadership", "state", "presence", "byReference"];

/// A phase, as `proxy.pipeline.module.duration`'s `phase`. ⇄ TypeScript `MessagingPhase`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessagingPhase {
    Action,
    Subscribe,
    Subscribed,
    Unsubscribe,
    Connect,
}

impl MessagingPhase {
    pub const ALL: [MessagingPhase; 5] = [
        MessagingPhase::Action,
        MessagingPhase::Subscribe,
        MessagingPhase::Subscribed,
        MessagingPhase::Unsubscribe,
        MessagingPhase::Connect,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            MessagingPhase::Action => "action",
            MessagingPhase::Subscribe => "subscribe",
            MessagingPhase::Subscribed => "subscribed",
            MessagingPhase::Unsubscribe => "unsubscribe",
            MessagingPhase::Connect => "connect",
        }
    }
}

/// A join in progress: what the joiner will be sent and told. Plain data.
#[derive(Debug, Default)]
pub struct MessagingJoin {
    /// The subscribe carried a resume (`since`).
    pub since_given: bool,
    /// The frames sent before the reply, in order.
    pub frames: Vec<String>,
    /// The reply's `data` so far (`{ replayed, gap? }`), or `None`.
    pub resumed: Option<Map>,
    /// Replay ids the joiner already has (what it resumed after, what a state covers).
    pub covered: Vec<String>,
    /// Who leads the topic, for the reply (`leadership`); `None` on a topic nobody leads.
    pub leader: Option<Value>,
    /// The state the joiner was sent (`state`): `Some(None)` for `null`; `None` when it was sent none.
    pub state_sent: Option<Option<TopicState>>,
    /// The route's replay, when it records the connection's topics, and
    /// whether the transport is directed: what the replay after a state's
    /// `covers` is read from.
    pub(crate) replay: Option<Arc<Replay>>,
    pub(crate) directed: bool,
}

impl MessagingJoin {
    /// Whether the reply so far says `gap: true`.
    pub fn gap(&self) -> bool {
        matches!(self.resumed.as_ref().and_then(|r| r.get("gap")), Some(Value::Bool(true)))
    }
}

/// What a messaging module is handed: plain data, and the handle.
pub struct MessagingContext<'a> {
    pub topic: &'a str,
    pub connection_id: &'a str,
    /// The client frame's `_ref`.
    pub reference: Option<&'a str>,
    /// The client frame (`action` phase).
    pub frame: Option<&'a Map>,
    /// The join (`subscribe`, `subscribed` phases).
    pub join: MessagingJoin,
    plane: &'a ControlPlane,
}

impl<'a> MessagingContext<'a> {
    pub fn new(plane: &'a ControlPlane, topic: &'a str, connection_id: &'a str, reference: Option<&'a str>) -> Self {
        MessagingContext { topic, connection_id, reference, frame: None, join: MessagingJoin::default(), plane }
    }

    /// The handle: the host (the control plane), engine-local.
    pub fn handle(&self) -> &'a ControlPlane {
        self.plane
    }
}

/// What the `connect` phase is handed: the connection, and what its egress keeps by reference.
#[derive(Debug)]
pub struct ConnectContext<'a> {
    pub connection_id: &'a str,
    /// The rule the connection's egress keeps large frames by (`byReference`); `None`: every frame goes as it is.
    pub by_reference: Option<ByReferenceRule>,
}

/// One messaging module: a value compiled from configuration, reaching a
/// frame only through its context. ⇄ TypeScript `MessagingModule`.
#[async_trait::async_trait]
pub trait MessagingModule: Send + Sync {
    fn name(&self) -> &'static str;

    fn engine(&self) -> Engine {
        Engine::Native
    }

    /// The client actions it may answer (`action` phase).
    fn claims(&self) -> &[&'static str] {
        &[]
    }

    /// The phases it has, besides `action` (which [`Self::claims`] says).
    fn phases(&self) -> &[MessagingPhase] {
        &[]
    }

    /// Whether a join of `topic` holds live messages while its work is prepared.
    fn holds(&self, _topic: &str) -> bool {
        false
    }

    /// Answer a claimed action, or pass (`None`).
    async fn action(&self, _ctx: &mut MessagingContext<'_>) -> Option<String> {
        None
    }

    async fn subscribe(&self, _ctx: &mut MessagingContext<'_>) {}

    async fn subscribed(&self, _ctx: &mut MessagingContext<'_>) {}

    async fn unsubscribe(&self, _ctx: &mut MessagingContext<'_>) {}

    fn connect(&self, _ctx: &mut ConnectContext<'_>) {}
}

/// What the gateway has configured, as a route's array is compiled from it.
#[derive(Clone, Default)]
pub struct MessagingFeatures {
    pub leadership: Option<Arc<Leadership>>,
    pub presence: Option<Arc<Presence>>,
    pub mesh: bool,
    /// The route's `messaging.byReference`.
    pub by_reference: Option<ByReferenceRule>,
}

impl MessagingFeatures {
    fn same(&self, other: &MessagingFeatures) -> bool {
        let same_arc = |a: Option<&Arc<Leadership>>, b: Option<&Arc<Leadership>>| match (a, b) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        let same_presence = match (&self.presence, &other.presence) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        same_arc(self.leadership.as_ref(), other.leadership.as_ref()) && same_presence && self.mesh == other.mesh && self.by_reference == other.by_reference
    }
}

type Step = (usize, [KeyValue; 4]);

/// A route's compiled messaging array. ⇄ TypeScript `MessagingPipeline`.
pub struct MessagingPipeline {
    route: String,
    modules: Vec<Arc<dyn MessagingModule>>,
    timed: bool,
    claims: HashMap<&'static str, Vec<Step>>,
    subscribe: Vec<Step>,
    subscribed: Vec<Step>,
    unsubscribe: Vec<Step>,
    connect: Vec<Step>,
    features: MessagingFeatures,
}

impl MessagingPipeline {
    pub fn new(route: &str, modules: Vec<Arc<dyn MessagingModule>>, timed: bool, features: MessagingFeatures) -> Self {
        let step = |index: usize, module: &Arc<dyn MessagingModule>, phase: MessagingPhase| -> Step {
            (
                index,
                [
                    KeyValue::new("route", route.to_string()),
                    KeyValue::new("module", module.name()),
                    KeyValue::new("phase", phase.as_str()),
                    KeyValue::new("engine", module.engine().as_str()),
                ],
            )
        };
        let mut claims: HashMap<&'static str, Vec<Step>> = HashMap::new();
        for (index, module) in modules.iter().enumerate() {
            for action in module.claims() {
                claims.entry(action).or_default().push(step(index, module, MessagingPhase::Action));
            }
        }
        let having = |phase: MessagingPhase| -> Vec<Step> {
            modules.iter().enumerate().filter(|(_, m)| m.phases().contains(&phase)).map(|(i, m)| step(i, m, phase)).collect()
        };
        MessagingPipeline {
            route: route.to_string(),
            subscribe: having(MessagingPhase::Subscribe),
            subscribed: having(MessagingPhase::Subscribed),
            unsubscribe: having(MessagingPhase::Unsubscribe),
            connect: having(MessagingPhase::Connect),
            claims,
            modules,
            timed,
            features,
        }
    }

    pub fn route(&self) -> &str {
        &self.route
    }

    /// The module names, in order.
    pub fn names(&self) -> Vec<&'static str> {
        self.modules.iter().map(|m| m.name()).collect()
    }

    /// Each module, in order: its name, the actions it claims and its other
    /// phases (fixture `messaging-modules.json`).
    pub fn describe(&self) -> Vec<(&'static str, Vec<&'static str>, Vec<&'static str>)> {
        self.modules
            .iter()
            .map(|m| {
                let phases = MessagingPhase::ALL.iter().filter(|p| **p != MessagingPhase::Action && m.phases().contains(p)).map(|p| p.as_str()).collect();
                (m.name(), m.claims().to_vec(), phases)
            })
            .collect()
    }

    /// Whether any module claims `action`.
    pub fn claimed(&self, action: &str) -> bool {
        self.claims.contains_key(action)
    }

    /// Whether a join of `topic` holds live messages for a module (topic state).
    pub fn holds(&self, topic: &str) -> bool {
        self.modules.iter().any(|m| m.holds(topic))
    }

    fn record(&self, started: Option<Instant>, attributes: &[KeyValue; 4]) {
        if let Some(started) = started {
            crate::telemetry::instruments().module_duration.record(started.elapsed().as_secs_f64() * 1000.0, attributes);
        }
    }

    fn start(&self) -> Option<Instant> {
        self.timed.then(Instant::now)
    }

    /// The `action` phase: the first claiming module's answer, or `None` (a publish).
    pub async fn action(&self, action: &str, ctx: &mut MessagingContext<'_>) -> Option<String> {
        for (index, attributes) in self.claims.get(action)? {
            let started = self.start();
            let answer = self.modules[*index].action(ctx).await;
            self.record(started, attributes);
            if answer.is_some() {
                return answer;
            }
        }
        None
    }

    pub async fn subscribe(&self, ctx: &mut MessagingContext<'_>) {
        for (index, attributes) in &self.subscribe {
            let started = self.start();
            self.modules[*index].subscribe(ctx).await;
            self.record(started, attributes);
        }
    }

    pub async fn subscribed(&self, ctx: &mut MessagingContext<'_>) {
        for (index, attributes) in &self.subscribed {
            let started = self.start();
            self.modules[*index].subscribed(ctx).await;
            self.record(started, attributes);
        }
    }

    pub async fn unsubscribe(&self, ctx: &mut MessagingContext<'_>) {
        for (index, attributes) in &self.unsubscribe {
            let started = self.start();
            self.modules[*index].unsubscribe(ctx).await;
            self.record(started, attributes);
        }
    }

    /// The `connect` phase: the rule the connection's egress keeps large frames by.
    pub fn connect(&self, connection_id: &str) -> Option<ByReferenceRule> {
        let mut ctx = ConnectContext { connection_id, by_reference: None };
        for (index, attributes) in &self.connect {
            let started = self.start();
            self.modules[*index].connect(&mut ctx);
            self.record(started, attributes);
        }
        ctx.by_reference
    }
}

/// Which features a route uses, as data: what its messaging array is planned from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MessagingPlanInput {
    pub mesh: bool,
    pub leadership: bool,
    /// A leadership rule keeps a topic state.
    pub state: bool,
    pub presence: bool,
    pub by_reference: bool,
}

/// The modules a route's array holds, in the contract order: `frames` always;
/// each other only when the route uses its feature (`state` only with
/// `leadership`). ⇄ TypeScript `messagingModulePlan`; fixture `messaging-modules.json`.
pub fn messaging_module_plan(input: MessagingPlanInput) -> Vec<&'static str> {
    let uses = |name: &str| match name {
        "frames" => true,
        "mesh" => input.mesh,
        "leadership" => input.leadership,
        "state" => input.leadership && input.state,
        "presence" => input.presence,
        "byReference" => input.by_reference,
        _ => false,
    };
    MESSAGING_MODULE_ORDER.iter().copied().filter(|name| uses(name)).collect()
}

/// Compile a route's messaging array. ⇄ TypeScript `compileMessagingPipeline`.
pub fn compile_messaging(route: &str, features: MessagingFeatures, timed: bool) -> MessagingPipeline {
    let plan = messaging_module_plan(MessagingPlanInput {
        mesh: features.mesh,
        leadership: features.leadership.is_some(),
        state: features.leadership.as_ref().is_some_and(|l| l.has_state()),
        presence: features.presence.is_some(),
        by_reference: features.by_reference.is_some(),
    });
    let modules: Vec<Arc<dyn MessagingModule>> = plan
        .into_iter()
        .filter_map(|name| -> Option<Arc<dyn MessagingModule>> {
            Some(match name {
                "frames" => Arc::new(FramesModule { mesh: features.mesh }),
                "mesh" => Arc::new(MeshModule),
                "leadership" => Arc::new(LeadershipModule { leadership: Arc::clone(features.leadership.as_ref()?) }),
                "state" => Arc::new(StateModule { leadership: Arc::clone(features.leadership.as_ref()?) }),
                "presence" => Arc::new(PresenceModule { presence: Arc::clone(features.presence.as_ref()?) }),
                "byReference" => Arc::new(ByReferenceModule { rule: features.by_reference? }),
                _ => return None,
            })
        })
        .collect();
    MessagingPipeline::new(route, modules, timed, features)
}

/// Every messaging route's compiled array, by route name.
#[derive(Default)]
pub(crate) struct MessagingTable {
    compiled: RwLock<HashMap<String, Arc<MessagingPipeline>>>,
}

impl ControlPlane {
    /// The gateway's messaging features now, for a route with `by_reference`.
    pub fn messaging_features(&self, by_reference: Option<ByReferenceRule>) -> MessagingFeatures {
        MessagingFeatures {
            leadership: self.leadership.get().cloned(),
            presence: self.presence.get().cloned(),
            mesh: self.peer_mesh.is_some(),
            by_reference,
        }
    }

    /// Compile every messaging route given (`(name, byReference)`), now, and
    /// swap the table in one assignment. Called with the HTTP arrays
    /// (`compiled::compile`): at bind and on reconfigure.
    pub fn compile_messaging(&self, routes: &[(String, Option<ByReferenceRule>)], timed: bool) {
        let table: HashMap<String, Arc<MessagingPipeline>> = routes
            .iter()
            .map(|(name, by_reference)| (name.clone(), Arc::new(compile_messaging(name, self.messaging_features(*by_reference), timed))))
            .collect();
        if let Ok(mut slot) = self.messaging.compiled.write() {
            *slot = table;
        }
    }

    /// The compiled array for `route` with `by_reference`: the table's, or —
    /// a route not compiled yet, or whose features changed since — compiled now.
    pub fn messaging_pipeline(&self, route: &str, by_reference: Option<ByReferenceRule>) -> Arc<MessagingPipeline> {
        let features = self.messaging_features(by_reference);
        if let Ok(table) = self.messaging.compiled.read() {
            if let Some(found) = table.get(route).filter(|p| p.features.same(&features)) {
                return Arc::clone(found);
            }
        }
        let timed = self.messaging.compiled.read().ok().and_then(|t| t.get(route).map(|p| p.timed)).unwrap_or_else(|| crate::telemetry::pipeline_metrics_enabled(None));
        let pipeline = Arc::new(compile_messaging(route, features, timed));
        if let Ok(mut table) = self.messaging.compiled.write() {
            table.insert(route.to_string(), Arc::clone(&pipeline));
        }
        pipeline
    }

    /// The `action` phase of connection `id`'s messaging modules for a client
    /// frame: the answer of the first module claiming `action`, or `None` —
    /// then the frame is an ordinary publish.
    pub async fn messaging_action(&self, id: &str, topic: &str, action: &str, reference: Option<&str>, frame: &Map) -> Option<String> {
        let pipeline = self.messaging_of(id);
        if !pipeline.claimed(action) {
            return None;
        }
        let mut ctx = MessagingContext::new(self, topic, id, reference);
        ctx.frame = Some(frame);
        pipeline.action(action, &mut ctx).await
    }

    /// The array connection `id` runs: its route's, with its `byReference`.
    pub fn messaging_of(&self, id: &str) -> Arc<MessagingPipeline> {
        let (route, by_reference) = {
            let inner = self.inner.lock().expect("control plane lock");
            match inner.meta.get(id) {
                Some(meta) => (meta.route.clone(), meta.route_by_reference),
                None => (String::new(), None),
            }
        };
        self.messaging_pipeline(&route, by_reference)
    }
}

// ── The modules ──────────────────────────────────────────────────────

/// `frames`: the gateway's own actions and frames. A `signal` on a gateway
/// without the peer mesh is answered `Unsupported` here, never published (a
/// signal treated as a publish would fan its SDP — addresses — out to every
/// subscriber). Its `$gatecast` marking (`gatecast_core::frames::gatecast_frame`)
/// is the host call every module's frames go through; the rule that nobody
/// else's message carries the field stays in the core, on every route.
struct FramesModule {
    mesh: bool,
}

#[async_trait::async_trait]
impl MessagingModule for FramesModule {
    fn name(&self) -> &'static str {
        "frames"
    }

    fn claims(&self) -> &[&'static str] {
        if self.mesh {
            &[]
        } else {
            &["signal"]
        }
    }

    async fn action(&self, ctx: &mut MessagingContext<'_>) -> Option<String> {
        Some(signal_reply(ctx.handle(), ctx.topic, ctx.reference, SignalOutcome::Refused("Unsupported", None)))
    }
}

/// `mesh`: peer-mesh signalling (docs/PEER-MESH.md), decided by
/// [`ControlPlane::signal`].
struct MeshModule;

#[async_trait::async_trait]
impl MessagingModule for MeshModule {
    fn name(&self) -> &'static str {
        "mesh"
    }

    fn claims(&self) -> &[&'static str] {
        &["signal"]
    }

    async fn action(&self, ctx: &mut MessagingContext<'_>) -> Option<String> {
        let frame = ctx.frame?;
        let plane = ctx.handle();
        let outcome = plane.signal(ctx.connection_id, ctx.topic, frame.get("to"), frame.get("data")).await;
        Some(signal_reply(plane, ctx.topic, ctx.reference, outcome))
    }
}

/// `leadership` (docs/LEADERSHIP.md): an exact topic a rule leads — a joiner
/// is a candidate (eligible by its publish decision, unless the rule says
/// `eligible: "all"`) and its reply says who leads; one that leaves gives up
/// its place.
struct LeadershipModule {
    leadership: Arc<Leadership>,
}

#[async_trait::async_trait]
impl MessagingModule for LeadershipModule {
    fn name(&self) -> &'static str {
        "leadership"
    }

    fn phases(&self) -> &[MessagingPhase] {
        &[MessagingPhase::Subscribe, MessagingPhase::Unsubscribe]
    }

    async fn subscribe(&self, ctx: &mut MessagingContext<'_>) {
        let Some(rule) = self.leadership.rule_for(ctx.topic).cloned() else { return };
        let plane = ctx.handle();
        let eligible = crate::leadership::eligible_without_decision(&rule) || plane.decide(ctx.connection_id, "publish", ctx.topic, None).await.allowed();
        ctx.join.leader = Some(self.leadership.join(ctx.connection_id, plane.principal_of(ctx.connection_id), ctx.topic, eligible).await);
    }

    async fn unsubscribe(&self, ctx: &mut MessagingContext<'_>) {
        self.leadership.leave(ctx.connection_id, ctx.topic, false).await;
    }
}

/// `state`: the leader-held topic state (docs/LEADERSHIP.md), on a topic whose
/// rule keeps one. A joiner with no resume, or whose resume is a gap, is sent
/// the state, then the replay after what it covers (an empty `covers`:
/// everything still held), or `state: null`; one whose state is incomplete
/// waits for the next. `action: "state"` sets it ([`ControlPlane::state_action`]);
/// elsewhere that action stays an ordinary publish.
struct StateModule {
    leadership: Arc<Leadership>,
}

impl StateModule {
    fn keeps(&self, topic: &str) -> bool {
        self.leadership.rule_for(topic).is_some_and(|rule| rule.state.is_some())
    }
}

#[async_trait::async_trait]
impl MessagingModule for StateModule {
    fn name(&self) -> &'static str {
        "state"
    }

    fn claims(&self) -> &[&'static str] {
        &["state"]
    }

    fn phases(&self) -> &[MessagingPhase] {
        &[MessagingPhase::Subscribe, MessagingPhase::Subscribed]
    }

    fn holds(&self, topic: &str) -> bool {
        self.keeps(topic)
    }

    async fn action(&self, ctx: &mut MessagingContext<'_>) -> Option<String> {
        let frame = ctx.frame?;
        ctx.handle().state_action(ctx.connection_id, ctx.topic, ctx.reference, frame).await
    }

    async fn subscribe(&self, ctx: &mut MessagingContext<'_>) {
        if !self.keeps(ctx.topic) || (ctx.join.since_given && !ctx.join.gap()) {
            return;
        }
        let state = self.leadership.state_for(ctx.topic, Some(ctx.connection_id)).await;
        let after_covers = match (&state, ctx.join.replay.as_ref()) {
            (Some(state), Some(replay)) => replay.after_covers(ctx.topic, &state.covers, ctx.join.directed).await,
            _ => None,
        };
        let joined = gatecast_core::leadership::join_with_state(ctx.topic, state.as_ref(), ctx.join.since_given, after_covers);
        ctx.join.frames = joined.frames;
        ctx.join.resumed = joined.resumed;
        if let Some(state) = &state {
            ctx.join.covered.push(state.covers.clone());
        }
        ctx.join.state_sent = Some(state);
    }

    // Sent `state: null`, or any reply that says `gap: true` (`covers` trimmed
    // from replay, the hold overflowed, an exact resume's hold among them):
    // what it has is incomplete, so it waits for the next state the leader
    // sets, and the leader is asked.
    async fn subscribed(&self, ctx: &mut MessagingContext<'_>) {
        let gap = ctx.join.gap();
        if gatecast_core::leadership::join_waits(self.keeps(ctx.topic), ctx.join.state_sent.as_ref().map(Option::as_ref), gap) {
            self.leadership.await_state(ctx.connection_id, ctx.topic);
        }
    }
}

/// `presence` (docs/PRESENCE.md): an exact subscriber of a topic with
/// presence is a member, sent the list now and the changes after it; it
/// leaves when it unsubscribes. `action: "presence"` sets its data
/// ([`ControlPlane::presence_action`]); elsewhere that action stays an
/// ordinary publish.
struct PresenceModule {
    presence: Arc<Presence>,
}

#[async_trait::async_trait]
impl MessagingModule for PresenceModule {
    fn name(&self) -> &'static str {
        "presence"
    }

    fn claims(&self) -> &[&'static str] {
        &["presence"]
    }

    fn phases(&self) -> &[MessagingPhase] {
        &[MessagingPhase::Subscribed, MessagingPhase::Unsubscribe]
    }

    async fn action(&self, ctx: &mut MessagingContext<'_>) -> Option<String> {
        let frame = ctx.frame?;
        ctx.handle().presence_action(ctx.connection_id, ctx.topic, ctx.reference, frame).await
    }

    async fn subscribed(&self, ctx: &mut MessagingContext<'_>) {
        if self.presence.rule_for(ctx.topic).is_some() {
            self.presence.join(ctx.connection_id, ctx.handle().principal_of(ctx.connection_id), ctx.topic);
        }
    }

    async fn unsubscribe(&self, ctx: &mut MessagingContext<'_>) {
        self.presence.leave(ctx.connection_id, ctx.topic);
    }
}

/// `byReference` (docs/BY-REFERENCE.md): on a route with
/// `messaging.byReference`, every frame after the greeting larger than
/// `minBytes` is kept and a `byRef` frame sent in its place
/// ([`ControlPlane::egress`]).
struct ByReferenceModule {
    rule: ByReferenceRule,
}

#[async_trait::async_trait]
impl MessagingModule for ByReferenceModule {
    fn name(&self) -> &'static str {
        "byReference"
    }

    fn phases(&self) -> &[MessagingPhase] {
        &[MessagingPhase::Connect]
    }

    fn connect(&self, ctx: &mut ConnectContext<'_>) {
        ctx.by_reference = Some(self.rule);
    }
}

/// A `signal`'s reply. ⇄ TypeScript's `signaled` and error answers.
pub(crate) fn signal_reply(plane: &ControlPlane, topic: &str, reference: Option<&str>, outcome: SignalOutcome) -> String {
    let number = |n: usize| Value::Number(n.to_string());
    match outcome {
        SignalOutcome::Joined { connection_id, writer, recipients } => {
            let mesh = plane.peer_mesh().expect("joined implies a mesh");
            let mut fields = Map::new();
            fields.insert("connectionId".to_string(), Value::String(connection_id));
            fields.insert("writer".to_string(), Value::Bool(writer));
            fields.insert("iceServers".to_string(), mesh.ice_servers.clone());
            fields.insert("candidates".to_string(), Value::String(mesh.candidates.clone()));
            fields.insert("recipients".to_string(), number(recipients));
            envelope(topic, "signaled", reference, Some(Value::Object(fields)))
        }
        SignalOutcome::Sent { recipients } => {
            let mut fields = Map::new();
            fields.insert("recipients".to_string(), number(recipients));
            envelope(topic, "signaled", reference, Some(Value::Object(fields)))
        }
        SignalOutcome::Left => envelope(topic, "signaled", reference, None),
        SignalOutcome::Refused(reason, retry_after_ms) => {
            let mut fields = Map::new();
            fields.insert("topic".to_string(), Value::String(topic.to_string()));
            fields.insert("action".to_string(), Value::String("error".into()));
            if let Some(reference) = reference {
                fields.insert("_ref".to_string(), Value::String(reference.to_string()));
            }
            fields.insert("data".to_string(), Value::String(reason.into()));
            if let Some(retry) = retry_after_ms {
                fields.insert("retryAfterMs".to_string(), number(retry as usize));
            }
            Value::Object(fields).to_string()
        }
    }
}

/// A reply envelope through the JSON writer: the topic is whatever the client
/// sent, so interpolating it would let a quote forge the rest of the frame.
fn envelope(topic: &str, action: &str, reference: Option<&str>, data: Option<Value>) -> String {
    let mut fields = Map::new();
    fields.insert("topic".to_string(), Value::String(topic.to_string()));
    fields.insert("action".to_string(), Value::String(action.to_string()));
    if let Some(reference) = reference {
        fields.insert("_ref".to_string(), Value::String(reference.to_string()));
    }
    if let Some(data) = data {
        fields.insert("data".to_string(), data);
    }
    Value::Object(fields).to_string()
}
