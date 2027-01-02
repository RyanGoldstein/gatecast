//! Control endpoints: SSE connections, and the two ways a backend reaches one.
//!
//! `gatecast-core` decides WHO may deliver and to whom. This holds the live sockets
//! and does the delivering, which is the half that needs I/O.
//!
//! ## The vertical slice this completes
//!
//! ```text
//! client  GET /_/client   (Accept: text/event-stream)
//!         ← {connectionId, callbackUrl, messageUrl}     first SSE event
//! backend POST {callbackUrl}
//!         → the body arrives on the client's stream
//! ```
//!
//! Until this existed, the Rust pipeline answered 501 for control endpoints —
//! correctly, because authorising a delivery and then having nowhere to deliver
//! it would be the silently-lossy failure this port keeps refusing to build.
//!
//! ## Why a channel rather than the response body
//!
//! An SSE response is open for the life of the connection, so the handler cannot
//! hold the writer and return. Each connection gets an unbounded channel; the
//! response streams its receiving end, and callback/publish push into the
//! sending end from whatever task is handling that request.
//!
//! Unbounded is deliberate and bounded by something else: a slow client is a
//! real risk, but a *bounded* channel makes a backend's callback block on the
//! slowest subscriber, which turns one stalled browser into a stalled backend.
//! The cap that matters is on connections, not on queue depth per connection.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_core::auth::AuthSelector;
use gatecast_core::connections::{
    authorize_callback, authorize_publish, CallbackRefusal, Connection, PublishRefusal, Registry,
    Transport,
};
use gatecast_core::json::Value;
use gatecast_core::messaging::SigningKey;
use gatecast_core::messaging_rules::{self as rules, TopicDecisionCache};
use tokio::sync::{mpsc, OnceCell};

use crate::handler::{ConnectionInfo, RouteHandler, TopicAuthContext, TopicAuthDecision};
use crate::module::Principal;

/// What a live connection is reachable through.
///
/// ⚠ Carries the **message**, not a framed one. Framing is the transport's
/// job — `sse_frame` here, `gatecast_core::ws` in `websocket.rs` — because a single
/// publish fans out to both kinds of subscriber at once, and framing at the
/// send site would deliver `data: {...}` text to a WebSocket client.
type Sender = mpsc::UnboundedSender<Bytes>;

/// The registry plus the sockets behind it, and everything authorization needs.
///
/// `gatecast-core`'s `Registry` is pure state; this pairs each id with the channel
/// that reaches it and with what ADMISSION established — the route, its
/// handler, the verified principal — so every later action is decided against
/// the identity the connection was opened with. Kept under one lock so a
/// connection, its sender and its identity cannot disagree about whether it
/// exists.
pub struct ControlPlane {
    inner: Mutex<Inner>,
    key: SigningKey,
    /// `(callback, message)` prefixes — each its hosting surface's, as
    /// TypeScript's `deriveControlUrls`. Both start as the prefix given to
    /// [`ControlPlane::new`]; `start_server` sets them from the resolved
    /// surfaces ([`ControlPlane::set_prefixes`]).
    prefixes: std::sync::RwLock<(String, String)>,
    /// Where the `publish` endpoint is served — a transport that delivers
    /// through it (SNS) subscribes this path.
    publish_path: std::sync::RwLock<String>,
    /// Peer mesh, when enabled — the twin of `ServerOptions.peerMesh`.
    peer_mesh: Option<PeerMeshConfig>,
    /// Verifies a refreshed credential (`{action:"auth"}`). Set by
    /// `HttpServer::bind` from the same OIDC settings and key cache admission
    /// uses, so the two cannot verify against different issuers. Unset:
    /// refreshes are `Unsupported`.
    authenticator: std::sync::OnceLock<Authenticator>,
    limits: std::sync::OnceLock<PlaneLimits>,
    /// Replay (docs/REPLAY.md), when a route turns it on.
    replay: std::sync::OnceLock<Arc<crate::replay::Replay>>,
    /// The browser client and worker bundles, served at `{prefix}/client` and
    /// `{prefix}/worker` as TypeScript does. `None`: those endpoints 404.
    browser_bundles: Option<(Bytes, Bytes)>,
    client_types: Option<Bytes>,
    /// The embedded Yjs (`{prefix}/yjs.js`, gatecast's built `dist/served/yjs.js`)
    /// and its `bundle_hash`: loaded by a served client for `collab(topic)`
    /// with no adapter. `None`: that path 404s.
    yjs_bundle: Option<(Bytes, String)>,
    /// Each bundle's `bundle_hash` (client, worker, types): its versioned URL's.
    bundle_hashes: (Option<String>, Option<String>, Option<String>),
    /// Single-flight: concurrent asks for one decision key share one hook call.
    in_flight: Mutex<HashMap<String, Arc<OnceCell<TopicAuthDecision>>>>,
    /// Server-side topic handlers — TypeScript's `server.on('topic', [pattern], handler)`.
    topic_handlers: Mutex<Vec<(u64, Option<String>, TopicHandler)>>,
    next_handler_id: std::sync::atomic::AtomicU64,
    /// Server-wide pub-sub hooks, when the host set them.
    server_hooks: std::sync::OnceLock<Arc<dyn crate::handler::ServerHooks>>,
    /// Connection registries by route (`connectionRegistry`, docs/REGISTRY.md).
    registries: std::sync::OnceLock<std::collections::HashMap<String, Arc<crate::registry::ConnectionRegistry>>>,
    /// Forwards client messages to backends; set by `HttpServer::bind`.
    forwarder: std::sync::OnceLock<Arc<crate::client_message::MessageForwarder>>,
    /// Unique to this process — a transport's echo filter and ownership tag.
    instance_id: String,
    /// The cross-instance transport, once attached.
    pubsub: std::sync::OnceLock<crate::pubsub::Attached>,
    /// This instance's place in the cluster (docs/CLUSTER.md), once enabled.
    cluster: std::sync::OnceLock<Arc<crate::cluster::Cluster>>,
    /// Topic leadership (docs/LEADERSHIP.md), when a route asks for it.
    leadership: std::sync::OnceLock<Arc<crate::leadership::Leadership>>,
    /// Leader changes, for `leader_changes()`.
    leader_tx: tokio::sync::broadcast::Sender<crate::leadership::LeaderChange>,
    /// Presence (docs/PRESENCE.md), when a route asks for it.
    presence: std::sync::OnceLock<Arc<crate::presence::Presence>>,
    /// This plane, weakly — what a hook's `ConnectionInfo::subscribe` reaches.
    /// Set the first time the plane is used through its `Arc` (a connection
    /// admitted or connected).
    me: std::sync::OnceLock<std::sync::Weak<ControlPlane>>,
    /// The patterns this instance wants from others — subscriptions and
    /// topic handlers — for the peer transport ([`ControlPlane::watch_interest`]).
    interest: Arc<Mutex<InterestWatch>>,
}

/// What this instance wants delivered from elsewhere: per pattern, how many
/// sources want it (the subscription index counts as one, each topic handler
/// as one), and who is told when a pattern is first or last wanted.
#[derive(Default)]
struct InterestWatch {
    counts: HashMap<String, usize>,
    tx: Option<mpsc::UnboundedSender<(String, bool)>>,
}

impl InterestWatch {
    fn add(&mut self, pattern: &str) {
        // gatecast's own topics are never asked for: cluster messages reach
        // every instance regardless (docs/CLUSTER.md).
        if gatecast_core::cluster::is_reserved_topic(pattern) {
            return;
        }
        let count = self.counts.entry(pattern.to_string()).or_insert(0);
        *count += 1;
        if *count == 1 {
            if let Some(tx) = &self.tx {
                let _ = tx.send((pattern.to_string(), true));
            }
        }
    }

    fn remove(&mut self, pattern: &str) {
        let Some(count) = self.counts.get_mut(pattern) else { return };
        *count -= 1;
        if *count == 0 {
            self.counts.remove(pattern);
            if let Some(tx) = &self.tx {
                let _ = tx.send((pattern.to_string(), false));
            }
        }
    }
}

/// A topic handler's pattern as interest: every topic when it names none.
fn handler_interest(pattern: Option<&str>) -> &str {
    pattern.unwrap_or("**")
}

/// A server-side topic handler: called with the topic and the message as
/// delivered (stamped), after fan-out. Errors are the handler's own business —
/// one handler failing never stops the next, as in TypeScript.
pub type TopicHandler =
    Arc<dyn Fn(String, Value) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync>;

/// The credential verifier a refresh goes through — the same one admission used.
#[derive(Clone)]
pub struct Authenticator {
    pub settings: Option<crate::auth::OidcSettings>,
    pub jwks: Arc<crate::jwks::JwksCache>,
}

/// The peer-mesh settings handed to every member on join.
#[derive(Debug, Clone)]
pub struct PeerMeshConfig {
    /// ICE servers as the browser takes them (`[{ "urls": "stun:…" }]`).
    pub ice_servers: Value,
    /// `all`, `lan`, `private` or `none` — see gatecast's `PeerMeshOptions.candidates`.
    pub candidates: String,
    pub max_signal_bytes: usize,
}

impl PeerMeshConfig {
    /// The candidate policy; a name it does not know is `none` (relay only),
    /// never `all`. `gatecast-server` refuses one at start-up.
    pub fn policy(&self) -> gatecast_core::peer_mesh::CandidatePolicy {
        gatecast_core::peer_mesh::CandidatePolicy::parse(&self.candidates).unwrap_or(gatecast_core::peer_mesh::CandidatePolicy::None)
    }
}

/// What admission established about a connection.
#[derive(Clone, Default)]
pub struct Admission {
    /// The route that accepted it.
    pub route: String,
    /// Its hooks (`on_topic_auth`, `on_connected`, …), when the route is a Rust handler.
    pub handler: Option<Arc<dyn RouteHandler>>,
    /// Who opened it, when the route authenticated the request.
    pub principal: Option<Principal>,
    /// The route's auth selector — what a refreshed credential is verified
    /// against. `None` (an unauthenticated route) refuses refreshes.
    pub selector: Option<AuthSelector>,
    /// `scheme://host[:port]` the connection's callback URL is built on —
    /// TypeScript's `deriveControlUrls`. A directed transport hands it to
    /// other pods, so it must address THIS process.
    pub callback_base: String,
    /// The path the connection was opened on — where a client message is
    /// forwarded by default (TypeScript's `requestContext.path`).
    pub path: String,
    /// The route's named backend — `default` when it names none.
    pub backend: Option<String>,
    /// The allowlisted handshake headers (`ConnectionInfo.headers`).
    pub headers: Option<Vec<(String, String)>>,
    /// The connection-cap slot it holds (`docs/LIMITS.md` §3), given back
    /// when the connection's state is dropped.
    pub slot: Option<Arc<ConnectionSlot>>,
    /// The route's own connection-cap slot, beside the server's.
    pub route_slot: Option<Arc<ConnectionSlot>>,
    /// Subscriptions this connection may hold (its route's cap, else the server's).
    pub subscription_cap: Option<u32>,
    /// The client's address behind trusted proxies, for rate limits on what
    /// the connection sends.
    pub client_address: Option<String>,
    /// The route's `messaging.byReference` (docs/BY-REFERENCE.md).
    pub by_reference: Option<gatecast_core::by_reference::ByReferenceRule>,
}

/// The limits a control plane applies to what connections send
/// (`docs/LIMITS.md` §2, §3); given by `HttpServer::bind`.
pub struct PlaneLimits {
    pub limiter: Option<Arc<crate::rate_store::RateLimiter>>,
    pub caps: Arc<gatecast_core::rate_limit::ConnectionCaps>,
}

/// A slot taken from `ConnectionCaps::open`; dropping it gives it back.
pub struct ConnectionSlot {
    caps: Arc<gatecast_core::rate_limit::ConnectionCaps>,
    key: Option<String>,
}

impl ConnectionSlot {
    pub fn new(caps: Arc<gatecast_core::rate_limit::ConnectionCaps>, key: Option<String>) -> Self {
        ConnectionSlot { caps, key }
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        self.caps.release(self.key.as_deref());
    }
}

/// What a client's `signal` frame earned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalOutcome {
    /// Joined (`hello`): the member's writer status and how many were told.
    Joined { connection_id: String, writer: bool, recipients: usize },
    Sent { recipients: usize },
    /// Left the mesh (`bye`) — the reply carries no data, as in TypeScript.
    Left,
    /// Refused: the client-facing reason, and `retryAfterMs` for `Unavailable`.
    Refused(&'static str, Option<u64>),
}

/// A publish recipient: its id, route hooks and route backend.
type Recipient = (String, Option<Arc<dyn RouteHandler>>, Option<String>);

struct Meta {
    /// The route that admitted it (`Admission::route`).
    route: String,
    handler: Option<Arc<dyn RouteHandler>>,
    principal: Option<Principal>,
    selector: Option<AuthSelector>,
    transport: Transport,
    callback_base: String,
    path: String,
    backend: Option<String>,
    headers: Option<Vec<(String, String)>>,
    /// Held for the connection's life (`Admission::slot`).
    _slot: Option<Arc<ConnectionSlot>>,
    _route_slot: Option<Arc<ConnectionSlot>>,
    subscription_cap: Option<u32>,
    client_address: Option<String>,
    /// Bumped whenever expiry is re-armed or the connection closes, so a
    /// sleeping expiry task can tell it has been superseded.
    expiry_generation: u64,
    expires_at_ms: Option<u64>,
    /// `messaging.byReference`, and the message URL kept frames are fetched
    /// at (set with the connection details).
    by_reference: Option<gatecast_core::by_reference::ByReferenceRule>,
    message_url: Option<String>,
}

struct Inner {
    registry: Registry,
    senders: HashMap<String, Sender>,
    meta: HashMap<String, Meta>,
    decisions: TopicDecisionCache<TopicAuthDecision>,
    /// Live messages held for joiners, by connection then exact topic, while
    /// what goes before them is prepared ([`ControlPlane::hold_live`]).
    holds: HashMap<String, HashMap<String, Hold>>,
    /// Frames kept by reference, by connection (docs/BY-REFERENCE.md).
    refs: HashMap<String, Refs>,
}

/// One connection's frames kept by reference.
struct Refs {
    store: gatecast_core::by_reference::RefStore<Bytes>,
    /// A task drops what expires.
    sweeping: bool,
}

/// A joiner's held live messages: `(replay id, frame)`, in order.
struct Hold {
    queue: Vec<(Option<String>, Bytes)>,
    max: usize,
    overflowed: bool,
}

impl Inner {
    /// A live message on `topic` for connection `id`: sent, or queued while
    /// held. Whether it went to a live connection. ⇄ TypeScript `pushLive`.
    fn send_live(&mut self, id: &str, topic: &str, message_id: Option<&str>, payload: &Bytes) -> bool {
        let Some(tx) = self.senders.get(id) else { return false };
        let hold = if self.holds.is_empty() { None } else { self.holds.get_mut(id).and_then(|t| t.get_mut(topic)) };
        let Some(hold) = hold else { return tx.send(payload.clone()).is_ok() };
        if hold.queue.len() >= hold.max {
            // Too many to keep: what was queued is dropped (the joiner is
            // told of a gap) and holding goes on from this one.
            hold.queue.clear();
            hold.overflowed = true;
        }
        hold.queue.push((message_id.map(str::to_string), payload.clone()));
        true
    }

    fn drop_hold(&mut self, id: &str, topic: &str) -> Option<Hold> {
        let topics = self.holds.get_mut(id)?;
        let hold = topics.remove(topic);
        if topics.is_empty() {
            self.holds.remove(id);
        }
        hold
    }
}

/// Drops a joiner's hold if its subscribe ends without releasing it (the
/// future dropped part-way): nothing is held back for good.
struct HoldGuard<'a> {
    plane: &'a ControlPlane,
    id: &'a str,
    topic: &'a str,
    armed: bool,
}

impl Drop for HoldGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            if let Ok(mut inner) = self.plane.inner.lock() {
                inner.drop_hold(self.id, self.topic);
            }
        }
    }
}

/// A recorded message's replay id.
fn message_id(value: &Value) -> Option<&str> {
    match value {
        Value::Object(o) => match o.get("id") {
            Some(Value::String(id)) => Some(id.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// What happened to a delivery, so the caller can answer with the right status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    /// Delivered to this many recipients. Zero is a legitimate answer for a
    /// publish to a topic nobody is on.
    Delivered(usize),
    /// The signature did not verify — 403.
    BadSignature,
    /// Verified, but the connection is gone — 404.
    UnknownConnection,
    /// Nobody to attribute a publish to — 403.
    Unattributable,
    /// A publish body that is not a JSON object — 400, as TypeScript's
    /// publish endpoint answers.
    InvalidJson,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn transport_name(transport: Transport) -> &'static str {
    transport.as_str()
}

impl ControlPlane {
    pub fn new(secret: impl Into<Vec<u8>>, control_prefix: impl Into<String>) -> Self {
        ControlPlane {
            inner: Mutex::new(Inner {
                registry: Registry::new(),
                senders: HashMap::new(),
                meta: HashMap::new(),
                decisions: TopicDecisionCache::new(rules::MAX_CACHED_DECISIONS),
                holds: HashMap::new(),
                refs: HashMap::new(),
            }),
            key: SigningKey::new(secret),
            prefixes: {
                let prefix: String = control_prefix.into();
                std::sync::RwLock::new((prefix.clone(), prefix))
            },
            publish_path: std::sync::RwLock::new(format!("{}/publish", gatecast_core::surfaces::DEFAULT_PREFIX)),
            peer_mesh: None,
            authenticator: std::sync::OnceLock::new(),
            limits: std::sync::OnceLock::new(),
            replay: std::sync::OnceLock::new(),
            browser_bundles: None,
            yjs_bundle: None,
            client_types: None,
            bundle_hashes: (None, None, None),
            in_flight: Mutex::new(HashMap::new()),
            topic_handlers: Mutex::new(Vec::new()),
            next_handler_id: std::sync::atomic::AtomicU64::new(1),
            forwarder: std::sync::OnceLock::new(),
            server_hooks: std::sync::OnceLock::new(),
            registries: std::sync::OnceLock::new(),
            instance_id: gatecast_core::messaging::random_connection_id(),
            pubsub: std::sync::OnceLock::new(),
            cluster: std::sync::OnceLock::new(),
            leadership: std::sync::OnceLock::new(),
            leader_tx: tokio::sync::broadcast::channel(256).0,
            presence: std::sync::OnceLock::new(),
            me: std::sync::OnceLock::new(),
            interest: Arc::new(Mutex::new(InterestWatch::default())),
        }
    }

    /// This plane, weakly, for the `ConnectionInfo`s hooks receive.
    fn weak_self(&self) -> std::sync::Weak<ControlPlane> {
        self.me.get().cloned().unwrap_or_default()
    }

    // ── Interest (the peer transport, docs/PEER-TRANSPORT.md) ──────────────────────

    /// Watch the patterns this instance wants from other instances: every
    /// subscription pattern (client or server-side) and every topic handler's
    /// (`**` for one with none), gatecast's own topics never. Returns those
    /// wanted now, sorted, and a channel told `(pattern, wanted)` when one is
    /// first wanted or no longer is. A second call replaces the first.
    pub fn watch_interest(&self) -> (Vec<String>, mpsc::UnboundedReceiver<(String, bool)>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let watch = Arc::clone(&self.interest);
        let mut inner = self.inner.lock().expect("control plane lock");
        let mut guard = self.interest.lock().expect("interest lock");
        // The index's patterns are one source each; re-count them from scratch.
        let hook_watch = Arc::clone(&watch);
        let held = inner.registry.set_interest_hook(Box::new(move |pattern, on| {
            let mut watch = hook_watch.lock().expect("interest lock");
            if on {
                watch.add(pattern)
            } else {
                watch.remove(pattern)
            }
        }));
        let handlers: Vec<String> = self
            .topic_handlers
            .lock()
            .expect("topic handlers lock")
            .iter()
            .map(|(_, pattern, _)| handler_interest(pattern.as_deref()).to_string())
            .collect();
        guard.counts.clear();
        guard.tx = None;
        for pattern in held.iter().chain(handlers.iter()) {
            guard.add(pattern);
        }
        guard.tx = Some(tx);
        let mut now: Vec<String> = guard.counts.keys().cloned().collect();
        now.sort();
        drop(guard);
        drop(inner);
        (now, rx)
    }

    /// Replay memory may have missed messages from another instance (a peer
    /// connection lost without `bye`, or a peer's queue overflowed): a resume
    /// from before now is no longer answered from memory alone (docs/REPLAY.md).
    pub fn note_replay_hole(&self) {
        if let Some(replay) = self.replay.get() {
            replay.note_hole();
        }
    }

    /// The peer transport, when it is the one attached.
    pub(crate) fn peer(&self) -> Option<crate::pubsub::peer::PeerHandle> {
        self.pubsub.get().and_then(|a| a.transport.peer())
    }

    // ── Presence (docs/PRESENCE.md) ──────────────────────────────────────

    /// Install presence. The first one wins.
    pub fn set_presence(&self, presence: Arc<crate::presence::Presence>) {
        let _ = self.presence.set(presence);
    }

    /// Presence, when installed.
    pub fn presence_runtime(&self) -> Option<&Arc<crate::presence::Presence>> {
        self.presence.get()
    }

    /// Who is present on `topic`, cluster-wide as this instance knows it, in
    /// order of joining; empty when no rule gives the topic presence.
    /// ⇄ TypeScript `gateway.presence(topic)`.
    pub fn presence(&self, topic: &str) -> Vec<gatecast_core::presence::PresenceMember> {
        match self.presence.get() {
            Some(presence) if presence.rule_for(topic).is_some() => presence.members(topic),
            _ => Vec::new(),
        }
    }

    /// Push one frame to these connections (those still open).
    pub(crate) fn push_to_connections(&self, ids: &[String], frame: &str) {
        let inner = self.inner.lock().expect("control plane lock");
        let bytes = Bytes::from(frame.to_string());
        for id in ids {
            if let Some(tx) = inner.senders.get(id) {
                let _ = tx.send(bytes.clone());
            }
        }
    }

    /// `{ action: "presence", topic, data }` — a member sets its data (`null`
    /// clears it; docs/PRESENCE.md). `None` when the topic has no presence:
    /// then it is an ordinary publish, as before. Answers `{ topic, action:
    /// "presence", _ref, ok: true }` or an error: `not_member`, `too_large`,
    /// `invalid`, or the publish refusal. ⇄ TypeScript `handlePresenceSet`.
    pub async fn presence_action(&self, id: &str, topic: &str, reference: Option<&str>, message: &gatecast_core::json::Map) -> Option<String> {
        let presence = self.presence.get().cloned()?;
        let rule = presence.rule_for(topic)?.clone();
        if !self.exists(id) {
            return Some(not_found(topic, reference));
        }
        let error = |code: &str| {
            let mut fields = gatecast_core::json::Map::new();
            fields.insert("topic".into(), Value::String(topic.to_string()));
            fields.insert("action".into(), Value::String("error".into()));
            if let Some(r) = reference {
                fields.insert("_ref".into(), Value::String(r.to_string()));
            }
            fields.insert("error".into(), Value::String(code.to_string()));
            Value::Object(fields).to_string()
        };
        let member = self.inner.lock().expect("control plane lock").registry.subscriptions_of(id).iter().any(|p| p == topic);
        if !member {
            return Some(error("not_member"));
        }
        if rule.data == gatecast_core::presence::PresenceData::Writers {
            let raw = Value::Object(message.clone()).to_string();
            let decision = self.decide(id, "publish", topic, Some(&raw)).await;
            if !decision.allowed() {
                return Some(refusal_reply(topic, reference, &decision));
            }
        }
        Some(match presence.set(id, topic, message.get("data")) {
            Ok(()) => {
                let mut fields = gatecast_core::json::Map::new();
                fields.insert("topic".into(), Value::String(topic.to_string()));
                fields.insert("action".into(), Value::String("presence".into()));
                if let Some(r) = reference {
                    fields.insert("_ref".into(), Value::String(r.to_string()));
                }
                fields.insert("ok".into(), Value::Bool(true));
                Value::Object(fields).to_string()
            }
            Err(code) => error(code),
        })
    }

    // ── Topic leadership (docs/LEADERSHIP.md) ───────────────────────────

    /// Install topic leadership. The first one wins.
    pub fn set_leadership(&self, leadership: Arc<crate::leadership::Leadership>) {
        let _ = self.leadership.set(leadership);
    }

    pub fn leadership(&self) -> Option<&Arc<crate::leadership::Leadership>> {
        self.leadership.get()
    }

    /// Who leads `topic`, or `None`: nobody, or no rule leads it. ⇄ TypeScript `gateway.leader`.
    pub async fn leader(&self, topic: &str) -> Option<crate::leadership::TopicLeader> {
        let leadership = self.leadership.get()?.clone();
        leadership.rule_for(topic)?;
        leadership.leader(topic).await
    }

    /// Every leader change this instance sees. ⇄ TypeScript `gateway.on('leader', …)`.
    pub fn leader_changes(&self) -> tokio::sync::broadcast::Receiver<crate::leadership::LeaderChange> {
        self.leader_tx.subscribe()
    }

    pub(crate) fn leader_changed(&self, change: crate::leadership::LeaderChange) {
        let _ = self.leader_tx.send(change);
    }

    /// Push a frame, made per recipient, to the connections subscribed to
    /// exactly `topic` (never a pattern's): leadership is per exact topic.
    pub(crate) fn push_to_exact_subscribers(&self, topic: &str, exclude: Option<&str>, frame: impl Fn(&str) -> String) {
        let inner = self.inner.lock().expect("control plane lock");
        for id in inner.registry.recipients(topic, exclude) {
            if !inner.registry.subscriptions_of(&id).iter().any(|p| p == topic) {
                continue;
            }
            if let Some(tx) = inner.senders.get(&id) {
                let _ = tx.send(Bytes::from(frame(&id)));
            }
        }
    }

    /// The routes' connection registries, by route name. The first setting wins.
    pub fn set_registries(&self, registries: std::collections::HashMap<String, Arc<crate::registry::ConnectionRegistry>>) {
        let _ = self.registries.set(registries);
    }

    /// The callback URLs of a principal's live connections, from `route`'s
    /// registry — or the first route keeping one. Empty when none does.
    /// ⇄ TypeScript `connectionsOf`.
    pub async fn connections_of(&self, principal_id: &str, route: Option<&str>) -> Result<Vec<String>, String> {
        let Some(registries) = self.registries.get() else {
            return match route {
                Some(route) => Err(format!("connectionsOf: route {route:?} keeps no connection registry")),
                None => Ok(Vec::new()),
            };
        };
        let registry = match route {
            Some(route) => registries.get(route).ok_or_else(|| format!("connectionsOf: route {route:?} keeps no connection registry"))?,
            None => match registries.iter().min_by(|a, b| a.0.cmp(b.0)) {
                Some((_, r)) => r,
                None => return Ok(Vec::new()),
            },
        };
        registry.lookup(principal_id).await
    }

    /// The registry and the registry's view of a connection: its principal id
    /// and callback URL. `None` when its route keeps none, or it has no principal.
    fn registry_entry(&self, id: &str) -> Option<(Arc<crate::registry::ConnectionRegistry>, String, String, String)> {
        let registries = self.registries.get()?;
        let inner = self.inner.lock().expect("control plane lock");
        let meta = inner.meta.get(id)?;
        let registry = registries.get(&meta.route)?.clone();
        let principal = meta.principal.as_ref()?.id.clone();
        Some((registry, principal, self.callback_url(&meta.callback_base, id), meta.route.clone()))
    }

    /// Server-wide pub-sub hooks — TypeScript's `onClient*` / `onPublish`.
    /// The first setting wins.
    pub fn set_server_hooks(&self, hooks: Arc<dyn crate::handler::ServerHooks>) {
        let _ = self.server_hooks.set(hooks);
    }

    /// The connection as hooks see it.
    fn connection_info(&self, id: &str) -> Option<ConnectionInfo> {
        let inner = self.inner.lock().expect("control plane lock");
        let meta = inner.meta.get(id)?;
        Some(ConnectionInfo::new(id, self.callback_url(&meta.callback_base, id), meta.principal.clone(), meta.headers.clone()).with_plane(self.weak_self()))
    }

    /// Run a server hook off the request path.
    fn spawn_server_hook<F, Fut>(&self, id: &str, hook: F)
    where
        F: FnOnce(Arc<dyn crate::handler::ServerHooks>, ConnectionInfo) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let Some(hooks) = self.server_hooks.get().cloned() else { return };
        let Some(info) = self.connection_info(id) else { return };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        runtime.spawn(hook(hooks, info));
    }

    /// A client publish to other instances — through `on_publish` when set.
    fn forward_content(&self, topic: &str, message: Value) {
        let Some(hooks) = self.server_hooks.get().cloned() else {
            return self.forward(topic, message);
        };
        let Value::Object(message) = message else { return };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let attached = self.pubsub.get().cloned();
        let topic = topic.to_string();
        runtime.spawn(async move {
            let (t, m) = (topic.clone(), message.clone());
            let next = crate::handler::PublishNext(Box::pin(async move {
                if let Some(a) = attached {
                    a.transport.publish(&t, &m, &a.ctx).await;
                }
            }));
            hooks.on_publish(&topic, &message, next).await;
        });
    }

    /// Where client messages are forwarded. The first setting wins.
    pub fn set_forwarder(&self, forwarder: crate::client_message::MessageForwarder) {
        let _ = self.forwarder.set(Arc::new(forwarder));
    }

    pub(crate) fn forwarder(&self) -> Option<Arc<crate::client_message::MessageForwarder>> {
        self.forwarder.get().cloned()
    }

    /// What forwarding a client message needs to know about its connection.
    pub(crate) fn message_route(&self, id: &str) -> Option<crate::client_message::MessageRoute> {
        let inner = self.inner.lock().expect("control plane lock");
        let meta = inner.meta.get(id)?;
        Some(crate::client_message::MessageRoute {
            handler: meta.handler.clone(),
            path: meta.path.clone(),
            backend: meta.backend.clone(),
            principal: meta.principal.clone(),
            selector: meta.selector.clone(),
        })
    }

    /// This process's instance id.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Attach the cross-instance transport. The first one wins — two live
    /// transports would deliver every message twice. Returns the context to
    /// `start` / `stop` it with.
    pub fn attach_transport(self: &Arc<Self>, transport: Arc<dyn crate::pubsub::PubSubTransport>) -> crate::pubsub::TransportContext {
        let ctx = crate::pubsub::TransportContext::new(self.instance_id.clone(), Arc::downgrade(self));
        let _ = self.pubsub.set(crate::pubsub::Attached { transport, ctx: ctx.clone() });
        ctx
    }

    /// Let the attached transport decode a publish-endpoint body (SNS).
    pub async fn decode_publish(&self, body: &[u8], headers: &http::HeaderMap, url_topic: &str) -> crate::pubsub::Decoded {
        match self.pubsub.get().cloned() {
            Some(a) => a.transport.decode(body, headers, url_topic, &a.ctx).await,
            None => crate::pubsub::Decoded::NotDecoded,
        }
    }

    // ── The cluster (docs/CLUSTER.md) ────────────────────────────────────

    /// Join the cluster: `base` is where other instances reach this one
    /// (`callback_base_url`, with the callback surface's port), `redis` the
    /// app's Redis for leases. The first call wins. Start it with
    /// [`crate::cluster::Cluster::start`] once the transport has started.
    pub fn enable_cluster(self: &Arc<Self>, base: Option<&str>, redis: Option<(&str, Option<&str>)>) -> Arc<crate::cluster::Cluster> {
        Arc::clone(self.cluster.get_or_init(|| {
            let cluster = Arc::new(crate::cluster::Cluster::new(Arc::downgrade(self), &self.instance_id, base, redis));
            // Another instance resuming a topic this one may hold (docs/REPLAY.md).
            let weak = Arc::downgrade(self);
            cluster.on_message(Arc::new(move |message| {
                if message.op == "replay.request" {
                    if let Some(plane) = weak.upgrade() {
                        plane.answer_replay_request(message);
                    }
                }
            }));
            cluster
        }))
    }

    /// A resume from `since` on one topic: this instance's replay, then —
    /// with no Redis behind it, the cluster on and another instance known —
    /// the others' memory (`replay.request`). `None`: a gap.
    async fn replay_since(&self, replay: &crate::replay::Replay, topic: &str, since: &str, directed: bool) -> Option<Vec<String>> {
        if let Some(frames) = replay.since(topic, since, directed).await {
            return Some(frames);
        }
        if directed || replay.has_redis() || replay.max_messages(topic).is_none() {
            return None;
        }
        let cluster = self.cluster.get().filter(|c| c.active())?.clone();
        let reply_url = cluster.reply_url()?;
        if cluster.others().is_empty() {
            return None;
        }
        replay.ask_others(&cluster, topic, since, &reply_url).await
    }

    /// Another instance asks what followed `since` on a topic: answered only
    /// by an instance whose memory holds it whole, to the asker's own
    /// address, never through a directed transport. ⇄ TypeScript `answerReplayRequest`.
    fn answer_replay_request(&self, message: &gatecast_core::cluster::ClusterMessage) {
        let (Some(replay), Some(cluster)) = (self.replay.get().cloned(), self.cluster.get().cloned()) else { return };
        if self.transport_directed() {
            return;
        }
        let Some(request) = gatecast_core::peer::decode_replay_request(&message.fields) else { return };
        if !gatecast_core::leadership::reply_url_allowed(&request.reply_url, cluster.base_known(&message.from).as_deref()) {
            gatecast_core::dp_debug!("[replay] replay.request from {}: reply URL not under its base, ignored", message.from);
            return;
        }
        let Some(frames) = replay.memory_since(&request.subject, &request.since) else { return };
        let Some(body) = gatecast_core::peer::replay_answer_body(&frames, gatecast_core::peer::REPLAY_ANSWER_MAX_BYTES) else {
            gatecast_core::dp_debug!("[replay] replay.request {}: answer too large, not sent", request.request_id);
            return;
        };
        let headers = vec![
            ("content-type", gatecast_core::peer::REPLAY_ANSWER_TYPE.to_string()),
            (gatecast_core::peer::REPLAY_REQUEST_HEADER, request.request_id.clone()),
        ];
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        runtime.spawn(async move {
            let wait = std::time::Duration::from_millis(gatecast_core::peer::REPLAY_REQUEST_WAIT_MS);
            let status = cluster.post(&request.reply_url, &headers, body.into_bytes(), wait).await;
            if status == Some(http::StatusCode::OK) {
                crate::telemetry::record_replay_remote_answer("sent");
            }
            gatecast_core::dp_debug!("[replay] topic={} answered replay.request {}: {status:?}", request.subject, request.request_id);
        });
    }

    /// This instance's cluster, once enabled.
    pub fn cluster(&self) -> Option<&Arc<crate::cluster::Cluster>> {
        self.cluster.get()
    }

    /// The tag callback URLs are addressed with: only when other instances
    /// can reach this one (a transport and a base).
    fn routed_tag(&self) -> Option<&str> {
        let cluster = self.cluster.get()?;
        // Reached through the transport or known by gossip (TypeScript `cluster.announced`).
        ((self.pubsub.get().is_some() || cluster.gossip().is_some()) && cluster.base().is_some()).then(|| cluster.tag())
    }

    /// Publish straight to the transport — cluster messages, which never fan out here.
    pub async fn transport_publish(&self, topic: &str, message: gatecast_core::json::Map) {
        if let Some(a) = self.pubsub.get().cloned() {
            a.transport.publish(topic, &message, &a.ctx).await;
        }
    }

    /// The attached transport is directed.
    pub fn transport_directed(&self) -> bool {
        self.pubsub.get().is_some_and(|a| a.transport.directed())
    }

    /// Register a subscription with a directed transport.
    pub async fn transport_subscribe(&self, topic: &str, subscriber: crate::pubsub::SubscriberRef) {
        if let Some(a) = self.pubsub.get().cloned() {
            a.transport.on_subscribe(topic, &subscriber, &a.ctx).await;
        }
    }

    /// A directed transport delivering a cluster message to this instance's
    /// own subscription: signed like any callback, but no route's.
    pub fn cluster_callback(&self, signature: &str, body: &[u8]) -> Delivery {
        let Some(cluster) = self.cluster.get() else { return Delivery::UnknownConnection };
        if !self.key.verify(cluster.connection_id(), signature) {
            return Delivery::BadSignature;
        }
        let Some(message) = crate::cluster::directed_body(body) else { return Delivery::InvalidJson };
        cluster.receive(&message);
        Delivery::Delivered(0)
    }

    /// The attached transport's name, if any.
    pub fn transport_name(&self) -> Option<String> {
        self.pubsub.get().map(|a| a.transport.name().to_string())
    }

    /// Run a transport hook off the request path (fire-and-forget, as TypeScript).
    fn spawn_transport<F, Fut>(&self, hook: F)
    where
        F: FnOnce(crate::pubsub::Attached) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let Some(attached) = self.pubsub.get().cloned() else { return };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        runtime.spawn(hook(attached));
    }

    /// Hand a locally published message to the transport for other instances.
    fn forward(&self, topic: &str, message: Value) {
        let Value::Object(message) = message else { return };
        let topic = topic.to_string();
        self.spawn_transport(move |a| async move { a.transport.publish(&topic, &message, &a.ctx).await });
    }

    fn subscriber_ref(&self, inner: &Inner, id: &str) -> Option<crate::pubsub::SubscriberRef> {
        let meta = inner.meta.get(id)?;
        Some(crate::pubsub::SubscriberRef {
            connection_id: id.to_string(),
            callback_url: self.callback_url(&meta.callback_base, id),
            principal_id: meta.principal.as_ref().map(|p| p.id.clone()),
            instance_id: self.instance_id.clone(),
        })
    }

    fn notify_subscription(&self, id: &str, topic: &str, subscribed: bool) {
        if self.pubsub.get().is_none() {
            return;
        }
        let Some(subscriber) = self.subscriber_ref(&self.inner.lock().expect("control plane lock"), id) else { return };
        let topic = topic.to_string();
        self.spawn_transport(move |a| async move {
            if subscribed {
                a.transport.on_subscribe(&topic, &subscriber, &a.ctx).await
            } else {
                a.transport.on_unsubscribe(&topic, &subscriber, &a.ctx).await
            }
        });
    }

    /// A message from another instance: to local subscribers and topic
    /// handlers, `{...message, topic}` — TypeScript's `publishToSubscribers`.
    /// A mesh signal goes to eligible members only, never to handlers, and is
    /// never forwarded again.
    pub fn deliver_external(&self, topic: &str, mut message: gatecast_core::json::Map) -> usize {
        // Another instance's cluster message (docs/CLUSTER.md): the cluster's, never a subscriber's.
        if topic == gatecast_core::cluster::CLUSTER_TOPIC {
            if let Some(cluster) = self.cluster.get() {
                cluster.receive(&Value::Object(message));
            }
            return 0;
        }
        message.insert("topic".to_string(), Value::String(topic.to_string()));
        // Recorded for replay — keeping the id the publishing instance gave it.
        let value = Value::Object(self.record(topic, message));
        let payload = Bytes::from(value.to_string());
        let mut inner = self.inner.lock().expect("control plane lock");
        if let Some(signal) = as_signal(&payload) {
            return deliver_signal(&inner, topic, &signal.from, signal.to.as_deref(), &payload);
        }
        let mut delivered = 0;
        let recipients = recipients_timed(&inner.registry, topic, None);
        let found = recipients.len();
        for id in recipients {
            if inner.send_live(&id, topic, message_id(&value), &payload) {
                delivered += 1;
            }
        }
        drop(inner);
        record_fanout(delivered);
        gatecast_core::dp_debug!("[publish] external fan-out topic={topic} recipients={found}");
        self.dispatch_topic(topic, &value);
        delivered
    }

    /// Enable the peer mesh.
    pub fn with_peer_mesh(mut self, config: PeerMeshConfig) -> Self {
        self.peer_mesh = Some(config);
        self
    }

    /// Let connections refresh their credential (`{action:"auth", token}`).
    /// The first setting wins; `HttpServer::bind` calls this.
    pub fn set_limits(&self, limits: PlaneLimits) {
        let _ = self.limits.set(limits);
    }

    /// A rate limit on what connection `id` sends (`messages`, `publishes`,
    /// `subscribes`): `Some(reply)` when it is refused. ⇄ TypeScript
    /// `limitedAction`. Header keys do not apply: a frame has no headers.
    pub async fn limited(&self, id: &str, counted: gatecast_core::rate_limit::Counted, topic: &str, reference: Option<&str>) -> Option<String> {
        self.limited_for(id, counted, topic, reference).await.map(|(reply, _)| reply)
    }

    /// `limited`, with the `Retry-After` seconds for an HTTP answer.
    pub async fn limited_for(&self, id: &str, counted: gatecast_core::rate_limit::Counted, topic: &str, reference: Option<&str>) -> Option<(String, u64)> {
        let limiter = self.limits.get()?.limiter.as_ref()?;
        if !limiter.counts(counted) {
            return None;
        }
        let (route, user, address, path) = {
            let inner = self.inner.lock().expect("control plane lock");
            let meta = inner.meta.get(id)?;
            let route = inner.registry.get(id).map(|c| c.route.clone()).unwrap_or_default();
            (route, meta.principal.as_ref().map(|p| p.id.clone()), meta.client_address.clone(), meta.path.clone())
        };
        let buckets = {
            let no_header = |_: &str| None;
            let caller = gatecast_core::rate_limit::Caller { address: address.as_deref(), user: user.as_deref(), route: &route, header: &no_header };
            limiter.limiter.buckets(counted, &path, &caller)
        };
        let limited = limiter.check(buckets).await?;
        crate::telemetry::record_refusal(crate::telemetry::Refusal::RateLimited);
        let mut fields = gatecast_core::json::Map::new();
        fields.insert("topic".to_string(), Value::String(topic.to_string()));
        fields.insert("action".to_string(), Value::String("error".into()));
        if let Some(reference) = reference {
            fields.insert("_ref".to_string(), Value::String(reference.to_string()));
        }
        fields.insert("data".to_string(), Value::String("RateLimited".into()));
        fields.insert("retryAfterMs".to_string(), Value::Number((limited.retry_after_secs * 1000).to_string()));
        Some((Value::Object(fields).to_string(), limited.retry_after_secs))
    }

    pub fn set_authenticator(&self, authenticator: Authenticator) {
        let _ = self.authenticator.set(authenticator);
    }

    /// Serve the browser client and worker (gatecast's built bundles).
    ///
    /// Served by version too (`client.<hash>.js`, `worker.<hash>.js`): the
    /// hashes are of these bytes. Wrap the client with
    /// `surfaces::wrap_served_client` and the worker's hash, so it loads its
    /// worker by the versioned URL.
    pub fn with_browser_bundles(mut self, client_js: impl Into<Bytes>, worker_js: impl Into<Bytes>) -> Self {
        let (client, worker) = (client_js.into(), worker_js.into());
        self.bundle_hashes.0 = Some(gatecast_core::surfaces::bundle_hash(&client));
        self.bundle_hashes.1 = Some(gatecast_core::surfaces::bundle_hash(&worker));
        self.browser_bundles = Some((client, worker));
        self
    }

    /// The current hash of `client`, `worker` or the client's types (`types`),
    /// when that file is configured.
    pub fn bundle_hash(&self, file: &str) -> Option<&str> {
        match file {
            "client" => self.bundle_hashes.0.as_deref(),
            "worker" => self.bundle_hashes.1.as_deref(),
            "types" => self.bundle_hashes.2.as_deref(),
            "yjs" => self.yjs_bundle.as_ref().map(|(_, hash)| hash.as_str()),
            _ => None,
        }
    }

    /// Serve the embedded Yjs at `{prefix}/yjs.js` (gatecast's built
    /// `dist/served/yjs.js`, as it is): a served client loads it for
    /// `client.collab(topic)` with no adapter. Cached as the client is:
    /// `yjs.js` redirects to `yjs.<hash>.js`, immutable. ⇄ TypeScript.
    pub fn with_yjs_bundle(mut self, yjs_js: impl Into<Bytes>) -> Self {
        let yjs = yjs_js.into();
        let hash = gatecast_core::surfaces::bundle_hash(&yjs);
        self.yjs_bundle = Some((yjs, hash));
        self
    }

    /// The embedded Yjs, when configured.
    pub fn yjs_bundle(&self) -> Option<Bytes> {
        self.yjs_bundle.as_ref().map(|(bytes, _)| bytes.clone())
    }

    /// Serve the browser client's types at `{prefix}/client.d.ts` (gatecast's
    /// built `dist/served/client.d.ts`), named by `X-TypeScript-Types` on the
    /// client.
    pub fn with_client_types(mut self, types: impl Into<Bytes>) -> Self {
        let types = types.into();
        self.bundle_hashes.2 = Some(gatecast_core::surfaces::bundle_hash(&types));
        self.client_types = Some(types);
        self
    }

    /// The client's types, when configured.
    pub fn client_types(&self) -> Option<Bytes> {
        self.client_types.clone()
    }

    /// The bundle for `client` or `worker`, when configured.
    pub fn browser_bundle(&self, endpoint: &str) -> Option<Bytes> {
        let (client, worker) = self.browser_bundles.as_ref()?;
        match endpoint {
            "client" => Some(client.clone()),
            "worker" => Some(worker.clone()),
            _ => None,
        }
    }

    pub fn peer_mesh(&self) -> Option<&PeerMeshConfig> {
        self.peer_mesh.as_ref()
    }

    /// Register an anonymous connection on no particular route — what tests and
    /// a route with no auth and no hooks amount to.
    pub fn open(&self, id: String, route: &str, transport: Transport) -> mpsc::UnboundedReceiver<Bytes> {
        self.open_with(id, transport, Admission { route: route.to_string(), ..Admission::default() })
    }

    fn open_with(&self, id: String, transport: Transport, admission: Admission) -> mpsc::UnboundedReceiver<Bytes> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut inner = self.inner.lock().expect("control plane lock");
        inner.registry.insert(Connection {
            id: id.clone(),
            transport,
            principal: admission.principal.as_ref().map(|p| p.id.clone()),
            route: admission.route.clone(),
        });
        inner.meta.insert(
            id.clone(),
            Meta {
                route: admission.route.clone(),
                handler: admission.handler,
                principal: admission.principal,
                selector: admission.selector,
                transport,
                callback_base: admission.callback_base,
                path: admission.path,
                backend: admission.backend,
                headers: admission.headers,
                _slot: admission.slot,
                _route_slot: admission.route_slot,
                subscription_cap: admission.subscription_cap,
                client_address: admission.client_address,
                expiry_generation: 0,
                expires_at_ms: None,
                by_reference: admission.by_reference,
                message_url: None,
            },
        );
        crate::telemetry::instruments().connections_active.add(1, &[opentelemetry::KeyValue::new("transport", transport.as_str())]);
        gatecast_core::dp_debug!("[connections] created connectionId={id} type={}", transport.as_str());
        inner.senders.insert(id, tx);
        rx
    }

    /// Register a connection that admission authenticated: its route, hooks
    /// and verified principal, with expiry armed at the credential's `exp`.
    /// Call [`connected`](Self::connected) once the first message is out.
    pub fn open_admitted(
        self: &Arc<Self>,
        id: String,
        transport: Transport,
        admission: Admission,
    ) -> mpsc::UnboundedReceiver<Bytes> {
        let _ = self.me.set(Arc::downgrade(self));
        let rx = self.open_with(id.clone(), transport, admission);
        self.arm_expiry(&id);
        rx
    }

    /// `on_connected`, fire-and-forget — after the connection details are sent,
    /// as in TypeScript.
    pub fn connected(self: &Arc<Self>, id: &str) {
        let _ = self.me.set(Arc::downgrade(self));
        let route = self.hook_info(id);
        let server = self.server_hooks.get().cloned().zip(self.connection_info(id));
        let registry = self.registry_entry(id);
        if route.is_none() && server.is_none() && registry.is_none() {
            return;
        }
        tokio::spawn(async move {
            if let Some((registry, principal, url, name)) = registry {
                if let Err(why) = registry.connected(&principal, &url).await {
                    gatecast_core::dp_error!("gatecast-proxy: connection registry ({name}) connect failed: {why}");
                }
            }
            if let Some((handler, info)) = route {
                handler.on_connected(&info).await;
            }
            // The server-wide hook after the route's own, as TypeScript.
            if let Some((hooks, info)) = server {
                hooks.on_client_connect(&info).await;
            }
        });
    }

    fn hook_info(&self, id: &str) -> Option<(Arc<dyn RouteHandler>, ConnectionInfo)> {
        let inner = self.inner.lock().expect("control plane lock");
        let meta = inner.meta.get(id)?;
        let handler = meta.handler.clone()?;
        Some((
            handler,
            ConnectionInfo::new(id, self.callback_url(&meta.callback_base, id), meta.principal.clone(), meta.headers.clone()).with_plane(self.weak_self()),
        ))
    }

    /// Drop a connection: its mesh peers are told, it leaves every index, and
    /// `on_disconnected` runs after the route's `disconnect_delay_ms`.
    pub fn close(&self, id: &str) {
        if let Some(leadership) = self.leadership.get() {
            leadership.disconnected(id);
        }
        if let Some(presence) = self.presence.get() {
            presence.disconnected(id);
        }
        let hook = self.hook_info(id);
        let server = self.server_hooks.get().cloned().zip(self.connection_info(id));
        let registry = self.registry_entry(id);
        let (byes, subscriber) = {
            let mut inner = self.inner.lock().expect("control plane lock");
            let subscriber = self.subscriber_ref(&inner, id);
            // Tell its peers first — they close their channels to it.
            let mut byes = Vec::new();
            for topic in inner.registry.mesh_topics(id) {
                byes.extend(leave_and_announce(&mut inner, id, &topic, "disconnected").map(|bye| (topic, bye)));
            }
            let subscriptions = inner.registry.subscriptions_of(id).len() as i64;
            inner.registry.remove(id);
            inner.senders.remove(id);
            inner.holds.remove(id);
            inner.refs.remove(id);
            if let Some(meta) = inner.meta.remove(id) {
                // also cancels any pending expiry
                let i = crate::telemetry::instruments();
                i.connections_active.add(-1, &[opentelemetry::KeyValue::new("transport", meta.transport.as_str())]);
                gatecast_core::dp_debug!("[connections] removed connectionId={id} type={}", meta.transport.as_str());
                if subscriptions > 0 {
                    i.subscriptions_active.add(-subscriptions, &[]);
                }
            }
            (byes, subscriber)
        };
        for (topic, bye) in byes {
            self.forward(&topic, bye);
        }
        // A directed transport must forget it, or it keeps delivering to a dead address.
        if let Some(subscriber) = subscriber {
            self.spawn_transport(move |a| async move { a.transport.on_connection_closed(&subscriber, &a.ctx).await });
        }
        if hook.is_some() || server.is_some() || registry.is_some() {
            // Not every caller is inside a runtime (a guard dropped at shutdown).
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    if let Some((handler, info)) = hook {
                        let delay = handler.disconnect_delay_ms();
                        if delay > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                        }
                        handler.on_disconnected(&info).await;
                    }
                    // After the route's own hook, as TypeScript.
                    if let Some((registry, principal, url, name)) = registry {
                        if let Err(why) = registry.disconnected(&principal, &url).await {
                            gatecast_core::dp_error!("gatecast-proxy: connection registry ({name}) disconnect failed: {why}");
                        }
                    }
                    // After the route's own, as TypeScript.
                    if let Some((hooks, info)) = server {
                        hooks.on_client_disconnect(&info).await;
                    }
                });
            }
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().expect("control plane lock").registry.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The connection's current verified principal id.
    pub fn principal_of(&self, id: &str) -> Option<String> {
        let inner = self.inner.lock().expect("control plane lock");
        inner.meta.get(id).and_then(|m| m.principal.as_ref().map(|p| p.id.clone()))
    }

    /// Subscribe WITHOUT authorization — the server-side `ConnectionInfo.subscribe`
    /// a backend or hook calls. Clients go through [`subscribe_action`](Self::subscribe_action).
    pub fn subscribe(&self, id: &str, topic: &str) -> bool {
        let added = self.inner.lock().expect("control plane lock").registry.subscribe(id, topic);
        if added {
            gatecast_core::dp_debug!("[topics] addSubscription connectionId={id} pattern={topic}");
        }
        added
    }

    /// Unsubscribe WITHOUT authorization; leaves meshes the connection no longer reads.
    pub fn unsubscribe(&self, id: &str, topic: &str) {
        let byes = {
            let mut inner = self.inner.lock().expect("control plane lock");
            // Said only for a subscription that was held, as TypeScript.
            if gatecast_core::log::debug_enabled() && inner.registry.subscriptions_of(id).iter().any(|p| p == topic) {
                gatecast_core::dp_debug!("[topics] removeSubscription connectionId={id} pattern={topic}");
            }
            inner.registry.unsubscribe(id, topic);
            inner.drop_hold(id, topic);
            let mut byes = Vec::new();
            for stale in inner.registry.stale_meshes(id) {
                byes.extend(leave_and_announce(&mut inner, id, &stale, "unsubscribed").map(|bye| (stale, bye)));
            }
            byes
        };
        for (topic, bye) in byes {
            self.forward(&topic, bye);
        }
    }

    // ── Authorization ────────────────────────────────────────────────────

    /// Ask the route — or the cache — whether `action` on `topic` is allowed.
    ///
    /// The twin of TypeScript's `decide`: no hook allows; a cached decision is
    /// reused until its `ttl_ms`; concurrent asks for one key share one hook
    /// call; `unavailable` is never cached (`rules::TopicDecisionCache`).
    async fn decide(&self, id: &str, action: &str, topic: &str, message: Option<&str>) -> TopicAuthDecision {
        // gatecast's own topics (docs/CLUSTER.md): refused before any hook, never cached.
        if gatecast_core::cluster::is_reserved_topic(topic) {
            return TopicAuthDecision::Deny { ttl_ms: None };
        }
        let (handler, principal, transport) = {
            let inner = self.inner.lock().expect("control plane lock");
            match inner.meta.get(id) {
                Some(meta) => (meta.handler.clone(), meta.principal.clone(), meta.transport),
                None => return TopicAuthDecision::Deny { ttl_ms: None },
            }
        };
        let Some(handler) = handler else { return TopicAuthDecision::Allow { ttl_ms: None } };
        let key = rules::decision_key(principal.as_ref().map(|p| p.id.as_str()), action, topic);
        let counted = |outcome: &'static str| {
            crate::telemetry::instruments().topic_auth_decisions.add(
                1,
                &[opentelemetry::KeyValue::new("action", action.to_string()), opentelemetry::KeyValue::new("outcome", outcome)],
            );
        };
        if let Some(cached) = self.inner.lock().expect("control plane lock").decisions.get(&key, now_ms()) {
            counted("cached");
            return cached;
        }

        let cell = {
            let mut flights = self.in_flight.lock().expect("in-flight lock");
            Arc::clone(flights.entry(key.clone()).or_insert_with(|| Arc::new(OnceCell::new())))
        };
        let decision = cell
            .get_or_init(|| async {
                let ctx = TopicAuthContext {
                    action,
                    topic,
                    connection_id: id,
                    principal: principal.as_ref(),
                    transport: transport_name(transport),
                    message,
                    internal: false,
                };
                let started = std::time::Instant::now();
                let decision = handler.on_topic_auth(&ctx).await;
                crate::telemetry::instruments().topic_auth_duration.record(
                    crate::telemetry::ms_since(started),
                    &[opentelemetry::KeyValue::new("action", action.to_string())],
                );
                decision
            })
            .await
            .clone();
        {
            let mut flights = self.in_flight.lock().expect("in-flight lock");
            if flights.get(&key).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                flights.remove(&key);
            }
        }
        self.inner.lock().expect("control plane lock").decisions.store(
            &key,
            decision.clone(),
            decision.ttl_ms(),
            decision.unavailable(),
            now_ms(),
        );
        counted(if decision.allowed() {
            "allow"
        } else if decision.unavailable() {
            "unavailable"
        } else {
            "deny"
        });
        decision
    }

    /// Register a server-side topic handler, for every topic or those matching
    /// `pattern` (a topic glob). Returns an id for [`off_topic`](Self::off_topic).
    pub fn on_topic(&self, pattern: Option<&str>, handler: TopicHandler) -> u64 {
        let id = self.next_handler_id.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.topic_handlers.lock().expect("topic handlers lock").push((id, pattern.map(str::to_string), handler));
        self.interest.lock().expect("interest lock").add(handler_interest(pattern));
        id
    }

    pub fn off_topic(&self, id: u64) {
        let mut gone = Vec::new();
        self.topic_handlers.lock().expect("topic handlers lock").retain(|(h, pattern, _)| {
            if *h == id {
                gone.push(handler_interest(pattern.as_deref()).to_string());
            }
            *h != id
        });
        let mut interest = self.interest.lock().expect("interest lock");
        for pattern in gone {
            interest.remove(&pattern);
        }
    }

    /// `dispatchToTopicHandlers`: every matching handler, in registration
    /// order, one after another, off the request path. Not for mesh signals.
    fn dispatch_topic(&self, topic: &str, message: &Value) {
        let matching: Vec<TopicHandler> = self
            .topic_handlers
            .lock()
            .expect("topic handlers lock")
            .iter()
            .filter(|(_, pattern, _)| pattern.as_deref().is_none_or(|p| p == topic || gatecast_core::glob::topic_match(p, topic)))
            .map(|(_, _, handler)| Arc::clone(handler))
            .collect();
        if matching.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let topic = topic.to_string();
        let message = message.clone();
        runtime.spawn(async move {
            for handler in matching {
                handler(topic.clone(), message.clone()).await;
            }
        });
    }

    /// Drop cached decisions — all, or one principal's. Returns how many went.
    pub fn forget_topic_decisions(&self, principal_id: Option<&str>) -> usize {
        self.inner.lock().expect("control plane lock").decisions.forget(principal_id)
    }

    // ── Client actions (WebSocket frames; the SSE message endpoint) ──────

    /// `{action:"subscribe", topic}` — decided by the route, then indexed.
    /// Record and resume (docs/REPLAY.md). The first setting wins; `HttpServer::bind` calls this.
    pub fn set_replay(&self, replay: Arc<crate::replay::Replay>) {
        let _ = self.replay.set(replay);
    }

    /// Replay (docs/REPLAY.md), when set.
    pub fn replay(&self) -> Option<&Arc<crate::replay::Replay>> {
        self.replay.get()
    }

    /// Record `message` (with its topic) for replay when the policy says so.
    fn record(&self, topic: &str, message: gatecast_core::json::Map) -> gatecast_core::json::Map {
        // Every topic message passes here: nothing published may carry gatecast's own field.
        let message = gatecast_core::frames::content_message(message);
        match self.replay.get() {
            Some(replay) => replay.record(topic, message),
            None => message,
        }
    }

    pub async fn subscribe_action(&self, id: &str, topic: &str, reference: Option<&str>) -> String {
        self.subscribe_action_since(id, topic, reference, None).await
    }

    /// `{action:"subscribe", topic, since?}` — with `since`, the messages
    /// recorded after it are sent first, then the reply says how many, or that
    /// it could not resume exactly (`gap`).
    pub async fn subscribe_action_since(&self, id: &str, topic: &str, reference: Option<&str>, since: Option<&str>) -> String {
        let since = since.map(|s| Value::String(s.to_string()));
        self.subscribe_action_resume(id, topic, reference, since.as_ref()).await
    }

    /// `{action:"subscribe", topic, since?}` with `since` as the frame carries
    /// it: an id (one topic), or `{ topics, at }` (a pattern, docs/REPLAY.md).
    /// A pattern on a replaying route is answered with `at`, this server's
    /// clock as live delivery begins. ⇄ TypeScript `handleSubscribe`.
    pub async fn subscribe_action_resume(&self, id: &str, topic: &str, reference: Option<&str>, since: Option<&Value>) -> String {
        let mut span = action_span("proxy.pubsub.subscribe", id, topic);
        if !self.exists(id) {
            return not_found(topic, reference);
        }
        // `limits.subscriptionsPerConnection` (docs/LIMITS.md §3): a topic
        // already held does not count again.
        let full = {
            let inner = self.inner.lock().expect("control plane lock");
            let cap = inner.meta.get(id).and_then(|m| m.subscription_cap);
            cap.is_some_and(|cap| inner.registry.subscriptions_of(id).len() as u32 >= cap && !inner.registry.is_subscribed_to(id, topic))
        };
        {
            if full {
                crate::telemetry::record_refusal(crate::telemetry::Refusal::SubscriptionCap);
                return reply_envelope(topic, "error", reference, Some(Value::String("TooManySubscriptions".into())));
            }
        }
        if let Some(refused) = self.limited(id, gatecast_core::rate_limit::Counted::Subscribes, topic, reference).await {
            return refused;
        }
        let decision = self.decide(id, "subscribe", topic, None).await;
        authorized(&mut span, decision.allowed());
        if !decision.allowed() {
            gatecast_core::dp_debug!("[pubsub] subscribe {} connectionId={id} topic={topic}", denial(&decision));
            return refusal_reply(topic, reference, &decision);
        }
        let route = self.inner.lock().expect("control plane lock").registry.get(id).map(|c| c.route.clone()).unwrap_or_default();
        let replay = self.replay.get().filter(|r| r.resumes(&route)).cloned();
        let pattern = gatecast_core::replay::is_topic_pattern(topic);
        let at = (replay.is_some() && pattern).then(now_millis);
        // A resume: an id (one topic), or `{ topics, at }` (a pattern). One
        // that cannot be read — or a shape for the other kind of topic — is a gap.
        let since = since.filter(|s| match s {
            Value::String(s) => !s.is_empty(),
            Value::Object(_) => true,
            _ => false,
        });
        // Live messages wait while what goes before them is prepared (an exact
        // topic's resume, or its state and the replay after it): queued from
        // the moment of subscribing, sent after it, without what it already
        // carries.
        let state_rule = self.leadership.get().and_then(|l| l.rule_for(topic)).is_some_and(|r| r.state.is_some());
        let held = !pattern
            && (since.is_some() || state_rule)
            && self.hold_live(
                id,
                topic,
                self.replay.get().and_then(|r| r.max_messages(topic)).unwrap_or(gatecast_core::leadership::DEFAULT_HOLD_MAX),
            );
        let mut guard = HoldGuard { plane: self, id, topic, armed: held };
        let mut covered: Vec<String> = match since {
            Some(Value::String(s)) => vec![s.clone()],
            _ => Vec::new(),
        };
        if !self.subscribe(id, topic) {
            return not_found(topic, reference);
        }
        self.notify_subscription(id, topic, true);
        let i = crate::telemetry::instruments();
        i.pubsub_actions.add(1, &[opentelemetry::KeyValue::new("action", "subscribe")]);
        i.subscriptions_active.add(1, &[]);
        let t = topic.to_string();
        self.spawn_server_hook(id, move |hooks, info| async move { hooks.on_client_subscribe(&t, &info).await });
        let directed = self.pubsub.get().is_some_and(|a| a.transport.directed());
        let mut frames: Vec<String> = Vec::new();
        let mut resume_gap = false;
        let mut resumed = match since {
            None => None,
            Some(since) => {
                let answer = match (replay.as_ref(), since) {
                    (None, _) => None,
                    (Some(replay), Value::String(since)) if !pattern => self.replay_since(replay, topic, since, directed).await,
                    (Some(replay), since) if pattern => match gatecast_core::replay::pattern_since(since) {
                        Some((topics, at)) => replay.pattern_since(topic, &topics, at, directed).await,
                        None => None,
                    },
                    _ => None,
                };
                let mut data = gatecast_core::json::Map::new();
                match answer {
                    Some(answer) => {
                        data.insert("replayed".into(), Value::Number(answer.len().to_string()));
                        frames = answer;
                    }
                    None => {
                        data.insert("replayed".into(), Value::Number("0".into()));
                        data.insert("gap".into(), Value::Bool(true));
                        resume_gap = true;
                    }
                }
                Some(data)
            }
        };
        // Topic leadership (docs/LEADERSHIP.md): an exact topic a rule leads.
        // Eligibility is the publish decision now; revocation ends it.
        // `state_sent`: the state this joiner was sent (`Some(None)`: `null`).
        let mut state_sent: Option<Option<gatecast_core::leadership::TopicState>> = None;
        let mut state_configured = false;
        let leader = match self.leadership.get().cloned() {
            Some(leadership) => match leadership.rule_for(topic).cloned() {
                Some(rule) => {
                    let eligible = crate::leadership::eligible_without_decision(&rule) || self.decide(id, "publish", topic, None).await.allowed();
                    let leader = leadership.join(id, self.principal_of(id), topic, eligible).await;
                    // The topic's state, for a joiner with no resume or one
                    // that was a gap: the state, then the replay after what it
                    // covers — or `null`, and the subscriber waits for the
                    // next state the leader sets.
                    state_configured = rule.state.is_some();
                    if rule.state.is_some() && (since.is_none() || resume_gap) {
                        let state = leadership.state_for(topic, Some(id)).await;
                        let after_covers = match (&state, replay.as_ref()) {
                            (Some(state), Some(replay)) => replay.since(topic, &state.covers, directed).await,
                            _ => None,
                        };
                        let joined = gatecast_core::leadership::join_with_state(topic, state.as_ref(), since.is_some(), after_covers);
                        frames = joined.frames;
                        resumed = joined.resumed;
                        if let Some(state) = &state {
                            covered.push(state.covers.clone());
                        }
                        state_sent = Some(state);
                    }
                    Some(leader)
                }
                None => None,
            },
            None => None,
        };
        // Sent before the reply, as TypeScript does; then the live messages
        // that waited, without what was just sent. Too many to keep, and the
        // joiner is told of a gap.
        guard.armed = false;
        if self.send_and_release(id, topic, frames, covered, held) {
            let replayed = resumed.as_ref().and_then(|r| r.get("replayed").cloned()).unwrap_or(Value::Number("0".into()));
            let mut data = gatecast_core::json::Map::new();
            data.insert("replayed".into(), replayed);
            data.insert("gap".into(), Value::Bool(true));
            resumed = Some(data);
        }
        // On a topic with state: sent `state: null`, or any reply that says
        // `gap: true` (`covers` trimmed from replay, the hold overflowed, an
        // exact resume's hold among them): what it has is incomplete, so it
        // waits for the next state the leader sets, and the leader is asked.
        let reply_gap = matches!(resumed.as_ref().and_then(|r| r.get("gap")), Some(Value::Bool(true)));
        if gatecast_core::leadership::join_waits(state_configured, state_sent.as_ref().map(Option::as_ref), reply_gap) {
            if let Some(leadership) = self.leadership.get().cloned() {
                leadership.await_state(id, topic);
            }
        }
        // Presence (docs/PRESENCE.md): an exact subscriber of a topic with
        // presence is a member, sent the list now and the changes after it.
        if let Some(presence) = self.presence.get().cloned() {
            if presence.rule_for(topic).is_some() {
                presence.join(id, self.principal_of(id), topic);
            }
        }
        if let Some(at) = at {
            resumed.get_or_insert_with(gatecast_core::json::Map::new).insert("at".into(), Value::Number(at.to_string()));
        }
        gatecast_core::dp_debug!("[pubsub] subscribe connectionId={id} topic={topic}");
        match leader {
            None => reply_envelope(topic, "subscribed", reference, resumed.map(Value::Object)),
            Some(leader) => {
                let reply = reply_envelope(topic, "subscribed", reference, resumed.map(Value::Object));
                let Some(Value::Object(mut fields)) = gatecast_core::json::parse(&reply) else { return reply };
                fields.insert("leader".into(), leader);
                Value::Object(fields).to_string()
            }
        }
    }

    /// Start holding `topic`'s live messages for connection `id` (at most
    /// `max`), while what a joiner is sent before them is prepared. False when
    /// they already are (another subscribe of it is preparing). ⇄ TypeScript
    /// `holdLive`.
    fn hold_live(&self, id: &str, topic: &str, max: usize) -> bool {
        let mut inner = self.inner.lock().expect("control plane lock");
        let topics = inner.holds.entry(id.to_string()).or_default();
        if topics.contains_key(topic) {
            return false;
        }
        topics.insert(topic.to_string(), Hold { queue: Vec::new(), max: max.max(1), overflowed: false });
        true
    }

    /// Send `frames`, then stop holding: what was queued, in order, without
    /// what `covered` (ids already sent or included) and the frames show the
    /// joiner has — all under one lock, so no live message overtakes them.
    /// Whether the queue overflowed (a gap). ⇄ TypeScript `releaseLive`.
    fn send_and_release(&self, id: &str, topic: &str, frames: Vec<String>, mut covered: Vec<String>, held: bool) -> bool {
        covered.extend(gatecast_core::leadership::frame_ids(&frames));
        let mut inner = self.inner.lock().expect("control plane lock");
        let hold = if held { inner.drop_hold(id, topic) } else { None };
        let Some(tx) = inner.senders.get(id) else { return false };
        for frame in frames {
            let _ = tx.send(Bytes::from(frame));
        }
        let Some(hold) = hold else { return false };
        let ids: Vec<Option<&str>> = hold.queue.iter().map(|(id, _)| id.as_deref()).collect();
        for i in gatecast_core::leadership::held_to_release(&ids, &covered) {
            let _ = tx.send(hold.queue[i].1.clone());
        }
        hold.overflowed
    }

    /// `{action:"unsubscribe", topic}` — decided too, as in TypeScript.
    pub async fn unsubscribe_action(&self, id: &str, topic: &str, reference: Option<&str>) -> String {
        let mut span = action_span("proxy.pubsub.unsubscribe", id, topic);
        if !self.exists(id) {
            return not_found(topic, reference);
        }
        let decision = self.decide(id, "unsubscribe", topic, None).await;
        authorized(&mut span, decision.allowed());
        if !decision.allowed() {
            gatecast_core::dp_debug!("[pubsub] unsubscribe {} connectionId={id} topic={topic}", denial(&decision));
            return refusal_reply(topic, reference, &decision);
        }
        self.unsubscribe(id, topic);
        self.notify_subscription(id, topic, false);
        // …and gives up its place in the topic's leadership, and its presence.
        if let Some(leadership) = self.leadership.get().cloned() {
            leadership.leave(id, topic, false).await;
        }
        if let Some(presence) = self.presence.get() {
            presence.leave(id, topic);
        }
        let i = crate::telemetry::instruments();
        i.pubsub_actions.add(1, &[opentelemetry::KeyValue::new("action", "unsubscribe")]);
        i.subscriptions_active.add(-1, &[]);
        gatecast_core::dp_debug!("[pubsub] unsubscribe connectionId={id} topic={topic}");
        let t = topic.to_string();
        self.spawn_server_hook(id, move |hooks, info| async move { hooks.on_client_unsubscribe(&t, &info).await });
        reply_envelope(topic, "unsubscribed", reference, None)
    }

    /// A client publish: decided by the route, stamped with the VERIFIED sender
    /// (`rules::stamp_publish`), fanned out to every other subscriber.
    pub async fn publish_action(
        &self,
        id: &str,
        topic: &str,
        reference: Option<&str>,
        message: &gatecast_core::json::Map,
    ) -> String {
        let mut span = action_span("proxy.pubsub.publish", id, topic);
        if !self.exists(id) {
            gatecast_core::dp_debug!("[pubsub] publish rejected — unknown connection id={id} topic={topic}");
            return not_found(topic, reference);
        }
        if let Some(refused) = self.limited(id, gatecast_core::rate_limit::Counted::Publishes, topic, reference).await {
            return refused;
        }
        let raw = Value::Object(message.clone()).to_string();
        let decision = self.decide(id, "publish", topic, Some(&raw)).await;
        authorized(&mut span, decision.allowed());
        if !decision.allowed() {
            gatecast_core::dp_debug!("[pubsub] publish {} id={id} topic={topic}", denial(&decision));
            return refusal_reply(topic, reference, &decision);
        }
        let (delivered, found, stamped_value) = {
            let mut inner = self.inner.lock().expect("control plane lock");
            let principal = inner.meta.get(id).and_then(|m| m.principal.as_ref().map(|p| p.id.clone()));
            // `echo: true`: the publisher's own connection gets a copy too (a
            // connection several tabs share); stripped from what is delivered.
            let mut published = message.clone();
            let echo = matches!(published.shift_remove("echo"), Some(Value::Bool(true)));
            // A client cannot choose a message's replay id.
            published.shift_remove("id");
            // The whole frame is the message, as TypeScript's `{...parsed, topic, sender}`,
            // recorded for replay (an id appended) before it is sent anywhere.
            // Its message id (`mid`) is kept only when it names this connection
            // (`stamp_mid`): nobody publishes under another connection's ids.
            let stamped = gatecast_core::frames::stamp_mid(rules::stamp_publish(&published, topic, principal.as_deref()), id);
            let stamped_value = Value::Object(self.record(topic, stamped));
            let stamped = Bytes::from(stamped_value.to_string());
            // Delivered without the publisher's `_ref` (`content_message`): only its
            // own echo carries it, for the publishing tab to know its own.
            let echoed = match (&stamped_value, echo) {
                (Value::Object(m), true) => Bytes::from(Value::Object(gatecast_core::frames::echo_copy(m.clone(), reference)).to_string()),
                _ => stamped.clone(),
            };
            let mut delivered = 0usize;
            let recipients = recipients_timed(&inner.registry, topic, (!echo).then_some(id));
            let found = recipients.len();
            for recipient in recipients {
                let bytes = if recipient == id { &echoed } else { &stamped };
                if inner.send_live(&recipient, topic, message_id(&stamped_value), bytes) {
                    delivered += 1;
                }
            }
            (delivered, found, stamped_value)
        };
        crate::telemetry::instruments().pubsub_actions.add(1, &[opentelemetry::KeyValue::new("action", "publish")]);
        record_fanout(delivered);
        {
            use opentelemetry::trace::Span;
            span.set_attribute(opentelemetry::KeyValue::new("pubsub.recipients", delivered as i64));
        }
        gatecast_core::dp_debug!("[pubsub] publish id={id} topic={topic} recipients={found}");
        let raw_message = message.clone();
        self.spawn_server_hook(id, move |hooks, info| async move { hooks.on_client_publish(&raw_message, &info).await });
        // The replay id, when replay recorded one: a leader can name its own
        // last publish as its state's `covers` (docs/LEADERSHIP.md).
        let recorded = match &stamped_value {
            Value::Object(m) => m.get("id").filter(|id| matches!(id, Value::String(_))).cloned(),
            _ => None,
        };
        self.dispatch_topic(topic, &stamped_value);
        self.forward_content(topic, stamped_value);
        let mut data = gatecast_core::json::Map::new();
        data.insert("recipients".to_string(), Value::Number(delivered.to_string()));
        if let Some(id) = recorded {
            data.insert("id".to_string(), id);
        }
        reply_envelope(topic, "published", reference, Some(Value::Object(data)))
    }

    /// `{ action: "state", topic, dataBase64, covers, term }` — the leader
    /// sets its topic's state (docs/LEADERSHIP.md). `None` when the topic has
    /// no state: then it is an ordinary publish, as before. Answers
    /// `{ topic, action: "state", _ref, ok: true }` or `{ topic, action:
    /// "error", _ref, error: "not_leader" (with `leader`) | "too_large" |
    /// "invalid" }`. ⇄ TypeScript `handleSetState`.
    pub async fn state_action(&self, id: &str, topic: &str, reference: Option<&str>, message: &gatecast_core::json::Map) -> Option<String> {
        let leadership = self.leadership.get().cloned()?;
        leadership.rule_for(topic)?.state?;
        if !self.exists(id) {
            return Some(not_found(topic, reference));
        }
        let term = match message.get("term") {
            Some(Value::Number(n)) => n.parse::<f64>().ok().filter(|t| t.fract() == 0.0 && *t >= 0.0 && *t <= 9_007_199_254_740_991.0),
            _ => None,
        };
        let (Some(Value::String(data)), Some(Value::String(covers)), Some(term)) = (message.get("dataBase64"), message.get("covers"), term) else {
            return Some(state_reply(topic, reference, id, &crate::leadership::SetStateResult::Invalid));
        };
        let Some(bytes) = gatecast_core::base64::decode(data) else {
            return Some(state_reply(topic, reference, id, &crate::leadership::SetStateResult::Invalid));
        };
        let result = leadership.set_state(id, topic, term as u64, covers, data, bytes.len()).await;
        Some(state_reply(topic, reference, id, &result))
    }

    /// The leader-held state of `topic` (docs/LEADERSHIP.md), or `None`.
    /// ⇄ TypeScript `gateway.topicState`.
    pub async fn topic_state(&self, topic: &str) -> Option<crate::leadership::TopicStateValue> {
        let leadership = self.leadership.get()?.clone();
        leadership.topic_state(topic).await
    }

    /// The binary state upload (a message POST): set as `state_action` would,
    /// answered with the HTTP status for it. ⇄ TypeScript `handleStateUpload`.
    pub async fn state_upload(&self, id: &str, topic: &str, term: u64, covers: &str, body: &[u8]) -> (u16, String) {
        let Some(leadership) = self.leadership.get().cloned() else {
            return (400, state_reply(topic, None, id, &crate::leadership::SetStateResult::Invalid));
        };
        let data = gatecast_core::base64::encode(body);
        let result = leadership.set_state(id, topic, term, covers, &data, body.len()).await;
        let status = match result {
            crate::leadership::SetStateResult::Ok { .. } => 200,
            crate::leadership::SetStateResult::NotLeader { .. } => 409,
            crate::leadership::SetStateResult::TooLarge => 413,
            crate::leadership::SetStateResult::Invalid => 400,
        };
        (status, state_reply(topic, None, id, &result))
    }

    /// `{action:"auth", token}` — re-present a credential on a live connection.
    ///
    /// Verified against the route's own auth selector (`Authorization: Bearer
    /// <token>`). Refused when there is nothing to verify against, the token
    /// does not verify, or it names a DIFFERENT subject than the connection
    /// still holds (`rules::reauth_allowed`). On success the principal is
    /// replaced and expiry re-armed.
    pub async fn reauthenticate(self: &Arc<Self>, id: &str, token: Option<&Value>, reference: Option<&str>) -> String {
        let forbidden = || reply_envelope("", "error", reference, Some(Value::String("Forbidden".into())));
        let selector = {
            let inner = self.inner.lock().expect("control plane lock");
            match inner.meta.get(id) {
                None => return reply_envelope("", "error", reference, Some(Value::String("Connection not found".into()))),
                Some(meta) => meta.selector.clone(),
            }
        };
        let Some(authenticator) = self.authenticator.get() else {
            return reply_envelope("", "error", reference, Some(Value::String("Unsupported".into())));
        };
        let token = match token {
            Some(Value::String(t)) if !t.is_empty() => t.clone(),
            _ => return forbidden(),
        };
        let refused = || {
            gatecast_core::dp_debug!("[pubsub] re-authentication refused connectionId={id}");
            forbidden()
        };
        let Some(selector) = selector.filter(|s| !s.is_unauthenticated()) else { return refused() };
        let headers = vec![("authorization".to_string(), format!("Bearer {token}"))];
        let outcome = crate::auth::authenticate(
            &selector,
            authenticator.settings.as_ref(),
            &authenticator.jwks,
            "/",
            &headers,
            crate::auth::now_secs(),
        )
        .await;
        let crate::auth::Outcome::Authenticated(verified) = outcome else { return refused() };
        let principal = *verified;
        {
            let mut inner = self.inner.lock().expect("control plane lock");
            let current = inner.meta.get(id).and_then(|m| m.principal.as_ref().map(|p| p.id.clone()));
            if !rules::reauth_allowed(current.as_deref(), &principal.id) {
                gatecast_core::dp_debug!("[pubsub] re-authentication as a DIFFERENT principal refused connectionId={id}");
                return forbidden();
            }
            inner.registry.set_principal(id, Some(principal.id.clone()));
            match inner.meta.get_mut(id) {
                Some(meta) => meta.principal = Some(principal.clone()),
                None => return reply_envelope("", "error", reference, Some(Value::String("Connection not found".into()))),
            }
        }
        self.arm_expiry(id);
        gatecast_core::dp_debug!("[pubsub] re-authenticated connectionId={id}");
        let expires_at = self.inner.lock().expect("control plane lock").meta.get(id).and_then(|m| m.expires_at_ms);
        let mut data = gatecast_core::json::Map::new();
        data.insert("id".to_string(), Value::String(principal.id));
        if let Some(at) = expires_at {
            data.insert("expiresAt".to_string(), Value::Number(at.to_string()));
        }
        reply_envelope("", "authenticated", reference, Some(Value::Object(data)))
    }

    /// Re-arm the downgrade at the principal's `exp` (`rules::expires_at_ms`).
    ///
    /// At `exp` the principal is DROPPED — existing subscriptions keep flowing
    /// (revocation is a separate act), but later decisions are made as
    /// anonymous until the client refreshes — and the client is told.
    fn arm_expiry(self: &Arc<Self>, id: &str) {
        let (generation, expires_at) = {
            let mut inner = self.inner.lock().expect("control plane lock");
            let Some(meta) = inner.meta.get_mut(id) else { return };
            meta.expiry_generation += 1;
            meta.expires_at_ms = meta.principal.as_ref().and_then(|p| rules::expires_at_ms(&p.claims));
            (meta.expiry_generation, meta.expires_at_ms)
        };
        let Some(expires_at) = expires_at else { return };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let plane = Arc::downgrade(self);
        let id = id.to_string();
        runtime.spawn(async move {
            let wait = expires_at.saturating_sub(now_ms());
            tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
            let Some(plane) = plane.upgrade() else { return };
            plane.expire(&id, generation);
        });
    }

    fn expire(&self, id: &str, generation: u64) {
        let mut inner = self.inner.lock().expect("control plane lock");
        let current = inner.meta.get(id).map(|m| m.expiry_generation);
        if current != Some(generation) {
            return; // refreshed, or closed, since this was armed
        }
        if let Some(meta) = inner.meta.get_mut(id) {
            meta.principal = None;
            meta.expires_at_ms = None;
            crate::telemetry::instruments()
                .principal_expirations
                .add(1, &[opentelemetry::KeyValue::new("transport", meta.transport.as_str())]);
            gatecast_core::dp_debug!("[connections] principal expired connectionId={id}");
        }
        inner.registry.set_principal(id, None);
        if let Some(tx) = inner.senders.get(id) {
            let _ = tx.send(Bytes::from(gatecast_core::frames::expired_frame()));
        }
    }

    /// Remove live subscriptions NOW and tell the clients — a revocation
    /// event's hook. Narrowed to one principal and/or one connection; matches by
    /// `rules::revokes_subscription`. Each removal pushes
    /// `{"topic": <pattern>, "action": "revoked"}`; meshes the connection no
    /// longer reads are left (peers get `bye` with reason `revoked`); the
    /// principal's cached decisions are dropped. Returns how many went.
    pub fn revoke(&self, patterns: &[String], principal_id: Option<&str>, connection_id: Option<&str>) -> usize {
        let mut inner = self.inner.lock().expect("control plane lock");
        let mut removed = 0;
        // ⚠ The transport is told too. A directed transport (elasticsearch)
        // otherwise keeps the revoked subscription in its registry, and
        // publishes on OTHER pods keep reaching this connection through its
        // callback — revocation would hold on one pod only.
        let mut dropped: Vec<(String, crate::pubsub::SubscriberRef)> = Vec::new();
        let mut revoked: Vec<(String, String)> = Vec::new();
        let mut byes = Vec::new();
        for id in inner.registry.ids() {
            if connection_id.is_some_and(|c| c != id) {
                continue;
            }
            let holder = inner.meta.get(&id).and_then(|m| m.principal.as_ref().map(|p| p.id.clone()));
            if principal_id.is_some() && holder.as_deref() != principal_id {
                continue;
            }
            let mut revoked_here = false;
            for pattern in inner.registry.subscriptions_of(&id) {
                if !rules::revokes_subscription(patterns, &pattern) {
                    continue;
                }
                gatecast_core::dp_debug!("[topics] removeSubscription connectionId={id} pattern={pattern}");
                inner.registry.unsubscribe(&id, &pattern);
                if let Some(tx) = inner.senders.get(&id) {
                    let _ = tx.send(Bytes::from(gatecast_core::frames::revoked_frame(&pattern)));
                }
                if let Some(subscriber) = self.subscriber_ref(&inner, &id) {
                    dropped.push((pattern.clone(), subscriber));
                }
                revoked.push((id.clone(), pattern.clone()));
                removed += 1;
                crate::telemetry::instruments().subscriptions_active.add(-1, &[]);
                revoked_here = true;
            }
            if revoked_here {
                for stale in inner.registry.stale_meshes(&id) {
                    byes.extend(leave_and_announce(&mut inner, &id, &stale, "revoked").map(|bye| (stale, bye)));
                }
            }
        }
        if let Some(principal) = principal_id {
            inner.decisions.forget(Some(principal));
        }
        drop(inner);
        if let Some(leadership) = self.leadership.get() {
            for (id, pattern) in &revoked {
                leadership.revoked(id, std::slice::from_ref(pattern));
            }
        }
        if let Some(presence) = self.presence.get() {
            for (id, pattern) in &revoked {
                presence.revoked(id, std::slice::from_ref(pattern));
            }
        }
        for (topic, bye) in byes {
            self.forward(&topic, bye);
        }
        for (topic, subscriber) in dropped {
            self.spawn_transport(move |a| async move { a.transport.on_unsubscribe(&topic, &subscriber, &a.ctx).await });
        }
        removed
    }

    pub(crate) fn exists(&self, id: &str) -> bool {
        self.inner.lock().expect("control plane lock").meta.contains_key(id)
    }

    // ── Peer mesh ────────────────────────────────────────────────────────

    /// A client's `{ action: "signal", topic, to?, data }` — see gatecast_core::peer_mesh.
    ///
    /// Gates as in the TypeScript `handleSignal`: the mesh is enabled; the
    /// connection exists; the signal is well-formed; the connection is
    /// subscribed. A `hello` is decided as a PUBLISH: allowed → writer,
    /// denied → read-only member, unavailable → refused. Every other signal
    /// needs membership, and `relay` a writer. `from`, `sender` and `writer`
    /// are stamped from the registry — the frame's own values are discarded.
    pub async fn signal(&self, id: &str, topic: &str, to: Option<&Value>, data: Option<&Value>) -> SignalOutcome {
        let Some(mesh) = &self.peer_mesh else { return SignalOutcome::Refused("Unsupported", None) };
        if !self.exists(id) {
            return SignalOutcome::Refused("Connection not found", None);
        }
        let signal_type = data.and_then(Value::as_object).and_then(|d| match d.get("type") {
            Some(Value::String(t)) => Some(t.clone()),
            _ => None,
        });
        let to_string = match to {
            None => Ok(None),
            Some(Value::String(t)) => Ok(Some(t.clone())),
            Some(_) => Err(()),
        };
        let data_bytes = data.map(|d| d.to_string().len()).unwrap_or(0);
        if data.is_none()
            || !gatecast_core::peer_mesh::validate_signal(topic, signal_type.as_deref(), to_string.is_ok(), data_bytes, mesh.max_signal_bytes)
        {
            return SignalOutcome::Refused("Invalid signal", None);
        }
        let signal_type = signal_type.unwrap_or_default();
        let to = to_string.unwrap_or(None);
        if !self.inner.lock().expect("control plane lock").registry.is_subscribed_to(id, topic) {
            return SignalOutcome::Refused("Forbidden", None);
        }

        if signal_type == "bye" {
            let bye = {
                let mut inner = self.inner.lock().expect("control plane lock");
                leave_and_announce(&mut inner, id, topic, "left")
            };
            if let Some(bye) = bye {
                self.forward(topic, bye);
            }
            return SignalOutcome::Left;
        }
        let joined = signal_type == "hello";
        if joined {
            let raw = Value::Object({
                let mut f = gatecast_core::json::Map::new();
                f.insert("topic".to_string(), Value::String(topic.to_string()));
                f.insert("action".to_string(), Value::String("signal".into()));
                if let Some(d) = data {
                    f.insert("data".to_string(), d.clone());
                }
                f
            })
            .to_string();
            let decision = self.decide(id, "publish", topic, Some(&raw)).await;
            let outcome = gatecast_core::peer_mesh::join_outcome(decision.allowed(), decision.unavailable());
            if outcome == gatecast_core::peer_mesh::JoinOutcome::Refused {
                return SignalOutcome::Refused("Unavailable", decision.retry_after_ms());
            }
            let writer = outcome == gatecast_core::peer_mesh::JoinOutcome::Writer;
            gatecast_core::dp_debug!("[peer] join as {} connectionId={id} topic={topic}", if writer { "writer" } else { "reader" });
            let mut inner = self.inner.lock().expect("control plane lock");
            inner.registry.join_mesh(id, topic, writer);
        }
        let (writer, recipients, value) = {
            let inner = self.inner.lock().expect("control plane lock");
            let Some(writer) = inner.registry.mesh_writer(id, topic) else {
                return SignalOutcome::Refused("Forbidden", None);
            };
            if !gatecast_core::peer_mesh::may_send(&signal_type, writer) {
                return SignalOutcome::Refused("Forbidden", None);
            }
            // The candidate policy, enforced here too: a client that ignores it
            // cannot hand its peers an address the policy keeps back.
            if !gatecast_core::peer_mesh::signal_within_candidates(mesh.policy(), &signal_type, data) {
                return SignalOutcome::Refused("Forbidden", None);
            }
            let principal = inner.meta.get(id).and_then(|m| m.principal.as_ref().map(|p| p.id.clone()));
            let value = signal_value(topic, id, principal.as_deref(), Some(writer), to.as_deref(), data.cloned().unwrap_or(Value::Null));
            let message = Bytes::from(value.to_string());
            (writer, deliver_signal(&inner, topic, id, to.as_deref(), &message), value)
        };
        crate::telemetry::instruments().peer_signals.add(1, &[opentelemetry::KeyValue::new("type", signal_type.clone())]);
        // Members on other pods, through the transport (TypeScript's `emitSignal`).
        self.forward(topic, value);
        if joined {
            SignalOutcome::Joined { connection_id: id.to_string(), writer, recipients }
        } else {
            SignalOutcome::Sent { recipients }
        }
    }

    // ── Endpoints ────────────────────────────────────────────────────────

    /// The signed URL a backend pushes to. Built here so the signature and the
    /// registry cannot drift apart.
    pub fn callback_url(&self, base_url: &str, id: &str) -> String {
        let prefixes = self.prefixes.read().unwrap_or_else(|e| e.into_inner());
        match self.routed_tag() {
            // Pod-addressed (docs/CLUSTER.md): any instance forwards it here.
            Some(tag) => format!(
                "{}{}/i/{tag}/callback/{id}/{}",
                base_url.trim_end_matches('/'),
                prefixes.0,
                self.key.sign(id)
            ),
            None => gatecast_core::messaging::callback_url(base_url, &prefixes.0, id, &self.key),
        }
    }

    /// The callback URL in its pod-addressed form, for instance `tag`.
    pub fn routed_callback_url(&self, base_url: &str, id: &str, tag: &str) -> String {
        let prefixes = self.prefixes.read().unwrap_or_else(|e| e.into_inner());
        format!("{}{}/i/{tag}/callback/{id}/{}", base_url.trim_end_matches('/'), prefixes.0, self.key.sign(id))
    }

    /// The callback URL in its plain form, whatever the cluster says.
    pub fn plain_callback_url(&self, base_url: &str, id: &str) -> String {
        let prefixes = self.prefixes.read().unwrap_or_else(|e| e.into_inner());
        gatecast_core::messaging::callback_url(base_url, &prefixes.0, id, &self.key)
    }

    /// Where the connection's client POSTs its messages. Pod-addressed, as
    /// the callback URL, when the cluster can route to this instance
    /// (docs/CLUSTER.md): any instance forwards it here.
    pub fn message_url(&self, base_url: &str, id: &str) -> String {
        let prefixes = self.prefixes.read().unwrap_or_else(|e| e.into_inner());
        match self.routed_tag() {
            Some(tag) => format!("{}{}/i/{tag}/message/{id}", base_url.trim_end_matches('/'), prefixes.1),
            None => format!("{}{}/message/{}", base_url.trim_end_matches('/'), prefixes.1, id),
        }
    }

    /// The connection was handed its message URL: frames kept by reference
    /// are fetched there (docs/BY-REFERENCE.md).
    pub fn set_message_url(&self, id: &str, url: &str) {
        if let Some(meta) = self.inner.lock().expect("control plane lock").meta.get_mut(id) {
            meta.message_url = Some(url.to_string());
        }
    }

    /// A frame on its way to connection `id`, as it goes out: larger than the
    /// route's `messaging.byReference.minBytes`, it is kept and a `byRef`
    /// frame goes in its place. ⇄ TypeScript `byReferencePush`.
    pub fn egress(self: &Arc<Self>, id: &str, frame: Bytes) -> Bytes {
        use gatecast_core::by_reference::{by_ref_frame, by_ref_url, by_ref_wanted, frame_topic, new_ref_id, RefStore};
        let mut inner = self.inner.lock().expect("control plane lock");
        let Some(meta) = inner.meta.get(id) else { return frame };
        let bytes = frame.len() as u64;
        if !by_ref_wanted(bytes, meta.by_reference.as_ref()) {
            return frame;
        }
        let (Some(rule), Some(message_url)) = (meta.by_reference, meta.message_url.clone()) else { return frame };
        let ref_id = new_ref_id();
        let topic = frame_topic(&frame);
        let refs = inner.refs.entry(id.to_string()).or_insert_with(|| Refs { store: RefStore::new(rule.max_held_bytes, rule.ttl_ms), sweeping: false });
        let dropped = refs.store.put(&ref_id, frame, bytes, now_ms());
        if !dropped.is_empty() {
            gatecast_core::dp_debug!("[byref] connectionId={id} dropped {} kept frame(s)", dropped.len());
        }
        if !refs.sweeping {
            refs.sweeping = true;
            drop(inner);
            self.sweep_refs(id);
        }
        Bytes::from(by_ref_frame(&by_ref_url(&message_url, &ref_id), bytes, topic.as_deref()))
    }

    /// Drop connection `id`'s expired kept frames when they expire, while it keeps any.
    fn sweep_refs(self: &Arc<Self>, id: &str) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let (weak, id) = (Arc::downgrade(self), id.to_string());
        runtime.spawn(async move {
            loop {
                let next = {
                    let Some(plane) = weak.upgrade() else { return };
                    let mut inner = plane.inner.lock().expect("control plane lock");
                    let Some(refs) = inner.refs.get_mut(&id) else { return };
                    refs.store.expire(now_ms());
                    match refs.store.next_expiry() {
                        Some(next) => next,
                        None => {
                            refs.sweeping = false;
                            return;
                        }
                    }
                };
                tokio::time::sleep(std::time::Duration::from_millis(next.saturating_sub(now_ms()) + 1)).await;
            }
        });
    }

    /// The frame kept for connection `id` as `ref_id`, once: `None` when
    /// unknown, used, expired or another connection's. ⇄ TypeScript `takeRef`.
    pub fn take_ref(&self, id: &str, ref_id: &str) -> Option<Bytes> {
        let mut inner = self.inner.lock().expect("control plane lock");
        inner.refs.get_mut(id)?.store.take(ref_id, now_ms())
    }

    /// For tests: the bytes kept for connection `id`.
    pub fn held_ref_bytes(&self, id: &str) -> u64 {
        self.inner.lock().expect("control plane lock").refs.get(id).map_or(0, |r| r.store.held_bytes())
    }

    /// The prefixes of the surfaces hosting `callback` and `message`, so the
    /// URLs a connection is handed name the surface that serves them.
    pub fn set_publish_path(&self, path: &str) {
        *self.publish_path.write().unwrap_or_else(|e| e.into_inner()) = path.to_string();
    }

    pub fn publish_path(&self) -> String {
        self.publish_path.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn set_prefixes(&self, callback: &str, message: &str) {
        *self.prefixes.write().unwrap_or_else(|e| e.into_inner()) = (callback.to_string(), message.to_string());
    }

    /// Push the handshake event to a connection we just opened.
    ///
    /// Separate from `deliver_callback` because it carries no signature: the
    /// proxy is delivering to a connection it created a moment ago, and routing
    /// it through the authorisation gate would mean signing a token in order to
    /// immediately verify our own signature.
    pub fn deliver_hello(&self, id: &str, body: &[u8]) -> bool {
        self.push(id, body)
    }

    /// Push a message to one connection — a reply to its own frame, or a
    /// server-side notice. False when the connection is gone.
    pub fn push(&self, id: &str, body: &[u8]) -> bool {
        let inner = self.inner.lock().expect("control plane lock");
        match inner.senders.get(id) {
            Some(tx) => tx.send(Bytes::copy_from_slice(body)).is_ok(),
            None => false,
        }
    }

    /// Deliver a callback body to one connection.
    ///
    /// ⚠ Authorisation is `gatecast-core`'s, unchanged: signature first, then
    /// existence. Nothing is written before both pass.
    /// Does `signature` sign `id`? HMAC only — the connection need not exist.
    pub fn verify_callback(&self, id: &str, signature: &str) -> bool {
        self.key.verify(id, signature)
    }

    /// May this callback body be pushed to `id`? Everything may, except a
    /// mesh signal the connection is not eligible for (a member, not its
    /// author, the addressee when addressed) — TypeScript's `undeliverableSignal`.
    pub fn callback_deliverable(&self, id: &str, body: &[u8]) -> bool {
        let Some(signal) = as_signal(body) else { return true };
        let inner = self.inner.lock().expect("control plane lock");
        let member = inner.registry.mesh_writer(id, &signal.topic).is_some();
        gatecast_core::peer_mesh::signal_eligible(id, member, &signal.from, signal.to.as_deref())
    }

    pub fn deliver_callback(&self, id: &str, signature: &str, body: &[u8]) -> Delivery {
        let inner = self.inner.lock().expect("control plane lock");
        match authorize_callback(&inner.registry, &self.key, id, signature) {
            Err(CallbackRefusal::BadSignature) => return Delivery::BadSignature,
            Err(CallbackRefusal::UnknownConnection) => return Delivery::UnknownConnection,
            Ok(()) => {}
        }

        // A directed transport POSTs a topic's messages to each subscriber's
        // callback — peer-mesh signals included, which only members (and only
        // the addressee) may see.
        if let Some(signal) = as_signal(body) {
            let member = inner.registry.mesh_writer(id, &signal.topic).is_some();
            if !gatecast_core::peer_mesh::signal_eligible(id, member, &signal.from, signal.to.as_deref()) {
                return Delivery::Delivered(0);
            }
        }
        // One it may receive is gatecast's own frame (`serve_callback` does the same).
        let signal = std::str::from_utf8(body).ok().and_then(gatecast_core::frames::signal_frame);
        let body = signal.as_deref().map(str::as_bytes).unwrap_or(body);

        match inner.senders.get(id) {
            // A closed receiver means the client hung up between the lookup and
            // the send — ordinary, and reported as a gone connection rather than
            // as a delivery that silently went nowhere.
            Some(tx) => match tx.send(Bytes::copy_from_slice(body)) {
                Ok(()) => Delivery::Delivered(1),
                Err(_) => Delivery::UnknownConnection,
            },
            None => Delivery::UnknownConnection,
        }
    }

    /// A backend's publish (the publish endpoint): fanned out to every
    /// subscriber with the routed `topic` stamped, as TypeScript's
    /// `{...parsed, topic}`. Requires a live connection id or internal
    /// provenance; the body must be a JSON object (400 otherwise).
    /// The publish ENDPOINT — `publish`, plus what TypeScript's
    /// `handlePublishMessage` does per subscriber: the subscriber's route
    /// `on_response` over the message, then `format_for_push` by the
    /// request's content type (a JSON publish arrives as-is; anything else
    /// wrapped). Mesh signals go to eligible members untouched.
    pub async fn publish_endpoint(
        &self,
        topic: &str,
        is_internal: bool,
        body: &[u8],
        request_headers: &http::HeaderMap,
        path: &str,
    ) -> Delivery {
        let (message, value, recipients) = {
            let inner = self.inner.lock().expect("control plane lock");
            if authorize_publish(&inner.registry, "", None, is_internal).is_err() {
                return Delivery::Unattributable;
            }
            if as_signal(body).is_some() {
                drop(inner);
                return self.publish(topic, "", is_internal, body);
            }
            let Some(mut object) =
                std::str::from_utf8(body).ok().and_then(gatecast_core::json::parse).and_then(|v| v.as_object().cloned())
            else {
                return Delivery::InvalidJson;
            };
            object.insert("topic".to_string(), Value::String(topic.to_string()));
            // Recorded for replay before it is sent (an id appended, or kept).
            let value = Value::Object(self.record(topic, object));
            let recipients: Vec<Recipient> = recipients_timed(&inner.registry, topic, None)
                .into_iter()
                .map(|id| {
                    let meta = inner.meta.get(&id);
                    let handler = meta.and_then(|m| m.handler.clone());
                    let backend = meta.and_then(|m| m.backend.clone());
                    (id, handler, backend)
                })
                .collect();
            gatecast_core::dp_debug!("[server] publish fan-out topic={topic} recipients={}", recipients.len());
            (Bytes::from(value.to_string()), value, recipients)
        };
        let headers: Vec<(String, String)> = request_headers
            .iter()
            .map(|(n, v)| (n.as_str().to_string(), String::from_utf8_lossy(v.as_bytes()).into_owned()))
            .collect();
        let mut delivered = 0;
        for (id, handler, backend) in recipients {
            let (_, reply_headers, final_body) = crate::client_message::on_response(
                handler.as_ref(),
                "POST",
                path,
                backend.as_deref().unwrap_or("default"),
                &headers,
                (200, request_headers.clone(), message.clone()),
            )
            .await;
            let content_type = reply_headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok());
            let frame = Bytes::from(gatecast_core::rpc::format_for_push(content_type, &final_body));
            if self.inner.lock().expect("control plane lock").send_live(&id, topic, message_id(&value), &frame) {
                delivered += 1;
            }
        }
        record_fanout(delivered);
        self.dispatch_topic(topic, &value);
        Delivery::Delivered(delivered)
    }

    /// The server's own publish — TypeScript's `attachGateway().publish` and
    /// webhooks: `message` with `topic` appended, recorded for replay, fanned
    /// out to this instance's subscribers and topic handlers, and carried to
    /// other instances by the transport. Returns the message as delivered (its
    /// replay `id`, when recorded). `"ephemeral": true` in `message`: delivered,
    /// never recorded, no id (docs/REPLAY.md).
    pub fn publish_server(&self, topic: &str, mut message: gatecast_core::json::Map) -> gatecast_core::json::Map {
        message.insert("topic".to_string(), Value::String(topic.to_string()));
        let recorded = self.record(topic, message);
        let value = Value::Object(recorded.clone());
        let bytes = Bytes::from(value.to_string());
        let mut delivered = 0;
        let found = {
            let mut inner = self.inner.lock().expect("control plane lock");
            let recipients = recipients_timed(&inner.registry, topic, None);
            let found = recipients.len();
            for id in recipients {
                if inner.send_live(&id, topic, message_id(&value), &bytes) {
                    delivered += 1;
                }
            }
            found
        };
        record_fanout(delivered);
        gatecast_core::dp_debug!("[publish] external fan-out topic={topic} recipients={found}");
        self.dispatch_topic(topic, &value);
        self.forward_content(topic, value);
        recorded
    }

    pub fn publish(&self, topic: &str, sender_id: &str, is_internal: bool, body: &[u8]) -> Delivery {
        let mut inner = self.inner.lock().expect("control plane lock");
        let author = match authorize_publish(&inner.registry, sender_id, None, is_internal) {
            Ok(author) => author,
            Err(PublishRefusal::Unattributable) => return Delivery::Unattributable,
        };

        // A peer-mesh signal (from another pod, through the publish endpoint):
        // members only, never the plain fan-out — its SDP carries IP addresses.
        if let Some(signal) = as_signal(body) {
            let message = Bytes::copy_from_slice(body);
            return Delivery::Delivered(deliver_signal(&inner, topic, &signal.from, signal.to.as_deref(), &message));
        }

        let Some(object) = std::str::from_utf8(body).ok().and_then(gatecast_core::json::parse).and_then(|v| v.as_object().cloned())
        else {
            return Delivery::InvalidJson;
        };
        let mut stamped = object;
        // `echo: true` — the publishing connection wants its own copy (a
        // connection several tabs share; see TypeScript's publish handler).
        // Stripped from what subscribers receive.
        let echo = matches!(stamped.shift_remove("echo"), Some(Value::Bool(true)));
        stamped.insert("topic".to_string(), Value::String(topic.to_string()));
        let stamped_value = Value::Object(self.record(topic, stamped));
        let message = Bytes::from(stamped_value.to_string());

        // The sender is excluded from its own publish unless it asked to echo;
        // an internal caller holds no connection, so it excludes nothing.
        let exclude = match &author {
            gatecast_core::connections::Author::Connection { id, .. } if !echo => Some(id.as_str()),
            _ => None,
        };
        let mut delivered = 0;
        for id in recipients_timed(&inner.registry, topic, exclude) {
            if inner.send_live(&id, topic, message_id(&stamped_value), &message) {
                delivered += 1;
            }
        }
        drop(inner);
        record_fanout(delivered);
        self.dispatch_topic(topic, &stamped_value);
        Delivery::Delivered(delivered)
    }
}

/// TypeScript's `decision.reason ?? 'denied'` — the only reason a Rust
/// decision carries is `unavailable`.
fn denial(decision: &TopicAuthDecision) -> &'static str {
    if decision.unavailable() {
        "unavailable"
    } else {
        "denied"
    }
}

/// The reply to a state set: `{ topic, action: "state", _ref, ok: true }`, or
/// `{ topic, action: "error", _ref, error, leader? }`. ⇄ TypeScript `setStateReply`.
pub(crate) fn state_reply(topic: &str, reference: Option<&str>, recipient: &str, result: &crate::leadership::SetStateResult) -> String {
    use crate::leadership::SetStateResult;
    let mut fields = gatecast_core::json::Map::new();
    fields.insert("topic".to_string(), Value::String(topic.to_string()));
    fields.insert("action".to_string(), Value::String(if matches!(result, SetStateResult::Ok { .. }) { "state" } else { "error" }.into()));
    if let Some(reference) = reference {
        fields.insert("_ref".to_string(), Value::String(reference.to_string()));
    }
    match result {
        SetStateResult::Ok { .. } => {
            fields.insert("ok".to_string(), Value::Bool(true));
        }
        SetStateResult::NotLeader { term, leader } => {
            fields.insert("error".to_string(), Value::String("not_leader".into()));
            fields.insert("leader".to_string(), gatecast_core::leadership::wire_leader(leader.as_ref(), *term, recipient));
        }
        SetStateResult::TooLarge => {
            fields.insert("error".to_string(), Value::String("too_large".into()));
        }
        SetStateResult::Invalid => {
            fields.insert("error".to_string(), Value::String("invalid".into()));
        }
    }
    Value::Object(fields).to_string()
}

fn not_found(topic: &str, reference: Option<&str>) -> String {
    reply_envelope(topic, "error", reference, Some(Value::String("Connection not found".into())))
}

/// The refusal for a decision that was not allowed (`rules::refusal_data`).
fn refusal_reply(topic: &str, reference: Option<&str>, decision: &TopicAuthDecision) -> String {
    let (data, retry) = rules::refusal_data(decision.unavailable(), decision.retry_after_ms());
    let mut fields = gatecast_core::json::Map::new();
    fields.insert("topic".to_string(), Value::String(topic.to_string()));
    fields.insert("action".to_string(), Value::String("error".into()));
    if let Some(reference) = reference {
        fields.insert("_ref".to_string(), Value::String(reference.to_string()));
    }
    fields.insert("data".to_string(), Value::String(data.to_string()));
    if let Some(retry) = retry {
        fields.insert("retryAfterMs".to_string(), Value::Number(retry.to_string()));
    }
    Value::Object(fields).to_string()
}

/// A pub-sub reply, built through the JSON writer — never `format!`, since the
/// topic is client-supplied.
pub(crate) fn reply_envelope(topic: &str, action: &str, reference: Option<&str>, data: Option<Value>) -> String {
    let mut fields = gatecast_core::json::Map::new();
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

/// Removes an SSE connection when its response stream is dropped — the client
/// went away. ⚠ Without it SSE connections were never closed: the registry
/// grew forever, and mesh peers were never told the member had left.
pub struct CloseOnDrop {
    pub control: Arc<ControlPlane>,
    pub id: String,
}

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        gatecast_core::dp_debug!("[sse] closed connectionId={}", self.id);
        self.control.close(&self.id);
    }
}

/// The routing fields of a peer-mesh signal, when `body` is one. Parses only
/// bodies that could be.
struct SignalRoute {
    topic: String,
    from: String,
    to: Option<String>,
}

fn as_signal(body: &[u8]) -> Option<SignalRoute> {
    if body.first() != Some(&b'{') || !body.windows(8).any(|w| w == b"\"signal\"") {
        return None;
    }
    let parsed = gatecast_core::json::parse(std::str::from_utf8(body).ok()?)?;
    let object = parsed.as_object()?;
    if object.get("action") != Some(&Value::String("signal".into())) {
        return None;
    }
    let string = |key: &str| match object.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    };
    Some(SignalRoute { topic: string("topic")?, from: string("from").unwrap_or_default(), to: string("to") })
}

/// The stamped signal, built through the JSON writer — never `format!`, since
/// topic and data are client-supplied. `writer` is omitted on the proxy's own
/// `bye`, as in TypeScript.
fn signal_value(topic: &str, from: &str, sender: Option<&str>, writer: Option<bool>, to: Option<&str>, data: Value) -> Value {
    let mut fields = gatecast_core::json::Map::new();
    fields.insert("topic".to_string(), Value::String(topic.to_string()));
    fields.insert("action".to_string(), Value::String("signal".into()));
    fields.insert("from".to_string(), Value::String(from.to_string()));
    if let Some(sender) = sender {
        fields.insert("sender".to_string(), Value::String(sender.to_string()));
    }
    if let Some(writer) = writer {
        fields.insert("writer".to_string(), Value::Bool(writer));
    }
    if let Some(to) = to {
        fields.insert("to".to_string(), Value::String(to.to_string()));
    }
    fields.insert("data".to_string(), data);
    Value::Object(fields)
}

fn deliver_signal(inner: &Inner, topic: &str, from: &str, to: Option<&str>, message: &Bytes) -> usize {
    // Marked as gatecast's own here, where it is pushed: what crosses the transport is not.
    let message = Bytes::from(gatecast_core::frames::gatecast_text(&String::from_utf8_lossy(message)));
    let message = &message;
    let mut delivered = 0;
    for id in signal_recipients_timed(&inner.registry, topic, from, to) {
        if let Some(tx) = inner.senders.get(&id) {
            if tx.send(message.clone()).is_ok() {
                delivered += 1;
            }
        }
    }
    delivered
}

/// Leave `topic`'s mesh and, if `id` was a member, tell the rest (`bye`).
/// Leave one mesh and tell its local members. Returns the `bye` for the
/// caller to forward to other pods once the lock is released.
fn leave_and_announce(inner: &mut Inner, id: &str, topic: &str, reason: &str) -> Option<Value> {
    if !inner.registry.leave_mesh(id, topic) {
        return None;
    }
    gatecast_core::dp_debug!("[peer] {id} left mesh {topic} ({reason})");
    let principal = inner.meta.get(id).and_then(|m| m.principal.as_ref().map(|p| p.id.clone()));
    let mut data = gatecast_core::json::Map::new();
    data.insert("type".to_string(), Value::String("bye".into()));
    data.insert("reason".to_string(), Value::String(reason.to_string()));
    let value = signal_value(topic, id, principal.as_deref(), None, None, Value::Object(data));
    deliver_signal(inner, topic, id, None, &Bytes::from(value.to_string()));
    crate::telemetry::instruments().peer_signals.add(1, &[opentelemetry::KeyValue::new("type", "bye")]);
    Some(value)
}

/// One SSE event. Every line gets its own `data:` prefix, per the spec — a
/// multi-line payload sent as one `data:` is silently truncated at the newline
/// by conforming clients.
///
/// Applied by the SSE response stream rather than at the send site, so the same
/// published message can also reach a WebSocket subscriber as a WebSocket frame.
pub fn sse_frame(body: &[u8]) -> Bytes {
    let text = String::from_utf8_lossy(body);
    let mut out = String::with_capacity(text.len() + 8);
    for line in text.split('\n') {
        out.push_str("data: ");
        out.push_str(line);
        out.push('\n');
    }
    out.push('\n');
    Bytes::from(out)
}

/// A subscriber lookup, timed — `proxy.pubsub.fanout.duration`
/// (`wildcard_subscribers`), as TypeScript's `findSubscribers`.
fn recipients_timed(registry: &Registry, topic: &str, exclude: Option<&str>) -> Vec<String> {
    let started = std::time::Instant::now();
    let found = registry.recipients(topic, exclude);
    record_lookup(registry, started);
    // TypeScript's lookup counts the sender too; this one leaves it out.
    gatecast_core::dp_debug!(
        "[topics] findSubscribers topic={topic} found={}",
        found.len() + usize::from(exclude.is_some_and(|sender| registry.is_subscribed_to(sender, topic)))
    );
    found
}

fn signal_recipients_timed(registry: &Registry, topic: &str, from: &str, to: Option<&str>) -> Vec<String> {
    let started = std::time::Instant::now();
    let found = registry.signal_recipients(topic, from, to);
    record_lookup(registry, started);
    found
}

fn record_lookup(registry: &Registry, started: std::time::Instant) {
    crate::telemetry::instruments().pubsub_fanout_duration.record(
        crate::telemetry::ms_since(started),
        &[opentelemetry::KeyValue::new("wildcard_subscribers", registry.wildcard_subscribers() as i64)],
    );
}

/// `proxy.pubsub.fanout` and `.recipients` for one delivery.
fn record_fanout(recipients: usize) {
    let i = crate::telemetry::instruments();
    i.pubsub_fanout.add(recipients as u64, &[]);
    i.pubsub_fanout_recipients.record(recipients as f64, &[]);
}

/// A pub-sub action's span — `connection.id`, `pubsub.topic`; ended on drop.
fn action_span(name: &'static str, id: &str, topic: &str) -> opentelemetry::global::BoxedSpan {
    use opentelemetry::trace::Tracer;
    crate::telemetry::tracer()
        .span_builder(name)
        .with_attributes([
            opentelemetry::KeyValue::new("pubsub.topic", topic.to_string()),
            opentelemetry::KeyValue::new("connection.id", id.to_string()),
        ])
        .start(&crate::telemetry::tracer())
}

fn authorized(span: &mut opentelemetry::global::BoxedSpan, allowed: bool) {
    use opentelemetry::trace::Span;
    span.set_attribute(opentelemetry::KeyValue::new("pubsub.authorized", allowed));
}

/// Milliseconds since the epoch: a pattern subscription's `at`.
fn now_millis() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn plane() -> ControlPlane {
        ControlPlane::new(*b"secret", "/_proxy")
    }

    fn signature(plane: &ControlPlane, id: &str) -> String {
        // Through the public URL builder, so the test cannot pass with a
        // signature the endpoint would never have issued.
        let url = plane.callback_url("http://host", id);
        url.rsplit('/').next().unwrap().to_string()
    }

    #[tokio::test]
    async fn a_callback_reaches_the_connection_it_names() {
        let plane = plane();
        let mut rx = plane.open("c1".into(), "messages", Transport::Sse);

        let sig = signature(&plane, "c1");
        assert_eq!(plane.deliver_callback("c1", &sig, b"hello"), Delivery::Delivered(1));
        assert_eq!(rx.recv().await.unwrap(), Bytes::from("hello"));
    }

    #[tokio::test]
    async fn a_BAD_SIGNATURE_delivers_nothing() {
        let plane = plane();
        let mut rx = plane.open("c1".into(), "messages", Transport::Sse);

        assert_eq!(plane.deliver_callback("c1", "wrong", b"hello"), Delivery::BadSignature);
        // Nothing was written — the refusal is not merely a status.
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_signature_for_ANOTHER_connection_delivers_nothing() {
        let plane = plane();
        let mut rx = plane.open("c1".into(), "messages", Transport::Sse);
        plane.open("c2".into(), "messages", Transport::Sse);

        let other = signature(&plane, "c2");
        assert_eq!(plane.deliver_callback("c1", &other, b"x"), Delivery::BadSignature);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_callback_to_a_CLOSED_connection_is_not_found() {
        let plane = plane();
        plane.open("c1".into(), "messages", Transport::Sse);
        let sig = signature(&plane, "c1");
        plane.close("c1");

        assert_eq!(plane.deliver_callback("c1", &sig, b"x"), Delivery::UnknownConnection);
    }

    #[tokio::test]
    async fn a_publish_reaches_subscribers_but_not_the_sender() {
        let plane = plane();
        let mut a = plane.open("c1".into(), "messages", Transport::Sse);
        let mut b = plane.open("c2".into(), "messages", Transport::Sse);
        assert!(plane.subscribe("c1", "room"));
        assert!(plane.subscribe("c2", "room"));

        assert_eq!(plane.publish("room", "c1", false, br#"{"text":"hi"}"#), Delivery::Delivered(1));
        // Stamped with the routed topic, as TypeScript's `{...parsed, topic}`.
        assert_eq!(b.recv().await.unwrap(), Bytes::from(r#"{"text":"hi","topic":"room"}"#));
        assert!(a.try_recv().is_err(), "the sender does not receive its own publish");
    }

    #[tokio::test]
    async fn an_INVENTED_sender_id_publishes_NOTHING() {
        // ⚠ The 2.x hole, on the delivery path this time: not merely refused,
        // but nothing written to any subscriber.
        let plane = plane();
        let mut rx = plane.open("c1".into(), "messages", Transport::Sse);
        plane.subscribe("c1", "room");

        assert_eq!(
            plane.publish("room", "550e8400-e29b-41d4-a716-446655440000", false, b"x"),
            Delivery::Unattributable
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn an_INTERNAL_publisher_reaches_every_subscriber() {
        // It holds no connection, so it excludes nobody.
        let plane = plane();
        let mut a = plane.open("c1".into(), "messages", Transport::Sse);
        let mut b = plane.open("c2".into(), "messages", Transport::Sse);
        plane.subscribe("c1", "room");
        plane.subscribe("c2", "room");

        assert_eq!(plane.publish("room", "no-connection", true, br#"{"x":1}"#), Delivery::Delivered(2));
        assert!(a.recv().await.is_some());
        assert!(b.recv().await.is_some());
    }

    #[tokio::test]
    async fn a_publish_body_that_is_not_a_JSON_object_is_400() {
        let plane = plane();
        plane.open("c1".into(), "messages", Transport::Sse);
        plane.subscribe("c1", "room");
        assert_eq!(plane.publish("room", "no-connection", true, b"hi"), Delivery::InvalidJson);
        assert_eq!(plane.publish("room", "no-connection", true, b"[1]"), Delivery::InvalidJson);
    }

    #[tokio::test]
    async fn a_publish_to_an_empty_topic_is_zero_not_an_error() {
        let plane = plane();
        plane.open("c1".into(), "messages", Transport::Sse);
        assert_eq!(plane.publish("nobody-here", "c1", false, br#"{"x":1}"#), Delivery::Delivered(0));
    }

    #[tokio::test]
    async fn closing_a_connection_removes_it_from_fan_out() {
        let plane = plane();
        plane.open("c1".into(), "messages", Transport::Sse);
        let mut b = plane.open("c2".into(), "messages", Transport::Sse);
        plane.subscribe("c1", "room");
        plane.subscribe("c2", "room");

        plane.close("c1");
        assert_eq!(plane.publish("room", "no-connection", true, br#"{"x":1}"#), Delivery::Delivered(1));
        assert!(b.recv().await.is_some());
        assert_eq!(plane.len(), 1);
    }

    // ── Peer mesh ────────────────────────────────────────────────────

    fn mesh_plane() -> ControlPlane {
        plane().with_peer_mesh(PeerMeshConfig {
            ice_servers: Value::Array(vec![]),
            candidates: "lan".into(),
            max_signal_bytes: gatecast_core::peer_mesh::DEFAULT_MAX_SIGNAL_BYTES,
        })
    }

    fn data(json: &str) -> Value {
        gatecast_core::json::parse(json).unwrap()
    }

    fn drain(rx: &mut mpsc::UnboundedReceiver<Bytes>) -> Vec<String> {
        let mut out = vec![];
        while let Ok(b) = rx.try_recv() {
            out.push(String::from_utf8(b.to_vec()).unwrap());
        }
        out
    }

    #[tokio::test]
    async fn a_mesh_needs_enabling_and_a_SUBSCRIPTION() {
        let off = plane();
        off.open("a".into(), "messages", Transport::WebSocket);
        off.subscribe("a", "doc.1");
        assert_eq!(off.signal("a", "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await, SignalOutcome::Refused("Unsupported", None));

        let on = mesh_plane();
        on.open("a".into(), "messages", Transport::WebSocket);
        assert_eq!(on.signal("a", "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await, SignalOutcome::Refused("Forbidden", None));
        on.subscribe("a", "doc.1");
        assert!(matches!(on.signal("a", "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await, SignalOutcome::Joined { writer: true, .. }));
    }

    #[tokio::test]
    async fn malformed_signals_are_refused() {
        let p = mesh_plane();
        p.open("a".into(), "messages", Transport::WebSocket);
        p.subscribe("a", "doc.*");
        for (topic, d) in [("doc.*", r#"{"type":"hello"}"#), ("doc.1", r#"{"type":"sabotage"}"#), ("doc.1", r#"{"kind":"hello"}"#)] {
            assert_eq!(p.signal("a", topic, None, Some(&data(d))).await, SignalOutcome::Refused("Invalid signal", None), "{topic} {d}");
        }
        assert_eq!(p.signal("a", "doc.1", Some(&Value::Number("7".into())), Some(&data(r#"{"type":"offer"}"#))).await, SignalOutcome::Refused("Invalid signal", None));
        let big = format!(r#"{{"type":"relay","payload":"{}"}}"#, "x".repeat(70_000));
        assert_eq!(p.signal("a", "doc.1", None, Some(&data(&big))).await, SignalOutcome::Refused("Invalid signal", None));
    }

    #[tokio::test]
    async fn the_candidate_POLICY_is_enforced_here_too() {
        let cand = |address: &str, typ: &str| data(&format!(r#"{{"type":"candidate","candidate":{{"candidate":"candidate:1 1 udp 1 {address} 9 typ {typ}"}}}}"#));
        let to = Value::String("x".into());
        for (policy, host, private_srflx, public_srflx, offer) in [
            ("lan", true, false, false, true),
            ("private", true, true, false, true),
            ("none", false, false, false, false),
            ("all", true, true, true, true),
            ("LAN", false, false, false, false),
        ] {
            let p = plane().with_peer_mesh(PeerMeshConfig {
                ice_servers: Value::Array(vec![]),
                candidates: policy.into(),
                max_signal_bytes: gatecast_core::peer_mesh::DEFAULT_MAX_SIGNAL_BYTES,
            });
            p.open("a".into(), "messages", Transport::WebSocket);
            p.subscribe("a", "doc.1");
            p.signal("a", "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await;
            let sent = |o: SignalOutcome| matches!(o, SignalOutcome::Sent { .. });
            assert_eq!(sent(p.signal("a", "doc.1", Some(&to), Some(&cand("10.0.0.1", "host"))).await), host, "{policy} host");
            assert_eq!(sent(p.signal("a", "doc.1", Some(&to), Some(&cand("10.0.0.1", "srflx"))).await), private_srflx, "{policy} private srflx");
            assert_eq!(sent(p.signal("a", "doc.1", Some(&to), Some(&cand("203.0.113.1", "srflx"))).await), public_srflx, "{policy} public srflx");
            assert_eq!(sent(p.signal("a", "doc.1", Some(&to), Some(&data(r#"{"type":"offer","sdp":"v=0"}"#))).await), offer, "{policy} offer");
            assert!(sent(p.signal("a", "doc.1", None, Some(&data(r#"{"type":"relay","payload":1}"#))).await), "{policy}: the relay always");
        }
    }

    #[tokio::test]
    async fn an_ADDRESSED_signal_reaches_the_addressee_only_STAMPED_by_the_proxy() {
        let p = mesh_plane();
        let mut rx: Vec<_> = ["a", "b", "c", "d"].iter().map(|id| p.open(id.to_string(), "messages", Transport::WebSocket)).collect();
        for id in ["a", "b", "c", "d"] {
            p.subscribe(id, "doc.1");
        }
        for id in ["a", "b", "c"] {
            p.signal(id, "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await;
        }
        for r in rx.iter_mut() {
            drain(r);
        }
        let forged = data(r#"{"type":"offer","sdp":"v=0","from":"mallory"}"#);
        assert_eq!(p.signal("a", "doc.1", Some(&Value::String("b".into())), Some(&forged)).await, SignalOutcome::Sent { recipients: 1 });
        let got = drain(&mut rx[1]);
        assert_eq!(got.len(), 1);
        assert!(got[0].contains(r#""from":"a""#) && got[0].contains(r#""writer":true"#) && got[0].contains(r#""to":"b""#), "{}", got[0]);
        assert!(drain(&mut rx[2]).is_empty(), "a member it was not addressed to");
        assert!(drain(&mut rx[3]).is_empty(), "⚠ a subscriber that never joined");
    }

    #[tokio::test]
    async fn a_signal_is_NEVER_a_plain_publish_on_the_publish_endpoint_or_a_callback() {
        let p = mesh_plane();
        let mut a = p.open("a".into(), "messages", Transport::WebSocket);
        let mut b = p.open("b".into(), "messages", Transport::WebSocket);
        p.subscribe("a", "doc.1");
        p.subscribe("b", "doc.1");
        p.signal("a", "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await;
        drain(&mut a);
        // From another pod: addressed to a; b subscribed but not a member.
        let body = br#"{"topic":"doc.1","action":"signal","from":"elsewhere","to":"a","data":{"type":"offer"}}"#;
        assert_eq!(p.publish("doc.1", "", true, body), Delivery::Delivered(1));
        // Pushed as gatecast's own frame: the client reads a signal only with the field.
        let got = drain(&mut a);
        assert_eq!(got.len(), 1);
        assert!(got[0].ends_with(r#","$gatecast":true}"#), "{}", got[0]);
        assert!(drain(&mut b).is_empty());
        // A directed transport's callback to the NON-member.
        let sig = signature(&p, "b");
        assert_eq!(p.deliver_callback("b", &sig, body), Delivery::Delivered(0));
        assert!(drain(&mut b).is_empty());
        // …and to the member it is addressed to: gatecast's own frame.
        let sig = signature(&p, "a");
        assert_eq!(p.deliver_callback("a", &sig, body), Delivery::Delivered(1));
        let got = drain(&mut a);
        assert!(got.len() == 1 && got[0].ends_with(r#","$gatecast":true}"#), "{got:?}");
    }

    #[tokio::test]
    async fn leaving_is_ANNOUNCED_on_unsubscribe_bye_and_close() {
        let p = mesh_plane();
        let mut a = p.open("a".into(), "messages", Transport::WebSocket);
        for id in ["b", "c", "d"] {
            p.open(id.into(), "messages", Transport::WebSocket);
        }
        for id in ["a", "b", "c", "d"] {
            p.subscribe(id, "doc.1");
            p.signal(id, "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await;
        }
        drain(&mut a);
        p.unsubscribe("b", "doc.1");
        p.signal("c", "doc.1", None, Some(&data(r#"{"type":"bye"}"#))).await;
        p.close("d");
        let reasons: Vec<String> = drain(&mut a)
            .into_iter()
            .map(|m| ["unsubscribed", "left", "disconnected"].iter().find(|r| m.contains(*r)).unwrap().to_string())
            .collect();
        assert_eq!(reasons, vec!["unsubscribed", "left", "disconnected"]);
    }

    #[tokio::test]
    async fn dropping_an_SSE_stream_CLOSES_the_connection_and_tells_mesh_peers() {
        let p = std::sync::Arc::new(mesh_plane());
        let mut a = p.open("a".into(), "messages", Transport::WebSocket);
        let _b = p.open("b".into(), "messages", Transport::Sse);
        for id in ["a", "b"] {
            p.subscribe(id, "doc.1");
            p.signal(id, "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await;
        }
        drain(&mut a);
        let guard = CloseOnDrop { control: std::sync::Arc::clone(&p), id: "b".into() };
        drop(guard);
        assert_eq!(p.len(), 1, "the SSE connection was removed");
        assert!(drain(&mut a).iter().any(|m| m.contains("disconnected")), "its peer was told");
    }

    #[test]
    fn a_multi_line_payload_gets_a_data_prefix_PER_LINE() {
        // A conforming client truncates at the newline otherwise, so a JSON
        // payload containing one would arrive silently cut in half.
        assert_eq!(sse_frame(b"a\nb"), Bytes::from("data: a\ndata: b\n\n"));
        assert_eq!(sse_frame(b"one"), Bytes::from("data: one\n\n"));
    }

    #[tokio::test]
    async fn a_callback_url_carries_a_signature_the_endpoint_accepts() {
        // End to end through the public API: whatever the URL builder issues has
        // to be what the gate accepts, or every callback fails in production
        // while every unit test passes.
        let plane = plane();
        let mut rx = plane.open("c1".into(), "messages", Transport::Sse);
        let url = plane.callback_url("http://pod:3000", "c1");
        let sig = url.rsplit('/').next().unwrap();

        assert!(url.starts_with("http://pod:3000/_proxy/callback/c1/"));
        assert_eq!(plane.deliver_callback("c1", sig, b"x"), Delivery::Delivered(1));
        assert!(rx.recv().await.is_some());
    }

    // ── Authorization, identity and lifecycle (parity with TypeScript) ──

    use crate::handler::{ConnectionInfo as HookInfo, RouteHandler, TopicAuthContext, TopicAuthDecision};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A route whose `on_topic_auth` answers from a closure and records every call.
    struct Authz {
        answer: Box<dyn Fn(&TopicAuthContext<'_>) -> TopicAuthDecision + Send + Sync>,
        calls: Arc<Mutex<Vec<String>>>,
        delay_ms: u64,
        connected: Arc<AtomicUsize>,
        disconnected: Arc<AtomicUsize>,
    }

    impl Authz {
        fn new(answer: impl Fn(&TopicAuthContext<'_>) -> TopicAuthDecision + Send + Sync + 'static) -> Self {
            Authz {
                answer: Box::new(answer),
                calls: Arc::new(Mutex::new(Vec::new())),
                delay_ms: 0,
                connected: Arc::new(AtomicUsize::new(0)),
                disconnected: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    #[async_trait::async_trait]
    impl RouteHandler for Authz {
        fn name(&self) -> &str {
            "messages"
        }
        fn should_handle(&self) -> gatecast_core::route::ShouldHandle {
            gatecast_core::route::ShouldHandle::path("/")
        }
        async fn on_connected(&self, _info: &HookInfo) {
            self.connected.fetch_add(1, Ordering::SeqCst);
        }
        async fn on_disconnected(&self, _info: &HookInfo) {
            self.disconnected.fetch_add(1, Ordering::SeqCst);
        }
        async fn on_topic_auth(&self, ctx: &TopicAuthContext<'_>) -> TopicAuthDecision {
            self.calls.lock().unwrap().push(format!(
                "{}|{}|{}|{}|{}",
                ctx.action,
                ctx.topic,
                ctx.principal.map(|p| p.id.as_str()).unwrap_or("-"),
                ctx.transport,
                ctx.message.is_some()
            ));
            if self.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
            }
            (self.answer)(ctx)
        }
    }

    fn admitted(plane: &Arc<ControlPlane>, id: &str, who: Option<&str>, claims: &str, handler: Arc<dyn RouteHandler>) -> mpsc::UnboundedReceiver<Bytes> {
        plane.open_admitted(
            id.to_string(),
            Transport::WebSocket,
            Admission {
                route: "messages".into(),
                handler: Some(handler),
                principal: who.map(|w| Principal { id: w.into(), claims: claims.into(), ..Principal::default() }),
                selector: None,
                ..Admission::default()
            },
        )
    }

    fn obj(json: &str) -> gatecast_core::json::Map {
        gatecast_core::json::parse(json).unwrap().as_object().unwrap().clone()
    }

    /// The replay id a delivered frame carries.
    fn id_of(frame: &str) -> String {
        match gatecast_core::json::parse(frame).unwrap().as_object().unwrap().get("id") {
            Some(Value::String(id)) => id.clone(),
            other => panic!("no id in {frame}: {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_resume_REPLAYS_what_was_missed_then_says_how_many_and_what_it_cannot_answer_is_a_GAP() {
        let plane = Arc::new(plane());
        let mut chat = gatecast_core::route::Route::new("chat", gatecast_core::route::ShouldHandle::path("/chat"));
        chat.replay = gatecast_core::json::parse(r#"{"maxMessages":3,"topics":{"presence.*":false,"**":true}}"#);
        plane.set_replay(crate::replay::Replay::from_routes(&[chat], plane.instance_id(), None).unwrap());

        let _w = plane.open("w".into(), "chat", Transport::WebSocket);
        let mut s = plane.open("s".into(), "chat", Transport::WebSocket);
        plane.subscribe_action("s", "room", None).await;
        for n in 1..=3 {
            // A client cannot choose the id.
            plane.publish_action("w", "room", None, &obj(&format!(r#"{{"topic":"room","data":{n},"id":"forged"}}"#))).await;
        }
        let seen = drain(&mut s);
        let ids: Vec<String> = seen.iter().map(|f| id_of(f)).collect();
        assert!(ids.iter().all(|id| id != "forged"), "{seen:?}");

        let mut r = plane.open("r".into(), "chat", Transport::WebSocket);
        let reply = plane.subscribe_action_since("r", "room", Some("s1"), Some(&ids[0])).await;
        assert_eq!(drain(&mut r), seen[1..].to_vec(), "the missed frames, in order, before the reply");
        assert_eq!(reply, r#"{"topic":"room","action":"subscribed","_ref":"s1","data":{"replayed":2}}"#);

        // Missed more than is kept (maxMessages 3).
        plane.publish_action("w", "room", None, &obj(r#"{"topic":"room","data":4}"#)).await;
        let gap = r#"{"topic":"room","action":"subscribed","_ref":"s2","data":{"replayed":0,"gap":true}}"#;
        assert_eq!(plane.subscribe_action_since("r", "room", Some("s2"), Some(&ids[0])).await, gap);
        assert_eq!(plane.subscribe_action_since("r", "room", Some("s2"), Some("nope-1-x")).await, gap);
        assert!(plane.subscribe_action_since("r", "presence.1", None, Some(&ids[1])).await.contains(r#""gap":true"#));
        assert!(plane.subscribe_action_since("r", "room.*", None, Some(&ids[1])).await.contains(r#""gap":true"#));
        // A route without replay may not resume.
        plane.open("p".into(), "plain", Transport::WebSocket);
        assert!(plane.subscribe_action_since("p", "room", None, Some(&ids[1])).await.contains(r#""gap":true"#));
        // Without `since`, as before.
        assert_eq!(plane.subscribe_action("p", "room", Some("s3")).await, r#"{"topic":"room","action":"subscribed","_ref":"s3"}"#);
    }

    #[tokio::test]
    async fn a_PATTERN_resumes_the_topics_it_saw_from_their_ids_and_a_NEW_topic_from_at() {
        let plane = Arc::new(plane());
        let mut chat = gatecast_core::route::Route::new("chat", gatecast_core::route::ShouldHandle::path("/chat"));
        chat.replay = gatecast_core::json::parse(r#"{"maxMessages":3}"#);
        let replay = crate::replay::Replay::from_routes(&[chat], plane.instance_id(), None).unwrap();
        plane.set_replay(Arc::clone(&replay));
        // Memory has seen everything since now: an `at` whose margin starts here is answerable.
        let t0 = super::now_millis();
        let at = t0 + gatecast_core::replay::PATTERN_CLOCK_MARGIN_MS;

        let _w = plane.open("w".into(), "chat", Transport::WebSocket);
        let mut s = plane.open("s".into(), "chat", Transport::WebSocket);
        let first = plane.subscribe_action("s", "room.*", Some("s0")).await;
        assert!(first.starts_with(r#"{"topic":"room.*","action":"subscribed","_ref":"s0","data":{"at":"#), "{first}");
        plane.publish_action("w", "room.a", None, &obj(r#"{"topic":"room.a","data":1}"#)).await;
        let seen = id_of(&drain(&mut s)[0]);
        plane.publish_action("w", "room.a", None, &obj(r#"{"topic":"room.a","data":2}"#)).await;
        plane.publish_action("w", "room.b", None, &obj(r#"{"topic":"room.b","data":1}"#)).await;
        plane.publish_action("w", "other.c", None, &obj(r#"{"topic":"other.c","data":1}"#)).await;

        let since = |topics: &str, at: Option<u64>| {
            let at = at.map(|at| format!(r#","at":{at}"#)).unwrap_or_default();
            gatecast_core::json::parse(&format!(r#"{{"topics":{topics}{at}}}"#)).unwrap()
        };
        let mut r = plane.open("r".into(), "chat", Transport::WebSocket);
        let known = format!(r#"{{"room.a":"{seen}"}}"#);
        let reply = plane.subscribe_action_resume("r", "room.*", Some("s1"), Some(&since(&known, Some(at)))).await;
        let frames: Vec<String> = drain(&mut r).iter().map(|f| {
            let v = gatecast_core::json::parse(f).unwrap();
            let o = v.as_object().unwrap();
            format!("{}={}", o.get("topic").unwrap().to_string(), o.get("data").unwrap().to_string())
        }).collect();
        assert_eq!(frames, [r#""room.a"=2"#, r#""room.b"=1"#], "known from its id, the new topic from at; other.c never");
        assert!(reply.starts_with(r#"{"topic":"room.*","action":"subscribed","_ref":"s1","data":{"replayed":2,"at":"#), "{reply}");

        // What it cannot answer exactly is a gap — with `at` all the same.
        let gap = |reply: String| assert!(reply.contains(r#""data":{"replayed":0,"gap":true,"at":"#), "{reply}");
        gap(plane.subscribe_action_resume("r", "room.*", None, Some(&since("{}", None))).await);
        gap(plane.subscribe_action_resume("r", "room.*", None, Some(&since("{}", Some(0)))).await);
        gap(plane.subscribe_action_resume("r", "room.*", None, Some(&since(r#"{"other.c":"x-1-y"}"#, Some(at)))).await);
        gap(plane.subscribe_action_resume("r", "room.*", None, Some(&since(r#"{"room.a":"nope-1-x"}"#, Some(at)))).await);
        // The pattern shape on one topic.
        assert!(plane.subscribe_action_resume("r", "room.a", None, Some(&since("{}", Some(at)))).await.contains(r#""gap":true"#));
        // A directed transport cannot vouch for new topics — nor, without Redis,
        // for what followed a known id in memory.
        assert!(replay.pattern_since("room.*", &[], at, true).await.is_none());
        assert!(replay.since("room.a", &seen, true).await.is_none());
        assert!(replay.since("room.a", &seen, false).await.is_some());
        assert!(replay.pattern_since("room.*", &[], at, false).await.is_some());
    }

    #[tokio::test]
    async fn a_PATTERN_resume_is_a_gap_when_a_new_topic_dropped_messages_by_count_after_at() {
        let plane = Arc::new(plane());
        let mut chat = gatecast_core::route::Route::new("chat", gatecast_core::route::ShouldHandle::path("/chat"));
        chat.replay = gatecast_core::json::parse(r#"{"maxMessages":3}"#);
        let replay = crate::replay::Replay::from_routes(&[chat], plane.instance_id(), None).unwrap();
        plane.set_replay(Arc::clone(&replay));
        let at = super::now_millis() + gatecast_core::replay::PATTERN_CLOCK_MARGIN_MS;
        let _w = plane.open("w".into(), "chat", Transport::WebSocket);
        for n in 1..=4 {
            plane.publish_action("w", "lane.x", None, &obj(&format!(r#"{{"topic":"lane.x","data":{n}}}"#))).await;
        }
        assert!(replay.pattern_since("lane.*", &[], at, false).await.is_none());
    }

    #[tokio::test]
    async fn a_message_from_ANOTHER_instance_keeps_its_id_and_an_unrecorded_topic_gets_none() {
        let plane = Arc::new(plane());
        let mut chat = gatecast_core::route::Route::new("chat", gatecast_core::route::ShouldHandle::path("/chat"));
        chat.replay = gatecast_core::json::parse(r#"{"topics":{"presence.*":false,"**":true}}"#);
        plane.set_replay(crate::replay::Replay::from_routes(&[chat], plane.instance_id(), None).unwrap());
        let mut s = plane.open("s".into(), "chat", Transport::WebSocket);
        plane.subscribe_action("s", "room", None).await;
        plane.subscribe_action("s", "presence.1", None).await;
        plane.deliver_external("room", obj(r#"{"data":1,"id":"lfx-1-other"}"#));
        plane.deliver_external("presence.1", obj(r#"{"data":2}"#));
        assert_eq!(drain(&mut s), vec![
            r#"{"data":1,"id":"lfx-1-other","topic":"room"}"#.to_string(),
            r#"{"data":2,"topic":"presence.1"}"#.to_string(),
        ]);
        let mut r = plane.open("r".into(), "chat", Transport::WebSocket);
        plane.deliver_external("room", obj(r#"{"data":3}"#));
        let reply = plane.subscribe_action_since("r", "room", None, Some("lfx-1-other")).await;
        assert_eq!(reply, r#"{"topic":"room","action":"subscribed","data":{"replayed":1}}"#);
        assert_eq!(drain(&mut r).len(), 1);
    }

    #[tokio::test]
    async fn no_publish_path_delivers_gatecasts_own_field() {
        // Only the gateway sets `$gatecast` (docs/LEADERSHIP.md "The wire"): another
        // instance's message, the server's own publish and webhooks, and a client's publish lose it.
        let plane = Arc::new(plane());
        let mut s = plane.open("s".into(), "chat", Transport::WebSocket);
        let _p = plane.open("p".into(), "chat", Transport::WebSocket);
        plane.subscribe_action("s", "doc.1", None).await;
        plane.deliver_external("doc.1", obj(r#"{"action":"leader","leader":null,"$gatecast":true}"#));
        plane.publish_server("doc.1", obj(r#"{"action":"stateWanted","stateWanted":true,"$gatecast":true}"#));
        plane.publish_action("p", "doc.1", None, &obj(r#"{"topic":"doc.1","action":"presence","members":[],"$gatecast":true}"#)).await;
        assert_eq!(drain(&mut s), vec![
            r#"{"action":"leader","leader":null,"topic":"doc.1"}"#.to_string(),
            r#"{"action":"stateWanted","stateWanted":true,"topic":"doc.1"}"#.to_string(),
            r#"{"topic":"doc.1","action":"presence","members":[]}"#.to_string(),
        ]);
    }

    #[tokio::test]
    async fn subscribe_is_DECIDED_by_the_route_with_the_connections_identity() {
        let plane = Arc::new(plane());
        let h = Arc::new(Authz::new(|ctx| (ctx.topic == "doc.ok").into()));
        let _rx = admitted(&plane, "a", Some("alice"), "{}", h.clone());
        assert_eq!(plane.subscribe_action("a", "doc.no", Some("r1")).await, r#"{"topic":"doc.no","action":"error","_ref":"r1","data":"Forbidden"}"#);
        assert_eq!(plane.subscribe_action("a", "doc.ok", Some("r2")).await, r#"{"topic":"doc.ok","action":"subscribed","_ref":"r2"}"#);
        assert_eq!(h.calls.lock().unwrap().as_slice(), ["subscribe|doc.no|alice|ws|false", "subscribe|doc.ok|alice|ws|false"]);
        assert_eq!(plane.unsubscribe_action("ghost", "doc.ok", None).await, r#"{"topic":"doc.ok","action":"error","data":"Connection not found"}"#);
    }

    #[tokio::test]
    async fn UNAVAILABLE_is_told_apart_from_denied_and_is_never_cached() {
        let plane = Arc::new(plane());
        let h = Arc::new(Authz::new(|_| TopicAuthDecision::Unavailable { retry_after_ms: Some(1500) }));
        let _rx = admitted(&plane, "a", Some("alice"), "{}", h.clone());
        let reply = plane.subscribe_action("a", "doc.1", None).await;
        assert_eq!(reply, r#"{"topic":"doc.1","action":"error","data":"Unavailable","retryAfterMs":1500}"#);
        plane.subscribe_action("a", "doc.1", None).await;
        assert_eq!(h.calls.lock().unwrap().len(), 2, "asked again: an outage is not an answer");
    }

    #[tokio::test]
    async fn an_allow_is_REUSED_for_its_ttl_and_concurrent_asks_share_ONE_call() {
        let plane = Arc::new(plane());
        let mut h = Authz::new(|_| TopicAuthDecision::Allow { ttl_ms: Some(60_000) });
        h.delay_ms = 50;
        let h = Arc::new(h);
        let _rx = admitted(&plane, "a", Some("alice"), "{}", h.clone());
        let (x, y, z) = tokio::join!(
            plane.subscribe_action("a", "doc.1", None),
            plane.subscribe_action("a", "doc.1", None),
            plane.subscribe_action("a", "doc.1", None),
        );
        assert!(x.contains("subscribed") && y.contains("subscribed") && z.contains("subscribed"));
        plane.subscribe_action("a", "doc.1", None).await;
        assert_eq!(h.calls.lock().unwrap().len(), 1, "single-flight, then cached");
        assert_eq!(plane.forget_topic_decisions(Some("alice")), 1);
        plane.subscribe_action("a", "doc.1", None).await;
        assert_eq!(h.calls.lock().unwrap().len(), 2, "forgotten decisions are asked again");
    }

    #[tokio::test]
    async fn a_publish_is_decided_WITH_its_message_and_stamped_with_the_VERIFIED_sender() {
        let plane = Arc::new(plane());
        let h = Arc::new(Authz::new(|ctx| (ctx.action != "publish" || ctx.topic == "doc.ok").into()));
        let _a = admitted(&plane, "a", Some("alice"), "{}", h.clone());
        let mut b = admitted(&plane, "b", Some("bob"), "{}", h.clone());
        plane.subscribe_action("b", "doc.ok", None).await;
        plane.subscribe_action("b", "doc.no", None).await;
        let forged = obj(r#"{"topic":"doc.ok","sender":"mallory","data":{"x":1}}"#);
        let reply = plane.publish_action("a", "doc.ok", Some("p1"), &forged).await;
        assert_eq!(reply, r#"{"topic":"doc.ok","action":"published","_ref":"p1","data":{"recipients":1}}"#);
        let got = String::from_utf8(b.recv().await.unwrap().to_vec()).unwrap();
        assert!(got.contains(r#""sender":"alice""#) && !got.contains("mallory"), "{got}");
        assert!(plane.publish_action("a", "doc.no", None, &obj(r#"{"topic":"doc.no"}"#)).await.contains("Forbidden"));
        assert!(b.try_recv().is_err(), "a refused publish reaches nobody");
        assert!(h.calls.lock().unwrap().iter().any(|c| c == "publish|doc.ok|alice|ws|true"), "the message was in the context");
    }

    #[tokio::test]
    async fn a_mesh_hello_with_publish_DENIED_joins_READ_ONLY_and_UNAVAILABLE_refuses() {
        let plane = Arc::new(mesh_plane());
        let reader = Arc::new(Authz::new(|ctx| (ctx.action != "publish").into()));
        let _r = admitted(&plane, "r", Some("rita"), "{}", reader);
        plane.subscribe_action("r", "doc.1", None).await;
        assert!(matches!(plane.signal("r", "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await, SignalOutcome::Joined { writer: false, .. }));
        assert_eq!(plane.signal("r", "doc.1", None, Some(&data(r#"{"type":"relay","payload":1}"#))).await, SignalOutcome::Refused("Forbidden", None));

        let down = Arc::new(Authz::new(|ctx| if ctx.action == "publish" { TopicAuthDecision::Unavailable { retry_after_ms: Some(500) } } else { true.into() }));
        let _d = admitted(&plane, "d", Some("dana"), "{}", down);
        plane.subscribe_action("d", "doc.1", None).await;
        assert_eq!(plane.signal("d", "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await, SignalOutcome::Refused("Unavailable", Some(500)));
    }

    #[tokio::test]
    async fn REVOCATION_removes_subscriptions_tells_the_client_and_the_mesh_and_forgets_decisions() {
        let plane = Arc::new(mesh_plane());
        let h = Arc::new(Authz::new(|_| TopicAuthDecision::Allow { ttl_ms: Some(60_000) }));
        let mut a = admitted(&plane, "a", Some("alice"), "{}", h.clone());
        let mut b = admitted(&plane, "b", Some("bob"), "{}", h.clone());
        for id in ["a", "b"] {
            plane.subscribe_action(id, "doc.1", None).await;
            plane.subscribe_action(id, "doc.1.notes", None).await;
            plane.signal(id, "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await;
        }
        drain(&mut a);
        drain(&mut b);
        let n = plane.revoke(&["doc.1".to_string(), "doc.1.**".to_string()], Some("bob"), None);
        assert_eq!(n, 2);
        let told: Vec<String> = drain(&mut b);
        assert!(told.contains(&r#"{"topic":"doc.1","action":"revoked","$gatecast":true}"#.to_string()), "{told:?}");
        assert!(told.contains(&r#"{"topic":"doc.1.notes","action":"revoked","$gatecast":true}"#.to_string()), "{told:?}");
        assert!(drain(&mut a).iter().any(|m| m.contains(r#""reason":"revoked""#)), "alice's mesh was told bob left");
        let before = h.calls.lock().unwrap().len();
        plane.subscribe_action("b", "doc.1", None).await;
        assert_eq!(h.calls.lock().unwrap().len(), before + 1, "bob's cached decisions were forgotten");
    }

    #[tokio::test]
    async fn at_EXP_the_principal_is_DROPPED_and_the_client_told() {
        let plane = Arc::new(plane());
        let h = Arc::new(Authz::new(|_| true.into()));
        let exp_secs = (now_ms() + 150) as f64 / 1000.0;
        let mut a = admitted(&plane, "a", Some("alice"), &format!(r#"{{"exp":{exp_secs}}}"#), h.clone());
        assert_eq!(plane.principal_of("a").as_deref(), Some("alice"));
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        assert_eq!(plane.principal_of("a"), None);
        assert!(drain(&mut a).contains(&format!(r#"{{"action":"expired","data":"{}","$gatecast":true}}"#, gatecast_core::messaging_rules::EXPIRED_DATA)));
        plane.subscribe_action("a", "doc.1", None).await;
        assert_eq!(h.calls.lock().unwrap().last().unwrap(), "subscribe|doc.1|-|ws|false", "decided as anonymous");
    }

    #[tokio::test]
    async fn refreshing_a_credential_needs_a_verifier_and_a_route_that_authenticates() {
        let plane = Arc::new(plane());
        let _rx = admitted(&plane, "a", Some("alice"), "{}", Arc::new(Authz::new(|_| true.into())));
        let token = Value::String("eyJ.x.y".into());
        assert_eq!(plane.reauthenticate("a", Some(&token), Some("t")).await, r#"{"topic":"","action":"error","_ref":"t","data":"Unsupported"}"#);
        plane.set_authenticator(Authenticator { settings: None, jwks: Arc::new(crate::jwks::JwksCache::new(gatecast_core::jwks::CachePolicy::default())) });
        // Admitted on a route with no auth selector: nothing to verify against.
        assert!(plane.reauthenticate("a", Some(&token), None).await.contains("Forbidden"));
        assert!(plane.reauthenticate("a", None, None).await.contains("Forbidden"));
        assert!(plane.reauthenticate("ghost", Some(&token), None).await.contains("Connection not found"));
    }

    #[tokio::test]
    async fn connect_and_disconnect_HOOKS_fire() {
        let plane = Arc::new(plane());
        let h = Arc::new(Authz::new(|_| true.into()));
        let _rx = admitted(&plane, "a", None, "{}", h.clone());
        plane.connected("a");
        plane.close("a");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(h.connected.load(Ordering::SeqCst), 1);
        assert_eq!(h.disconnected.load(Ordering::SeqCst), 1);
    }


    #[tokio::test]
    async fn TOPIC_HANDLERS_see_client_and_backend_publishes_in_order_but_never_signals() {
        let plane = Arc::new(mesh_plane());
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let record = |tag: &'static str| -> TopicHandler {
            let seen = Arc::clone(&seen);
            Arc::new(move |topic: String, message: Value| {
                let seen = Arc::clone(&seen);
                Box::pin(async move { seen.lock().unwrap().push(format!("{tag}:{topic}:{}", message.to_string().contains("sender"))) })
            })
        };
        plane.on_topic(Some("room.*"), record("glob"));
        let off = plane.on_topic(None, record("all"));
        let _a = admitted(&plane, "a", Some("alice"), "{}", Arc::new(Authz::new(|_| true.into())));
        plane.publish_action("a", "room.1", None, &obj(r#"{"topic":"room.1"}"#)).await;
        plane.publish("other", "", true, br#"{"x":1}"#);
        plane.subscribe("a", "doc.1");
        plane.signal("a", "doc.1", None, Some(&data(r#"{"type":"hello"}"#))).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(seen.lock().unwrap().as_slice(), ["glob:room.1:true", "all:room.1:true", "all:other:false"]);
        plane.off_topic(off);
        plane.publish("other", "", true, br#"{"x":1}"#);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(seen.lock().unwrap().len(), 3, "removed handlers are not called");
    }

}
