//! `peer` — instances connected to each other, no broker (docs/PEER-TRANSPORT.md).
//! ⇄ TypeScript `peer.ts`; the rules are `gatecast_core::peer`'s.
//!
//! Every instance listens at `{callbackPrefix}/peer` on the surface hosting
//! `callback` (a WebSocket, subprotocol `gatecast.peer.v1`) and dials the
//! others, found from `urls`, a DNS name re-resolved every
//! `resolveIntervalMs`, the cluster's `hello`s, and gossip's members
//! (docs/GOSSIP.md). One connection per pair carries messages.
//!
//! ⚠ The secret proves both ends: the listener challenges, the dialer answers
//! with an HMAC over both nonces and both tags, and the listener answers back.
//! Nothing but the handshake is read before both proofs check out — a
//! connection that skips it could deliver a `$gatecast.cluster` message.
//!
//! A message goes to the peers that want it (their interest: the patterns
//! their subscriptions and topic handlers hold), and to every peer when it
//! is a cluster message or one replay records — so every instance's replay
//! memory is whole, and a resume can be answered by any of them
//! (docs/REPLAY.md). Each peer has a bounded queue; a peer that cannot keep
//! up loses the oldest, and both ends note the hole for replay.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use gatecast_core::cluster::{decode_cluster, instance_tag, is_reserved_topic, CLUSTER_TOPIC, HELLO_INTERVAL_MS, LEASE_MS};
use gatecast_core::json::{Map, Value};
use gatecast_core::peer::{
    peer_wants_sync, accept_frame, auth_frame, challenge_frame, decode_peer_frame, dns_host, dns_port, dns_targets, interest_delta_frame, interest_frames,
    keep_connection, msg_frame, peer_backoff_ms, peer_config_error, peer_endpoint, peer_idle_ms, peer_listen_error, peer_network_allowed,
    peer_recipients, verify_peer_proof, InterestTable, Keep, PeerConfig, PeerFrame, ProofKind, BYE_FRAME, INTEREST_PART_MAX_BYTES, LOST_FRAME,
    PEER_CLOSE_DUPLICATE, PEER_CLOSE_SELF, PEER_CLOSE_UNAUTHORIZED, PEER_HANDSHAKE_MS, PEER_HIGH_WATER_BYTES, PEER_MAX_FRAME_BYTES,
    PEER_QUEUE_BYTES, PEER_QUEUE_MAX_AGE_MS, PEER_QUEUE_MESSAGES, PEER_RESOLVE_INTERVAL_MS, PEER_SUBPROTOCOL, SYNC_FRAME,
};
use gatecast_core::gossip::interest_hash;
use gatecast_core::ws::{self, Decoded, Message, OpCode, WsLimits};
use http::{Response, StatusCode};
use http_body_util::{BodyExt, Full};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{watch, Notify};

use super::{PubSubTransport, TransportContext};
use crate::ProxyBody;

/// Resolves the `dns` URL to the base URLs of the instances behind it — the
/// default looks the name up and puts each address on the URL's scheme and
/// port ([`dns_targets`]). Replaceable for tests ([`PeerTransport::with_lookup`]).
pub type Lookup = Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Vec<String>> + Send>> + Send + Sync>;

/// Where this instance listens for peers, from the server's surfaces —
/// `HttpServer` sets it when it binds ([`PeerHandle::listen_on`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PeerListen {
    /// A surface hosts `callback` (the listener rides on it).
    pub hosted: bool,
    /// That surface is trusted (every caller is internal).
    pub trusted: bool,
    /// That surface's control prefix.
    pub prefix: String,
    /// The server's internal networks — who may connect when the transport
    /// names no `cidrs` of its own.
    pub internal_cidrs: Vec<String>,
}

/// What the transport has seen — for tests and diagnostics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PeerStats {
    /// Tags with a connection carrying messages, sorted.
    pub connected: Vec<String>,
    /// Base URLs dialed (or to be), sorted.
    pub targets: Vec<String>,
    /// Messages waiting, per peer tag.
    pub queued: Vec<(String, usize)>,
    pub sent: u64,
    pub received: u64,
    pub dropped_queue_full: u64,
    pub dropped_expired: u64,
    pub refused_network: u64,
    pub refused_unauthorized: u64,
    pub reconnects: u64,
    /// `sync` frames sent: full lists asked for, a view not matching a gossiped digest (docs/GOSSIP.md).
    pub syncs: u64,
    /// Entries in the table of peers' interest.
    pub interest: usize,
    /// This instance's own interest, sorted.
    pub local_interest: Vec<String>,
}

/// The `peer` transport.
pub struct PeerTransport {
    shared: Arc<Shared>,
}

/// A handle on the transport's listener side (what the server needs).
#[derive(Clone)]
pub struct PeerHandle {
    shared: Arc<Shared>,
}

#[derive(Default)]
struct Counters {
    sent: AtomicU64,
    received: AtomicU64,
    dropped_queue_full: AtomicU64,
    dropped_expired: AtomicU64,
    refused_network: AtomicU64,
    refused_unauthorized: AtomicU64,
    reconnects: AtomicU64,
    syncs: AtomicU64,
}

struct Shared {
    secret: String,
    urls: Vec<String>,
    dns: Option<String>,
    resolve_ms: u64,
    cidrs: Option<Vec<String>>,
    queue_messages: usize,
    queue_bytes: usize,
    lookup: Mutex<Lookup>,
    listen: Mutex<Option<PeerListen>>,
    run: OnceLock<Run>,
    state: Mutex<State>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    stop: watch::Sender<bool>,
    stopped: AtomicBool,
    next_conn: AtomicU64,
    counters: Counters,
    /// Connections running, and a signal when one ends (for `stop`).
    live: AtomicU64,
    ended: Notify,
    /// Gossip carries interest digests: a full list only goes to a peer
    /// whose view does not match (docs/GOSSIP.md).
    gossip: AtomicBool,
}

/// Fixed once started.
struct Run {
    tag: String,
    ctx: TransportContext,
    prefix: String,
    interval_ms: u64,
    lease_ms: u64,
    /// Who may connect: `cidrs`, else the server's internal networks.
    cidrs: Vec<String>,
}

#[derive(Default)]
struct State {
    peers: HashMap<String, Peer>,
    targets: HashMap<String, Target>,
    table: InterestTable,
    local: BTreeSet<String>,
    round: u64,
    /// Bases that turned out to be this instance: never dialed again.
    self_bases: HashSet<String>,
    /// One more for every change to `local`: the version gossip carries.
    local_version: u64,
    /// What each peer gossips of its interest list: version and digest.
    digests: HashMap<String, (u64, Option<String>)>,
    /// Intervals in a row a peer's digest has not matched this instance's view of it.
    mismatches: HashMap<String, u32>,
}

#[derive(Default)]
struct Target {
    from_urls: bool,
    from_dns: bool,
    /// When a `hello` (or gossip) last named it.
    hello_at: Option<Instant>,
    /// The tag found there.
    tag: Option<String>,
    /// A dialer runs for it.
    dialing: bool,
}

impl Target {
    fn wanted(&self, lease: Duration) -> bool {
        self.from_urls || self.from_dns || self.hello_at.is_some_and(|at| at.elapsed() < lease)
    }
}

struct Queued {
    frame: Arc<str>,
    at: Instant,
}

struct Peer {
    active: Option<Arc<Conn>>,
    queue: VecDeque<Queued>,
    queue_bytes: usize,
    /// Messages were dropped: `lost` goes first on the next flush.
    lost: bool,
    /// When it was last connected (now, while it is).
    seen_at: Instant,
    /// Connected before: the next connection is a reconnect.
    ever: bool,
}

impl Peer {
    fn new() -> Self {
        Peer { active: None, queue: VecDeque::new(), queue_bytes: 0, lost: false, seen_at: Instant::now(), ever: false }
    }
}

/// What a connection's writer sends besides the peer's queue.
enum Out {
    Text(String),
    Pong(Vec<u8>),
    /// Keeps a connection from idling out when no full list is sent.
    Ping,
}

/// One established connection.
struct Conn {
    id: u64,
    /// The tag of the end that dialed it.
    dialer: String,
    wake: Notify,
    control: Mutex<VecDeque<Out>>,
    /// Set to close: the code, and whether to flush and say `bye` first.
    close: Mutex<Option<(u16, bool)>>,
    /// Replaced by another connection to the same peer: its end is no hole.
    replaced: AtomicBool,
}

impl Conn {
    fn push(&self, out: Out) {
        self.control.lock().unwrap_or_else(|e| e.into_inner()).push_back(out);
        self.wake.notify_one();
    }

    fn close(&self, code: u16, orderly: bool) {
        let mut close = self.close.lock().unwrap_or_else(|e| e.into_inner());
        if close.is_none() {
            *close = Some((code, orderly));
        }
        drop(close);
        self.wake.notify_one();
    }
}

fn now_nonce() -> String {
    gatecast_core::base64::encode_url_unpadded(&gatecast_core::messaging::random_bytes::<16>())
}

/// A factor in [0.5, 1].
fn jitter() -> f64 {
    let b = gatecast_core::messaging::random_bytes::<4>();
    0.5 + 0.5 * (u32::from_le_bytes(b) as f64 / u32::MAX as f64)
}

fn default_lookup() -> Lookup {
    Arc::new(|dns: String| {
        Box::pin(async move {
            let (Some(host), Some(port)) = (dns_host(&dns), dns_port(&dns)) else { return Vec::new() };
            let found = tokio::net::lookup_host((host.clone(), port)).await;
            match found {
                Ok(addresses) => {
                    let ips: Vec<String> = addresses.map(|a| a.ip().to_string()).collect();
                    dns_targets(&dns, &ips)
                }
                Err(err) => {
                    gatecast_core::dp_debug!("[peer] dns {host}: {err}");
                    Vec::new()
                }
            }
        })
    })
}

impl PeerTransport {
    /// Validate `config` ([`peer_config_error`]) and build.
    pub fn new(config: PeerConfig) -> Result<Self, String> {
        if let Some(why) = peer_config_error(&config) {
            return Err(why);
        }
        let cidrs = config.cidrs.as_deref().map(|raw| {
            gatecast_core::net::expand_rules(&gatecast_core::config::split_list(Some(raw)))
        });
        let shared = Shared {
            secret: config.secret.clone().unwrap_or_default(),
            urls: gatecast_core::peer::peer_urls(&config.urls),
            dns: config.dns.clone().filter(|d| !d.trim().is_empty()),
            resolve_ms: config.resolve_interval_ms.unwrap_or(PEER_RESOLVE_INTERVAL_MS),
            cidrs: cidrs.filter(|c| !c.is_empty()),
            queue_messages: config.queue_messages.map_or(PEER_QUEUE_MESSAGES, |n| n as usize),
            queue_bytes: config.queue_bytes.map_or(PEER_QUEUE_BYTES, |n| n as usize),
            lookup: Mutex::new(default_lookup()),
            listen: Mutex::new(None),
            run: OnceLock::new(),
            state: Mutex::new(State::default()),
            tasks: Mutex::new(Vec::new()),
            stop: watch::channel(false).0,
            stopped: AtomicBool::new(false),
            next_conn: AtomicU64::new(1),
            counters: Counters::default(),
            live: AtomicU64::new(0),
            ended: Notify::new(),
            // Set by gossip once it starts (`use_gossip`); `config.gossip` only relaxes discovery.
            gossip: AtomicBool::new(false),
        };
        Ok(PeerTransport { shared: Arc::new(shared) })
    }

    /// Resolve the `dns` URL with `lookup` instead (tests): it returns base URLs.
    pub fn with_lookup(self, lookup: Lookup) -> Self {
        *self.shared.lookup.lock().unwrap_or_else(|e| e.into_inner()) = lookup;
        self
    }

    /// The listener side, for the server.
    pub fn handle(&self) -> PeerHandle {
        PeerHandle { shared: Arc::clone(&self.shared) }
    }

    /// What the transport has seen.
    pub fn stats(&self) -> PeerStats {
        self.shared.stats()
    }

    /// This instance's tag, once started.
    pub fn tag(&self) -> Option<String> {
        self.shared.run.get().map(|r| r.tag.clone())
    }
}

impl PeerHandle {
    /// Where the listener is (the server's surfaces). Before `start`.
    /// With several listeners (a surface on its own port), the one hosting
    /// `callback` is kept whatever the order they bind in.
    pub fn listen_on(&self, listen: PeerListen) {
        let mut current = self.shared.listen.lock().unwrap_or_else(|e| e.into_inner());
        if current.as_ref().is_some_and(|c| c.hosted) && !listen.hosted {
            return;
        }
        *current = Some(listen);
    }

    // ── Gossip (docs/GOSSIP.md) ───────────────────────────────────────────

    /// A member gossip knows, at `base`: dialed while gossip keeps naming it
    /// (a `hello`'s lease). ⇄ TypeScript `PeerTransport.discovered`.
    pub fn discovered(&self, base: &str) {
        if !self.running() || !(base.starts_with("http://") || base.starts_with("https://")) {
            return;
        }
        self.shared.add_target(base, |t| t.hello_at = Some(Instant::now()));
    }

    /// This instance's interest list: its version and digest.
    pub fn interest_digest(&self) -> (u64, String) {
        let state = self.shared.lock();
        let local: Vec<&String> = state.local.iter().collect();
        (state.local_version, interest_hash(&local))
    }

    /// What a member gossips of its interest list.
    pub fn peer_digest(&self, tag: &str, version: u64, hash: Option<&str>) {
        self.shared.lock().digests.insert(tag.to_string(), (version, hash.map(str::to_string)));
    }

    /// Gossip carries the digests: from now on a full list goes to a peer only when it asks (`sync`).
    pub fn use_gossip(&self) {
        self.shared.gossip.store(true, Ordering::Relaxed);
    }

    /// Started and not stopped: connections are accepted.
    pub fn running(&self) -> bool {
        self.shared.run.get().is_some() && !self.shared.stopped.load(Ordering::Relaxed)
    }

    /// What the transport has seen.
    pub fn stats(&self) -> PeerStats {
        self.shared.stats()
    }

    /// Serve a request at `{callbackPrefix}/peer`: 404 unless running; 403
    /// unless the network may connect ([`peer_network_allowed`]); 400 unless a
    /// WebSocket upgrade offering `gatecast.peer.v1`; else 101, and the
    /// connection is the transport's.
    pub(crate) fn serve(&self, parts: &mut http::request::Parts, trusted: bool, remote: Option<&str>) -> Response<ProxyBody> {
        let Some(run) = self.shared.run.get().filter(|_| self.running()) else {
            return crate::error_response(StatusCode::NOT_FOUND, "Not found");
        };
        if !peer_network_allowed(trusted, remote, &run.cidrs) {
            gatecast_core::dp_debug!("[peer] refused a connection from {}: network", remote.unwrap_or("(unknown)"));
            self.shared.refused("network");
            return crate::error_response(StatusCode::FORBIDDEN, "Forbidden");
        }
        let header = |name: &str| parts.headers.get(name).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
        let offered = parts
            .headers
            .get_all("sec-websocket-protocol")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(',').map(str::trim))
            .any(|p| p == PEER_SUBPROTOCOL);
        let upgrade = header("upgrade").eq_ignore_ascii_case("websocket")
            && header("connection").split(',').any(|t| t.trim().eq_ignore_ascii_case("upgrade"));
        let key = header("sec-websocket-key");
        if parts.method != http::Method::GET || !upgrade || header("sec-websocket-version") != "13" || !ws::is_valid_key(&key) || !offered {
            return crate::error_response(StatusCode::BAD_REQUEST, "Peers connect with a WebSocket offering gatecast.peer.v1");
        }
        let Some(on_upgrade) = parts.extensions.remove::<hyper::upgrade::OnUpgrade>() else {
            return crate::error_response(StatusCode::BAD_REQUEST, "this connection cannot be upgraded");
        };
        let shared = Arc::clone(&self.shared);
        let task = tokio::spawn(async move {
            match on_upgrade.await {
                Ok(upgraded) => shared.accepted(hyper_util::rt::TokioIo::new(upgraded)).await,
                Err(err) => gatecast_core::dp_debug!("[peer] upgrade failed: {err}"),
            }
        });
        self.shared.track(task);
        Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-accept", ws::accept_key(&key))
            .header("sec-websocket-protocol", PEER_SUBPROTOCOL)
            .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
            .expect("101 builds")
    }
}

#[async_trait::async_trait]
impl PubSubTransport for PeerTransport {
    fn name(&self) -> &str {
        "peer"
    }

    fn peer(&self) -> Option<PeerHandle> {
        Some(self.handle())
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let shared = &self.shared;
        if shared.run.get().is_some() {
            return Ok(());
        }
        let listen = shared.listen.lock().unwrap_or_else(|e| e.into_inner()).clone().unwrap_or_default();
        let cidrs = shared.cidrs.clone().unwrap_or_else(|| listen.internal_cidrs.clone());
        if let Some(why) = peer_listen_error(listen.hosted, listen.trusted, &cidrs) {
            return Err(why);
        }
        let plane = ctx.plane();
        let cluster = plane.as_ref().and_then(|p| p.cluster().cloned());
        let run = Run {
            tag: instance_tag(&ctx.instance_id),
            ctx: ctx.clone(),
            prefix: listen.prefix.clone(),
            interval_ms: cluster.as_ref().map_or(HELLO_INTERVAL_MS, |c| c.interval_ms()),
            lease_ms: cluster.as_ref().map_or(LEASE_MS, |c| c.lease_ms()),
            cidrs,
        };
        let interval = run.interval_ms;
        if shared.run.set(run).is_err() {
            return Ok(());
        }
        // What this instance wants, now and as it changes.
        if let Some(plane) = plane {
            let (now, mut changes) = plane.watch_interest();
            shared.lock().local = now.into_iter().collect();
            let weak = Arc::downgrade(shared);
            shared.track(tokio::spawn(async move {
                while let Some((pattern, wanted)) = changes.recv().await {
                    let Some(shared) = weak.upgrade() else { return };
                    shared.local_interest(&pattern, wanted);
                }
            }));
        }
        for url in shared.urls.clone() {
            shared.add_target(&url, |t| t.from_urls = true);
        }
        if let Some(dns) = shared.dns.clone() {
            let weak = Arc::downgrade(shared);
            let mut stop = shared.stop.subscribe();
            let every = Duration::from_millis(shared.resolve_ms.max(1));
            shared.track(tokio::spawn(async move {
                loop {
                    let Some(shared) = weak.upgrade() else { return };
                    let lookup = shared.lookup.lock().unwrap_or_else(|e| e.into_inner()).clone();
                    drop(shared);
                    let found = lookup(dns.clone()).await;
                    let Some(shared) = weak.upgrade() else { return };
                    shared.dns_answer(&found);
                    drop(shared);
                    tokio::select! {
                        _ = tokio::time::sleep(every) => {}
                        _ = stop.changed() => return,
                    }
                }
            }));
        }
        let weak = Arc::downgrade(shared);
        let mut stop = shared.stop.subscribe();
        shared.track(tokio::spawn(async move {
            let mut every = tokio::time::interval(Duration::from_millis(interval.max(1)));
            every.tick().await;
            loop {
                tokio::select! {
                    _ = every.tick() => {}
                    _ = stop.changed() => return,
                }
                let Some(shared) = weak.upgrade() else { return };
                shared.tick();
            }
        }));
        gatecast_core::dp_info!(
            "gatecast: peer: listening at {}{} ({} url{}, dns {})",
            listen.prefix,
            gatecast_core::peer::PEER_PATH,
            shared.urls.len(),
            if shared.urls.len() == 1 { "" } else { "s" },
            shared.dns.as_deref().unwrap_or("off")
        );
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        let shared = &self.shared;
        if shared.stopped.swap(true, Ordering::Relaxed) {
            return;
        }
        let _ = shared.stop.send(true);
        let conns: Vec<Arc<Conn>> = shared.lock().peers.values().filter_map(|p| p.active.clone()).collect();
        for conn in &conns {
            conn.close(1000, true);
        }
        // Flushing is bounded (about a second); then whatever is left is dropped.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(1500);
        while shared.live.load(Ordering::Relaxed) > 0 {
            let ended = shared.ended.notified();
            if shared.live.load(Ordering::Relaxed) == 0 {
                break;
            }
            if tokio::time::timeout_at(deadline, ended).await.is_err() {
                break;
            }
        }
        for task in shared.tasks.lock().unwrap_or_else(|e| e.into_inner()).drain(..) {
            task.abort();
        }
    }

    async fn publish(&self, topic: &str, message: &Map, _ctx: &TransportContext) {
        self.shared.publish(topic, message);
    }
}

// ── The transport's state ──────────────────────────────────────────────────

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn track(&self, task: tokio::task::JoinHandle<()>) {
        let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        tasks.retain(|t| !t.is_finished());
        tasks.push(task);
    }

    fn refused(&self, reason: &'static str) {
        match reason {
            "network" => &self.counters.refused_network,
            _ => &self.counters.refused_unauthorized,
        }
        .fetch_add(1, Ordering::Relaxed);
        crate::telemetry::record_peer_refused(reason);
    }

    fn dropped(&self, reason: &'static str, count: u64) {
        if count == 0 {
            return;
        }
        match reason {
            "queue_full" => &self.counters.dropped_queue_full,
            _ => &self.counters.dropped_expired,
        }
        .fetch_add(count, Ordering::Relaxed);
        crate::telemetry::record_peer_dropped(reason, count);
    }

    fn lease(&self) -> Duration {
        Duration::from_millis(self.run.get().map_or(LEASE_MS, |r| r.lease_ms))
    }

    fn stats(&self) -> PeerStats {
        let state = self.lock();
        let mut connected: Vec<String> = state.peers.iter().filter(|(_, p)| p.active.is_some()).map(|(t, _)| t.clone()).collect();
        connected.sort();
        let lease = self.lease();
        let mut targets: Vec<String> = state.targets.iter().filter(|(_, t)| t.wanted(lease)).map(|(b, _)| b.clone()).collect();
        targets.sort();
        let mut queued: Vec<(String, usize)> = state.peers.iter().map(|(t, p)| (t.clone(), p.queue.len())).collect();
        queued.sort();
        let c = &self.counters;
        PeerStats {
            connected,
            targets,
            queued,
            sent: c.sent.load(Ordering::Relaxed),
            received: c.received.load(Ordering::Relaxed),
            dropped_queue_full: c.dropped_queue_full.load(Ordering::Relaxed),
            dropped_expired: c.dropped_expired.load(Ordering::Relaxed),
            refused_network: c.refused_network.load(Ordering::Relaxed),
            refused_unauthorized: c.refused_unauthorized.load(Ordering::Relaxed),
            reconnects: c.reconnects.load(Ordering::Relaxed),
            syncs: c.syncs.load(Ordering::Relaxed),
            interest: state.table.size(),
            local_interest: state.local.iter().cloned().collect(),
        }
    }

    /// A base to dial, from one source. A new one gets a dialer.
    fn add_target(self: &Arc<Self>, base: &str, mark: impl FnOnce(&mut Target)) {
        let base = base.trim_end_matches('/').to_string();
        let spawn = {
            let mut state = self.lock();
            if state.self_bases.contains(&base) {
                return;
            }
            let target = state.targets.entry(base.clone()).or_default();
            mark(target);
            !std::mem::replace(&mut target.dialing, true)
        };
        if spawn && !self.stopped.load(Ordering::Relaxed) {
            let shared = Arc::clone(self);
            self.track(tokio::spawn(async move { shared.dial_loop(base).await }));
        }
    }

    /// A DNS answer: the bases it names now. Those it no longer names are
    /// dropped unless another source still names them.
    fn dns_answer(self: &Arc<Self>, found: &[String]) {
        let found: HashSet<String> = found.iter().map(|b| b.trim_end_matches('/').to_string()).collect();
        {
            let lease = self.lease();
            let mut state = self.lock();
            for (base, target) in state.targets.iter_mut() {
                if target.from_dns && !found.contains(base) {
                    target.from_dns = false;
                }
            }
            state.targets.retain(|_, t| t.wanted(lease) || t.dialing);
        }
        for base in found {
            self.add_target(&base, |t| t.from_dns = true);
        }
    }

    /// Every interval: the full interest to every peer (with gossip on, a
    /// ping instead, and a `sync` to a peer whose digest has not matched this
    /// instance's view of it for two intervals), queues aged, peers gone long
    /// enough forgotten, `hello` targets expired.
    fn tick(self: &Arc<Self>) {
        let lease = self.lease();
        let gossip = self.gossip.load(Ordering::Relaxed);
        let mut expired = 0;
        let conns: Vec<(Arc<Conn>, bool)>;
        let frames: Vec<String>;
        {
            let mut state = self.lock();
            let state = &mut *state;
            frames = if gossip { Vec::new() } else { full_interest(state) };
            for peer in state.peers.values_mut() {
                expired += expire(peer);
            }
            let gone: Vec<String> = state
                .peers
                .iter()
                .filter(|(_, p)| p.active.is_none() && p.seen_at.elapsed() >= Duration::from_millis(PEER_QUEUE_MAX_AGE_MS))
                .map(|(t, _)| t.clone())
                .collect();
            for tag in gone {
                if let Some(peer) = state.peers.remove(&tag) {
                    expired += peer.queue.len() as u64;
                }
                state.digests.remove(&tag);
                state.mismatches.remove(&tag);
                let before = state.table.size();
                state.table.forget(&tag);
                crate::telemetry::record_peer_interest(state.table.size() as i64 - before as i64);
            }
            state.targets.retain(|_, t| t.wanted(lease) || t.dialing);
            let active: Vec<(String, Arc<Conn>)> =
                state.peers.iter().filter_map(|(tag, p)| p.active.clone().map(|c| (tag.clone(), c))).collect();
            conns = active.into_iter().map(|(tag, conn)| (conn, gossip && check_digest(state, &tag))).collect();
        }
        self.dropped("expired", expired);
        let mut skipped = 0;
        for (conn, sync) in conns {
            if gossip {
                // Its list is sent when it asks; a ping keeps the connection from idling out.
                skipped += 1;
                conn.push(Out::Ping);
                if sync {
                    self.counters.syncs.fetch_add(1, Ordering::Relaxed);
                    conn.push(Out::Text(SYNC_FRAME.to_string()));
                }
            }
            for frame in &frames {
                conn.push(Out::Text(frame.clone()));
            }
            conn.wake.notify_one();
        }
        if skipped > 0 {
            crate::telemetry::record_gossip_interest("skipped", skipped);
        }
    }

    /// The full list, to one peer (it asked, or it just connected).
    fn send_full(&self, conn: &Conn) {
        let frames = full_interest(&mut self.lock());
        for frame in frames {
            conn.push(Out::Text(frame));
        }
        if self.gossip.load(Ordering::Relaxed) {
            crate::telemetry::record_gossip_interest("sent", 1);
        }
    }

    /// This instance's interest changed: every peer hears at once.
    fn local_interest(&self, pattern: &str, wanted: bool) {
        let conns: Vec<Arc<Conn>> = {
            let mut state = self.lock();
            let changed = if wanted { state.local.insert(pattern.to_string()) } else { state.local.remove(pattern) };
            if !changed {
                return;
            }
            state.local_version += 1;
            state.peers.values().filter_map(|p| p.active.clone()).collect()
        };
        let one = [pattern.to_string()];
        let frame = if wanted { interest_delta_frame(&one, &[]) } else { interest_delta_frame(&[], &one) };
        for conn in conns {
            conn.push(Out::Text(frame.clone()));
        }
    }

    /// A message published here: queued for each peer that should have it.
    fn publish(&self, topic: &str, message: &Map) {
        if self.run.get().is_none() || self.stopped.load(Ordering::Relaxed) {
            return;
        }
        let frame: Arc<str> = Arc::from(msg_frame(topic, message));
        let mut full = 0;
        let mut wake = Vec::new();
        {
            let mut state = self.lock();
            let max_age = Duration::from_millis(PEER_QUEUE_MAX_AGE_MS);
            let known: Vec<String> = state
                .peers
                .iter()
                .filter(|(_, p)| p.active.is_some() || p.seen_at.elapsed() < max_age)
                .map(|(t, _)| t.clone())
                .collect();
            let recipients = peer_recipients(topic, message, &known, &state.table);
            for tag in recipients {
                let Some(peer) = state.peers.get_mut(&tag) else { continue };
                peer.queue.push_back(Queued { frame: Arc::clone(&frame), at: Instant::now() });
                peer.queue_bytes += frame.len();
                // Over either bound: the OLDEST goes, and the peer is told.
                while peer.queue.len() > self.queue_messages || (peer.queue_bytes > self.queue_bytes && peer.queue.len() > 1) {
                    let Some(gone) = peer.queue.pop_front() else { break };
                    peer.queue_bytes -= gone.frame.len();
                    peer.lost = true;
                    full += 1;
                }
                if let Some(conn) = &peer.active {
                    wake.push(Arc::clone(conn));
                }
            }
        }
        self.dropped("queue_full", full);
        for conn in wake {
            conn.wake.notify_one();
        }
    }

    /// A frame from peer `tag`, after the handshake.
    fn receive(self: &Arc<Self>, tag: &str, conn: &Conn, raw: &str, bye: &mut bool) {
        let Some(frame) = decode_peer_frame(raw) else { return };
        match frame {
            PeerFrame::Msg { topic, message } => {
                self.counters.received.fetch_add(1, Ordering::Relaxed);
                crate::telemetry::record_peer_message("received", raw.len());
                if is_reserved_topic(&topic) && topic != CLUSTER_TOPIC {
                    return;
                }
                let Some(run) = self.run.get() else { return };
                if topic == CLUSTER_TOPIC {
                    // A `hello` naming where its sender is reached: dial it too.
                    let value = Value::Object(message.clone());
                    if let Some(hello) = decode_cluster(&value).filter(|m| m.op == "hello" && m.from != run.tag) {
                        if let Some(base) = hello.base().filter(|b| b.starts_with("http://") || b.starts_with("https://")) {
                            self.add_target(base, |t| t.hello_at = Some(Instant::now()));
                        }
                    }
                }
                run.ctx.deliver(&topic, message);
            }
            frame @ (PeerFrame::InterestFull { .. } | PeerFrame::InterestDelta { .. }) => {
                let mut state = self.lock();
                let before = state.table.size();
                state.table.receive(tag, &frame);
                crate::telemetry::record_peer_interest(state.table.size() as i64 - before as i64);
            }
            PeerFrame::Lost => {
                gatecast_core::dp_debug!("[peer] {tag} lost messages for this instance");
                self.note_hole();
            }
            PeerFrame::Bye => *bye = true,
            // Its view of this instance's list does not match the digest gossip carries.
            PeerFrame::Sync => self.send_full(conn),
            _ => {}
        }
    }

    fn note_hole(&self) {
        if let Some(plane) = self.run.get().and_then(|r| r.ctx.plane()) {
            plane.note_replay_hole();
        }
    }
}

/// The full interest, in a new round.
fn full_interest(state: &mut State) -> Vec<String> {
    state.round += 1;
    let local: Vec<&String> = state.local.iter().collect();
    interest_frames(&local, state.round, INTEREST_PART_MAX_BYTES)
}

/// Gossip says what `tag`'s list is: whether to ask for the full list (this
/// instance's view has not matched it for two intervals). ⇄ TypeScript `checkDigest`.
fn check_digest(state: &mut State, tag: &str) -> bool {
    let Some((_, Some(hash))) = state.digests.get(tag) else { return false };
    if interest_hash(&state.table.patterns(tag)) == *hash {
        state.mismatches.remove(tag);
        return false;
    }
    let mismatches = state.mismatches.get(tag).copied().unwrap_or(0) + 1;
    if peer_wants_sync(mismatches) {
        gatecast_core::dp_debug!("[peer] {tag}: interest does not match its digest, asking for the full list");
        state.mismatches.remove(tag);
        true
    } else {
        state.mismatches.insert(tag.to_string(), mismatches);
        false
    }
}

/// Drop what has waited too long; returns how many.
fn expire(peer: &mut Peer) -> u64 {
    let max_age = Duration::from_millis(PEER_QUEUE_MAX_AGE_MS);
    let mut gone = 0;
    while peer.queue.front().is_some_and(|q| q.at.elapsed() >= max_age) {
        if let Some(q) = peer.queue.pop_front() {
            peer.queue_bytes -= q.frame.len();
            gone += 1;
        }
    }
    if gone > 0 {
        peer.lost = true;
    }
    gone
}

// ── Frames on the wire ─────────────────────────────────────────────────────

/// Which end: the listener reads masked frames and writes plain ones; the
/// dialer (a WebSocket client) the reverse.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Listener,
    Dialer,
}

type BoxRead = Box<dyn AsyncRead + Send + Unpin>;
type BoxWrite = Box<dyn AsyncWrite + Send + Unpin>;

struct Reader {
    io: BoxRead,
    buf: Vec<u8>,
    role: Role,
    assembler: ws::Assembler,
}

impl Reader {
    fn new(io: BoxRead, role: Role, leftover: Vec<u8>) -> Self {
        let limits = WsLimits { max_frame: PEER_MAX_FRAME_BYTES, max_message: PEER_MAX_FRAME_BYTES };
        Reader { io, buf: leftover, role, assembler: ws::Assembler::new(limits) }
    }

    /// The next message; `Err` with a close code on a protocol error, `Ok(None)` at EOF.
    async fn next(&mut self) -> Result<Option<Message>, u16> {
        let limits = WsLimits { max_frame: PEER_MAX_FRAME_BYTES, max_message: PEER_MAX_FRAME_BYTES };
        loop {
            let decoded = match self.role {
                Role::Listener => ws::decode_frame(&self.buf, &limits),
                Role::Dialer => ws::decode_server_frame(&self.buf, &limits),
            };
            match decoded {
                Decoded::Frame { frame, consumed } => {
                    self.buf.drain(..consumed);
                    match self.assembler.accept(frame) {
                        Ok(Some(message)) => return Ok(Some(message)),
                        Ok(None) => continue,
                        Err(err) => return Err(err.close_code()),
                    }
                }
                Decoded::Error(err) => return Err(err.close_code()),
                Decoded::Incomplete => {
                    let mut chunk = [0u8; 16 * 1024];
                    match self.io.read(&mut chunk).await {
                        Ok(0) | Err(_) => return Ok(None),
                        Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                    }
                }
            }
        }
    }
}

struct Writer {
    io: BoxWrite,
    role: Role,
}

impl Writer {
    fn encode(&self, opcode: OpCode, payload: &[u8]) -> Vec<u8> {
        match self.role {
            Role::Listener => ws::encode_frame(opcode, payload),
            Role::Dialer => ws::encode_client_frame(opcode, payload, gatecast_core::messaging::random_bytes::<4>()),
        }
    }

    async fn send(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.io.write_all(bytes).await?;
        self.io.flush().await
    }

    async fn text(&mut self, text: &str) -> std::io::Result<()> {
        let bytes = self.encode(OpCode::Text, text.as_bytes());
        self.send(&bytes).await
    }

    async fn close(&mut self, code: u16) {
        let frame = ws::close_frame(code, "");
        // The close frame's payload, re-encoded for this end (masked when dialing).
        let bytes = match self.role {
            Role::Listener => frame,
            Role::Dialer => self.encode(OpCode::Close, &code.to_be_bytes()),
        };
        let _ = tokio::time::timeout(Duration::from_secs(1), self.send(&bytes)).await;
        let _ = tokio::time::timeout(Duration::from_secs(1), self.io.shutdown()).await;
    }
}

/// The next TEXT message within `wait`; anything else (or nothing) is `None`.
async fn next_text(reader: &mut Reader, wait: Duration) -> Option<String> {
    match tokio::time::timeout(wait, reader.next()).await {
        Ok(Ok(Some(Message::Text(text)))) => Some(text),
        _ => None,
    }
}

fn split<IO: AsyncRead + AsyncWrite + Send + 'static>(io: IO) -> (BoxRead, BoxWrite) {
    let (r, w) = tokio::io::split(io);
    (Box::new(r), Box::new(w))
}

// ── Connections ────────────────────────────────────────────────────────────

/// How a dial ended.
enum Dialed {
    /// The base is this instance.
    SelfBase,
    /// Connected (and now closed).
    Ran,
    Failed,
}

impl Shared {
    /// A connection accepted at the listener: challenge, check the proof, accept.
    async fn accepted<IO: AsyncRead + AsyncWrite + Send + 'static>(self: Arc<Self>, io: IO) {
        let Some(run) = self.run.get() else { return };
        let (r, w) = split(io);
        let mut reader = Reader::new(r, Role::Listener, Vec::new());
        let mut writer = Writer { io: w, role: Role::Listener };
        let challenge = now_nonce();
        if writer.text(&challenge_frame(&run.tag, &challenge)).await.is_err() {
            return;
        }
        let wait = Duration::from_millis(PEER_HANDSHAKE_MS);
        let auth = next_text(&mut reader, wait).await.and_then(|t| decode_peer_frame(&t));
        let Some(PeerFrame::Auth { from, to, nonce, sig }) = auth else {
            self.refuse(&mut writer, "no auth frame").await;
            return;
        };
        if to != run.tag || from == run.tag || !verify_peer_proof(&self.secret, ProofKind::Auth, &from, &to, &challenge, &nonce, &sig) {
            self.refuse(&mut writer, "proof did not verify").await;
            return;
        }
        if writer.text(&accept_frame(&self.secret, &run.tag, &from, &nonce, &challenge)).await.is_err() {
            return;
        }
        let dialer = from.clone();
        self.established(from, dialer, None, reader, writer).await;
    }

    async fn refuse(&self, writer: &mut Writer, why: &str) {
        gatecast_core::dp_debug!("[peer] refused a connection: {why}");
        self.refused("unauthorized");
        writer.close(PEER_CLOSE_UNAUTHORIZED).await;
    }

    /// Dial `base` until it is no longer a target.
    async fn dial_loop(self: Arc<Self>, base: String) {
        let mut failures: u64 = 0;
        let mut stop = self.stop.subscribe();
        loop {
            if self.stopped.load(Ordering::Relaxed) {
                return;
            }
            let Some(run) = self.run.get() else { return };
            let interval = Duration::from_millis(run.interval_ms);
            // Still wanted; and not while the instance there is connected by
            // another way (an alias, or its own dial).
            let connected = {
                let mut state = self.lock();
                let lease = self.lease();
                let wanted = state.targets.get(&base).is_some_and(|t| t.wanted(lease));
                if !wanted || state.self_bases.contains(&base) {
                    if let Some(t) = state.targets.get_mut(&base) {
                        t.dialing = false;
                    }
                    state.targets.retain(|_, t| t.wanted(lease) || t.dialing);
                    gatecast_core::dp_debug!("[peer] {base}: no longer a target");
                    return;
                }
                let tag = state.targets.get(&base).and_then(|t| t.tag.clone());
                tag.is_some_and(|tag| state.peers.get(&tag).is_some_and(|p| p.active.is_some()))
            };
            let wait = if connected {
                interval
            } else {
                match Arc::clone(&self).dial(&base).await {
                    Dialed::SelfBase => {
                        let mut state = self.lock();
                        state.self_bases.insert(base.clone());
                        state.targets.remove(&base);
                        gatecast_core::dp_debug!("[peer] {base} is this instance: not dialed again");
                        return;
                    }
                    Dialed::Ran => {
                        failures = 1;
                        Duration::from_millis(peer_backoff_ms(failures))
                    }
                    Dialed::Failed => {
                        failures += 1;
                        Duration::from_millis((peer_backoff_ms(failures) as f64 * jitter()) as u64)
                    }
                }
            };
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = stop.changed() => return,
            }
        }
    }

    /// One connection to `base`: the upgrade, the handshake, then messages until it closes.
    async fn dial(self: Arc<Self>, base: &str) -> Dialed {
        let Some(run) = self.run.get() else { return Dialed::Failed };
        let wait = Duration::from_millis(PEER_HANDSHAKE_MS);
        let endpoint = peer_endpoint(base, &run.prefix);
        let opened = match tokio::time::timeout(wait, open(&endpoint)).await {
            Ok(Ok(opened)) => opened,
            Ok(Err(why)) => {
                gatecast_core::dp_debug!("[peer] dial {endpoint}: {why}");
                return Dialed::Failed;
            }
            Err(_) => {
                gatecast_core::dp_debug!("[peer] dial {endpoint}: timed out");
                return Dialed::Failed;
            }
        };
        let (r, w, leftover) = opened;
        let mut reader = Reader::new(r, Role::Dialer, leftover);
        let mut writer = Writer { io: w, role: Role::Dialer };
        let Some(PeerFrame::Challenge { from: there, nonce: challenge }) = next_text(&mut reader, wait).await.and_then(|t| decode_peer_frame(&t)) else {
            gatecast_core::dp_debug!("[peer] {endpoint}: no challenge");
            self.refused("unauthorized");
            writer.close(PEER_CLOSE_UNAUTHORIZED).await;
            return Dialed::Failed;
        };
        if there == run.tag {
            writer.close(PEER_CLOSE_SELF).await;
            return Dialed::SelfBase;
        }
        let nonce = now_nonce();
        if writer.text(&auth_frame(&self.secret, &run.tag, &there, &challenge, &nonce)).await.is_err() {
            return Dialed::Failed;
        }
        let accepted = next_text(&mut reader, wait).await.and_then(|t| decode_peer_frame(&t));
        let proven = matches!(&accepted, Some(PeerFrame::Accept { from, sig })
            if *from == there && verify_peer_proof(&self.secret, ProofKind::Accept, from, &run.tag, &nonce, &challenge, sig));
        if !proven {
            gatecast_core::dp_debug!("[peer] {endpoint}: acceptance did not verify");
            self.refused("unauthorized");
            writer.close(PEER_CLOSE_UNAUTHORIZED).await;
            return Dialed::Failed;
        }
        {
            let mut state = self.lock();
            if let Some(target) = state.targets.get_mut(base) {
                target.tag = Some(there.clone());
            }
        }
        let dialer = run.tag.clone();
        self.established(there, dialer, Some(base.to_string()), reader, writer).await;
        Dialed::Ran
    }

    /// Both ends proven: keep one connection per pair, then run it.
    async fn established(self: Arc<Self>, tag: String, dialer: String, base: Option<String>, reader: Reader, mut writer: Writer) {
        let Some(run) = self.run.get() else { return };
        let conn = Arc::new(Conn {
            id: self.next_conn.fetch_add(1, Ordering::Relaxed),
            dialer: dialer.clone(),
            wake: Notify::new(),
            control: Mutex::new(VecDeque::new()),
            close: Mutex::new(None),
            replaced: AtomicBool::new(false),
        });
        let duplicate = {
            let mut state = self.lock();
            let peer = state.peers.entry(tag.clone()).or_insert_with(Peer::new);
            match peer.active.clone() {
                Some(existing) => match keep_connection(&run.tag, &tag, &existing.dialer, &dialer) {
                    Keep::Existing => true,
                    Keep::Incoming => {
                        existing.replaced.store(true, Ordering::Relaxed);
                        existing.close(PEER_CLOSE_DUPLICATE, false);
                        peer.active = Some(Arc::clone(&conn));
                        false
                    }
                },
                None => {
                    peer.active = Some(Arc::clone(&conn));
                    peer.seen_at = Instant::now();
                    crate::telemetry::record_peer_connected(1);
                    if peer.ever {
                        self.counters.reconnects.fetch_add(1, Ordering::Relaxed);
                        crate::telemetry::record_peer_reconnect();
                    }
                    peer.ever = true;
                    false
                }
            }
        };
        if duplicate {
            gatecast_core::dp_debug!("[peer] {tag}: a second connection, closed (4009)");
            writer.close(PEER_CLOSE_DUPLICATE).await;
            return;
        }
        gatecast_core::dp_debug!("[peer] connected to {tag} ({})", if dialer == run.tag { base.as_deref().unwrap_or("dialed") } else { "accepted" });
        self.send_full(&conn);
        self.live.fetch_add(1, Ordering::Relaxed);
        let bye = self.run_conn(&tag, &conn, reader, writer).await;
        self.live.fetch_sub(1, Ordering::Relaxed);
        self.ended.notify_waiters();
        // Gone: no longer the peer's connection; lost without `bye`, a hole.
        let hole = {
            let mut state = self.lock();
            match state.peers.get_mut(&tag) {
                Some(peer) if peer.active.as_ref().is_some_and(|a| a.id == conn.id) => {
                    peer.active = None;
                    peer.seen_at = Instant::now();
                    crate::telemetry::record_peer_connected(-1);
                    !bye
                }
                _ => false,
            }
        };
        if hole && !conn.replaced.load(Ordering::Relaxed) {
            gatecast_core::dp_debug!("[peer] {tag}: connection lost without bye");
            self.note_hole();
        }
        gatecast_core::dp_debug!("[peer] disconnected from {tag}");
    }

    /// Read and write until either end closes. Whether the peer said `bye`.
    async fn run_conn(self: &Arc<Self>, tag: &str, conn: &Arc<Conn>, mut reader: Reader, mut writer: Writer) -> bool {
        let idle = Duration::from_millis(peer_idle_ms(self.run.get().map_or(HELLO_INTERVAL_MS, |r| r.interval_ms)));
        let mut bye = false;
        {
        let bye = &mut bye;
        let reading = async {
            loop {
                match tokio::time::timeout(idle, reader.next()).await {
                    Err(_) => {
                        gatecast_core::dp_debug!("[peer] {tag}: idle, closing");
                        conn.close(1000, false);
                        return;
                    }
                    Ok(Err(code)) => {
                        conn.close(code, false);
                        return;
                    }
                    Ok(Ok(None)) | Ok(Ok(Some(Message::Close { .. }))) => return,
                    Ok(Ok(Some(Message::Text(text)))) => self.receive(tag, conn, &text, bye),
                    Ok(Ok(Some(Message::Ping(payload)))) => conn.push(Out::Pong(payload)),
                    Ok(Ok(Some(_))) => {}
                }
            }
        };
        let writing = self.write_loop(tag, conn, &mut writer);
        tokio::pin!(reading);
        tokio::pin!(writing);
        tokio::select! {
            _ = &mut reading => {
                // The other end is done: answer its close, if it is still there.
                conn.close(1000, false);
                let _ = tokio::time::timeout(Duration::from_millis(200), &mut writing).await;
            }
            _ = &mut writing => {
                // Closed from this end: let the other end's close arrive.
                let _ = tokio::time::timeout(Duration::from_secs(1), &mut reading).await;
            }
        }
        }
        bye
    }

    /// Send what is waiting — control frames, then `lost` if messages were
    /// dropped, then the queue — pausing past the high-water mark, until closed.
    async fn write_loop(&self, tag: &str, conn: &Arc<Conn>, writer: &mut Writer) {
        loop {
            let woken = conn.wake.notified();
            let close = *conn.close.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((code, orderly)) = close {
                if orderly {
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
                    while tokio::time::Instant::now() < deadline {
                        let batch = self.take(tag, conn);
                        if batch.is_empty() {
                            break;
                        }
                        if tokio::time::timeout_at(deadline, self.write(writer, batch)).await.map_or(true, |r| r.is_err()) {
                            break;
                        }
                    }
                    let _ = tokio::time::timeout(Duration::from_millis(500), writer.text(BYE_FRAME)).await;
                }
                writer.close(code).await;
                return;
            }
            let batch = self.take(tag, conn);
            if batch.is_empty() {
                woken.await;
                continue;
            }
            if self.write(writer, batch).await.is_err() {
                return;
            }
        }
    }

    /// What to write next, up to the high-water mark.
    fn take(&self, tag: &str, conn: &Arc<Conn>) -> Vec<Pending> {
        let mut out: Vec<Pending> = conn.control.lock().unwrap_or_else(|e| e.into_inner()).drain(..).map(Pending::Out).collect();
        let mut expired = 0;
        {
            let mut state = self.lock();
            if let Some(peer) = state.peers.get_mut(tag).filter(|p| p.active.as_ref().is_some_and(|a| a.id == conn.id)) {
                expired = expire(peer);
                if peer.lost {
                    peer.lost = false;
                    out.push(Pending::Out(Out::Text(LOST_FRAME.to_string())));
                }
                let mut bytes = 0;
                while bytes < PEER_HIGH_WATER_BYTES {
                    let Some(q) = peer.queue.pop_front() else { break };
                    peer.queue_bytes -= q.frame.len();
                    bytes += q.frame.len();
                    out.push(Pending::Msg(q.frame));
                }
            }
        }
        self.dropped("expired", expired);
        out
    }

    async fn write(&self, writer: &mut Writer, batch: Vec<Pending>) -> std::io::Result<()> {
        let mut bytes = Vec::new();
        let mut sent = 0u64;
        for item in batch {
            match item {
                Pending::Out(Out::Text(text)) => bytes.extend(writer.encode(OpCode::Text, text.as_bytes())),
                Pending::Out(Out::Pong(payload)) => bytes.extend(writer.encode(OpCode::Pong, &payload)),
                Pending::Out(Out::Ping) => bytes.extend(writer.encode(OpCode::Ping, &[])),
                Pending::Msg(frame) => {
                    bytes.extend(writer.encode(OpCode::Text, frame.as_bytes()));
                    crate::telemetry::record_peer_message("sent", frame.len());
                    sent += 1;
                }
            }
        }
        writer.send(&bytes).await?;
        self.counters.sent.fetch_add(sent, Ordering::Relaxed);
        Ok(())
    }
}

enum Pending {
    Out(Out),
    Msg(Arc<str>),
}

// ── Dialing: a WebSocket client ────────────────────────────────────────────

/// Connect to `endpoint` (`ws://` or `wss://`) and complete the upgrade:
/// the two halves and any bytes read past the response head.
async fn open(endpoint: &str) -> Result<(BoxRead, BoxWrite, Vec<u8>), String> {
    let (tls, rest) = if let Some(rest) = endpoint.strip_prefix("wss://") {
        (true, rest)
    } else if let Some(rest) = endpoint.strip_prefix("ws://") {
        (false, rest)
    } else {
        return Err("not a ws(s) URL".into());
    };
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let (host, port) = match authority.rfind(':').filter(|i| !authority[*i..].contains(']')) {
        Some(i) => (&authority[..i], authority[i + 1..].parse::<u16>().map_err(|_| "bad port".to_string())?),
        None => (authority, if tls { 443 } else { 80 }),
    };
    let host_bare = host.trim_start_matches('[').trim_end_matches(']');
    let tcp = tokio::net::TcpStream::connect((host_bare, port)).await.map_err(|e| format!("connect: {e}"))?;
    let _ = tcp.set_nodelay(true);
    let (mut r, mut w): (BoxRead, BoxWrite) = if tls {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let name = rustls::pki_types::ServerName::try_from(host_bare.to_string()).map_err(|e| e.to_string())?;
        let stream = tokio_rustls::TlsConnector::from(Arc::new(config)).connect(name, tcp).await.map_err(|e| format!("tls: {e}"))?;
        split(stream)
    } else {
        split(tcp)
    };
    let key = gatecast_core::base64::encode(&gatecast_core::messaging::random_bytes::<16>());
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {authority}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: {PEER_SUBPROTOCOL}\r\n\r\n"
    );
    w.write_all(request.as_bytes()).await.map_err(|e| e.to_string())?;
    w.flush().await.map_err(|e| e.to_string())?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let end = loop {
        if let Some(end) = buf.windows(4).position(|win| win == b"\r\n\r\n") {
            break end;
        }
        if buf.len() > 16 * 1024 {
            return Err("response head too large".into());
        }
        let n = r.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("closed during the upgrade".into());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
    let mut lines = head.split("\r\n");
    let status = lines.next().unwrap_or("");
    if status.split(' ').nth(1) != Some("101") {
        return Err(format!("refused: {status}"));
    }
    let headers: Vec<(String, String)> =
        lines.filter_map(|l| l.split_once(':')).map(|(n, v)| (n.trim().to_ascii_lowercase(), v.trim().to_string())).collect();
    let header = |name: &str| headers.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str());
    if header("sec-websocket-accept") != Some(ws::accept_key(&key).as_str()) {
        return Err("bad Sec-WebSocket-Accept".into());
    }
    if header("sec-websocket-protocol") != Some(PEER_SUBPROTOCOL) {
        return Err("no gatecast.peer.v1".into());
    }
    Ok((r, w, buf[end + 4..].to_vec()))
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    fn transport(queue_messages: u64) -> PeerTransport {
        PeerTransport::new(PeerConfig {
            urls: vec!["http://10.0.0.2:3000".into()],
            secret: Some("0123456789abcdef-secret".into()),
            queue_messages: Some(queue_messages),
            ..PeerConfig::default()
        })
        .unwrap()
    }

    fn message(n: u64, recorded: bool) -> Map {
        let text = if recorded { format!(r#"{{"n":{n},"id":"i{n}"}}"#) } else { format!(r#"{{"n":{n}}}"#) };
        gatecast_core::json::parse(&text).unwrap().as_object().unwrap().clone()
    }

    /// A started transport with a known (disconnected) peer, no plane.
    fn with_peer(t: &PeerTransport, tag: &str) {
        let ctx = TransportContext::with_callback("aaaa1111".into(), "/_/publish".into(), Arc::new(|_, _| 0));
        let _ = t.shared.run.set(Run {
            tag: instance_tag(&ctx.instance_id),
            ctx,
            prefix: "/_".into(),
            interval_ms: 5000,
            lease_ms: 15000,
            cidrs: vec!["127.0.0.0/8".into()],
        });
        t.shared.lock().peers.insert(tag.into(), Peer::new());
    }

    fn queued(t: &PeerTransport, tag: &str) -> Vec<String> {
        t.shared.lock().peers[tag].queue.iter().map(|q| q.frame.to_string()).collect()
    }

    #[test]
    fn a_full_queue_drops_the_OLDEST_and_marks_the_peer_lost() {
        let t = transport(3);
        with_peer(&t, "bbbb2222");
        for n in 1..=5 {
            t.shared.publish("room.a", &message(n, true));
        }
        let frames = queued(&t, "bbbb2222");
        assert_eq!(frames.len(), 3);
        assert!(frames[0].contains(r#""n":3"#), "{frames:?}");
        assert!(t.shared.lock().peers["bbbb2222"].lost);
        assert_eq!(t.stats().dropped_queue_full, 2);
    }

    #[test]
    fn the_byte_bound_drops_too_but_always_keeps_the_newest() {
        let t = PeerTransport::new(PeerConfig {
            urls: vec!["http://10.0.0.2:3000".into()],
            secret: Some("0123456789abcdef-secret".into()),
            queue_bytes: Some(10),
            ..PeerConfig::default()
        })
        .unwrap();
        with_peer(&t, "bbbb2222");
        t.shared.publish("room.a", &message(1, true));
        t.shared.publish("room.a", &message(2, true));
        assert_eq!(queued(&t, "bbbb2222").len(), 1);
        assert!(queued(&t, "bbbb2222")[0].contains(r#""n":2"#));
    }

    #[test]
    fn an_unrecorded_message_waits_only_for_a_peer_that_wants_it() {
        let t = transport(100);
        with_peer(&t, "bbbb2222");
        t.shared.publish("room.a", &message(1, false));
        assert!(queued(&t, "bbbb2222").is_empty());
        t.shared.lock().table.receive("bbbb2222", &decode_peer_frame(&interest_delta_frame(&["room.*".into()], &[])).unwrap());
        t.shared.publish("room.a", &message(2, false));
        t.shared.publish("other", &message(3, false));
        t.shared.publish(CLUSTER_TOPIC, &message(4, false));
        let frames = queued(&t, "bbbb2222");
        assert_eq!(frames.len(), 2, "{frames:?}");
        assert!(frames[0].contains("room.a") && frames[1].contains(CLUSTER_TOPIC));
    }

    #[test]
    fn waiting_too_long_expires_and_the_writer_sends_lost_first() {
        let t = transport(100);
        with_peer(&t, "bbbb2222");
        t.shared.publish("room.a", &message(1, true));
        {
            let mut state = t.shared.lock();
            let peer = state.peers.get_mut("bbbb2222").unwrap();
            peer.queue[0].at = Instant::now() - Duration::from_millis(PEER_QUEUE_MAX_AGE_MS + 1);
        }
        t.shared.publish("room.a", &message(2, true));
        let conn = Arc::new(Conn {
            id: 7,
            dialer: "aaaa1111".into(),
            wake: Notify::new(),
            control: Mutex::new(VecDeque::new()),
            close: Mutex::new(None),
            replaced: AtomicBool::new(false),
        });
        t.shared.lock().peers.get_mut("bbbb2222").unwrap().active = Some(Arc::clone(&conn));
        let batch = t.shared.take("bbbb2222", &conn);
        let texts: Vec<String> = batch
            .into_iter()
            .map(|p| match p {
                Pending::Out(Out::Text(t)) => t,
                Pending::Msg(m) => m.to_string(),
                Pending::Out(Out::Pong(_)) => "pong".into(),
                Pending::Out(Out::Ping) => "ping".into(),
            })
            .collect();
        assert_eq!(texts.len(), 2);
        assert_eq!(texts[0], LOST_FRAME);
        assert!(texts[1].contains(r#""n":2"#));
        assert_eq!(t.stats().dropped_expired, 1);
    }

    #[test]
    fn a_stopped_or_unstarted_transport_queues_nothing() {
        let t = transport(100);
        t.shared.publish("room.a", &message(1, true));
        assert!(t.shared.lock().peers.is_empty());
    }
}
