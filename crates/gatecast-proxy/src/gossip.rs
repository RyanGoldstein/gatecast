//! The gossip layer (docs/GOSSIP.md): the cluster's membership and failure
//! detection over unicast UDP, SWIM-style. ⇄ TypeScript `gossip.ts`; the
//! rules are `gatecast_core::gossip`'s.
//!
//! One UDP socket (IPv4) on `port`. Each period one member is probed; a member
//! that stops answering becomes suspect, then dead; membership changes ride on
//! the probes. Joining takes one seed. What it learns feeds the cluster's
//! registry (docs/CLUSTER.md) — so with gossip on the transport carries no
//! `hello` — and, with the peer transport, the addresses peers are dialed at
//! and the interest digests that spare full interest lists
//! (docs/PEER-TRANSPORT.md).
//!
//! ⚠ Every datagram is signed with the fleet secret and checked before it is
//! read (networks, size, signature, timestamp, sequence number); a bad one is
//! dropped and counted, never answered. No answer is larger than what it
//! answers.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use gatecast_core::cluster::ClusterRegistry;
use gatecast_core::gossip::{
    encode_gossip, is_ipv4, GossipEvent, GossipInbox, GossipMachine, GossipMachineOptions, GossipOut, GossipSettings, MemberRecord,
    MemberState, GOSSIP_RESOLVE_PERIODS,
};
use tokio::net::UdpSocket;
use tokio::sync::{watch, Notify};

use crate::pubsub::peer::PeerHandle;

/// Resolves a seed's host to IPv4 addresses. Replaceable for tests ([`Gossip::with_lookup`]).
pub type GossipLookup = Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Vec<String>> + Send>> + Send + Sync>;

fn default_lookup() -> GossipLookup {
    Arc::new(|host: String| {
        Box::pin(async move {
            match tokio::net::lookup_host((host.as_str(), 0)).await {
                Ok(found) => found.filter(|a| a.is_ipv4()).map(|a| a.ip().to_string()).collect(),
                Err(err) => {
                    gatecast_core::dp_debug!("[gossip] dns {host}: {err}");
                    Vec::new()
                }
            }
        })
    })
}

/// What gossip has seen — for tests and diagnostics. ⇄ TypeScript `GossipStats`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GossipStats {
    /// This instance's own record.
    pub self_record: MemberRecord,
    /// Every member known, by tag.
    pub members: Vec<MemberRecord>,
    pub sent: u64,
    pub received: u64,
    /// Datagrams dropped, by reason.
    pub dropped: BTreeMap<&'static str, u64>,
    pub suspicions: u64,
    pub deaths: u64,
    pub refutations: u64,
}

#[derive(Default)]
struct Counts {
    sent: u64,
    received: u64,
    dropped: BTreeMap<&'static str, u64>,
    suspicions: u64,
    deaths: u64,
    refutations: u64,
    /// Members by state, as last reported to the metric.
    states: [i64; 4],
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// The gossip layer of one instance. ⇄ TypeScript `Gossip`.
pub struct Gossip {
    settings: GossipSettings,
    base: Option<String>,
    registry: Arc<Mutex<ClusterRegistry>>,
    machine: Mutex<GossipMachine>,
    inbox: Mutex<GossipInbox>,
    lookup: Mutex<GossipLookup>,
    socket: OnceLock<Arc<UdpSocket>>,
    peer: Mutex<Option<PeerHandle>>,
    counts: Mutex<Counts>,
    running: AtomicBool,
    stopped: AtomicBool,
    /// Something may be due sooner (a datagram arrived).
    wake: Arc<Notify>,
    stop: watch::Sender<bool>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for Gossip {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gossip").field("port", &self.port()).finish()
    }
}

impl Gossip {
    /// `tag`: this instance's (the cluster's); `base`: where others reach it;
    /// `registry`: the cluster's, fed with what gossip learns.
    pub fn new(tag: &str, base: Option<&str>, settings: GossipSettings, registry: Arc<Mutex<ClusterRegistry>>) -> Self {
        let b = gatecast_core::messaging::random_bytes::<4>();
        let now = now_ms();
        let machine = GossipMachine::new(GossipMachineOptions {
            tag: tag.to_string(),
            base: base.map(str::to_string),
            interval_ms: settings.interval_ms,
            seed: u32::from_le_bytes(b),
            // Above any number an earlier life of this tag can have reached.
            seq: now * 1000,
            now,
        });
        Gossip {
            inbox: Mutex::new(GossipInbox::new(&settings.secret, &settings.cidrs)),
            base: base.map(str::to_string),
            settings,
            registry,
            machine: Mutex::new(machine),
            lookup: Mutex::new(default_lookup()),
            socket: OnceLock::new(),
            peer: Mutex::new(None),
            counts: Mutex::new(Counts::default()),
            running: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            wake: Arc::new(Notify::new()),
            stop: watch::channel(false).0,
            tasks: Mutex::new(Vec::new()),
        }
    }

    /// Resolve seed hosts with `lookup` instead (tests): it returns IPv4 addresses.
    pub fn with_lookup(self, lookup: GossipLookup) -> Self {
        *self.lookup.lock().unwrap_or_else(|e| e.into_inner()) = lookup;
        self
    }

    /// The UDP port it listens on, once bound.
    pub fn port(&self) -> Option<u16> {
        self.socket.get().and_then(|s| s.local_addr().ok()).map(|a| a.port())
    }

    /// Bind the socket (so a port in use fails startup).
    pub async fn bind(&self) -> Result<u16, String> {
        if let Some(port) = self.port() {
            return Ok(port);
        }
        let socket = UdpSocket::bind(("0.0.0.0", self.settings.port)).await.map_err(|err| format!("gossip: cannot bind udp/{}: {err}", self.settings.port))?;
        let port = socket.local_addr().map(|a| a.port()).unwrap_or(self.settings.port);
        let _ = self.socket.set(Arc::new(socket));
        Ok(port)
    }

    /// Join: resolve the seeds, then run the protocol. `peer`: the peer
    /// transport, when it runs — gossip tells it members and interest digests.
    pub async fn start(self: &Arc<Self>, peer: Option<PeerHandle>) -> Result<(), String> {
        if self.running.load(Ordering::Relaxed) || self.stopped.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.bind().await?;
        self.running.store(true, Ordering::Relaxed);
        if let Some(peer) = &peer {
            peer.use_gossip();
        }
        *self.peer.lock().unwrap_or_else(|e| e.into_inner()) = peer;
        self.adjust_counts();
        self.resolve_seeds().await;
        if self.base.is_none() {
            gatecast_core::dp_warn!("gatecast: gossip: no callbackBaseUrl — members know this instance, but cannot reach it");
        }
        let seeds = self.settings.seeds.len();
        gatecast_core::dp_info!(
            "gatecast: gossip: on (udp/{}, {seeds} seed{}, every {} ms)",
            self.port().unwrap_or(0),
            if seeds == 1 { "" } else { "s" },
            self.settings.interval_ms
        );
        let socket = Arc::clone(self.socket.get().expect("bound above"));
        // Datagrams in.
        let weak = Arc::downgrade(self);
        let mut stop = self.stop.subscribe();
        self.track(tokio::spawn(async move {
            // Big enough to see an oversize datagram whole, and count it.
            let mut buf = vec![0u8; 65_536];
            loop {
                let got = tokio::select! {
                    got = socket.recv_from(&mut buf) => got,
                    _ = stop.changed() => return,
                };
                let Some(gossip) = weak.upgrade() else { return };
                match got {
                    Ok((n, from)) => gossip.datagram(&buf[..n], from),
                    Err(err) => gatecast_core::dp_debug!("[gossip] socket: {err}"),
                }
            }
        }));
        // The protocol's clock.
        let weak = Arc::downgrade(self);
        let mut stop = self.stop.subscribe();
        self.track(tokio::spawn(async move {
            let mut due = true;
            loop {
                let Some(gossip) = weak.upgrade() else { return };
                if due {
                    gossip.poll();
                }
                let wait = {
                    let now = now_ms();
                    gossip.machine().next_wake(now).saturating_sub(now)
                };
                if wait == 0 {
                    due = true;
                    drop(gossip);
                    tokio::task::yield_now().await;
                    continue;
                }
                // A datagram since the wait was computed leaves a permit: it is computed again at once.
                let wake = Arc::clone(&gossip.wake);
                drop(gossip);
                due = tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(wait)) => true,
                    // Something may be due sooner: wait again, from the machine's new next wake.
                    _ = wake.notified() => false,
                    _ = stop.changed() => return,
                };
            }
        }));
        // Seeds resolved again now and then (a DNS name's answer changes).
        let weak = Arc::downgrade(self);
        let mut stop = self.stop.subscribe();
        let every = Duration::from_millis((GOSSIP_RESOLVE_PERIODS * self.settings.interval_ms).max(1));
        self.track(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(every) => {}
                    _ = stop.changed() => return,
                }
                let Some(gossip) = weak.upgrade() else { return };
                gossip.resolve_seeds().await;
            }
        }));
        Ok(())
    }

    /// Stop. `leave`: every member is told directly, so it is not suspected;
    /// without it this is a crash, as far as the others can tell.
    pub async fn stop(&self, leave: bool) {
        if self.stopped.swap(true, Ordering::Relaxed) {
            return;
        }
        let was_running = self.running.swap(false, Ordering::Relaxed);
        let _ = self.stop.send(true);
        if let (Some(socket), true, true) = (self.socket.get(), was_running, leave) {
            let outs = self.machine().leave(now_ms());
            for out in outs {
                self.send_now(socket, &out).await;
            }
        }
        {
            let mut counts = self.counts();
            for (i, st) in MemberState::ALL.iter().enumerate() {
                crate::telemetry::record_gossip_members(st.as_str(), -counts.states[i]);
                counts.states[i] = 0;
            }
        }
        for task in self.tasks.lock().unwrap_or_else(|e| e.into_inner()).drain(..) {
            task.abort();
        }
    }

    /// What gossip has seen.
    pub fn stats(&self) -> GossipStats {
        let (self_record, members) = {
            let machine = self.machine();
            (machine.self_record(), machine.list())
        };
        let c = self.counts();
        GossipStats {
            self_record,
            members,
            sent: c.sent,
            received: c.received,
            dropped: c.dropped.clone(),
            suspicions: c.suspicions,
            deaths: c.deaths,
            refutations: c.refutations,
        }
    }

    // ── The protocol ───────────────────────────────────────────────────────

    fn machine(&self) -> std::sync::MutexGuard<'_, GossipMachine> {
        self.machine.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn counts(&self) -> std::sync::MutexGuard<'_, Counts> {
        self.counts.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn track(&self, task: tokio::task::JoinHandle<()>) {
        self.tasks.lock().unwrap_or_else(|e| e.into_inner()).push(task);
    }

    fn peer(&self) -> Option<PeerHandle> {
        self.peer.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    async fn resolve_seeds(&self) {
        let lookup = self.lookup.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut found: Vec<String> = Vec::new();
        for seed in &self.settings.seeds {
            let Some((host, port)) = seed.rsplit_once(':') else { continue };
            let addresses = if is_ipv4(host) { vec![host.to_string()] } else { lookup(host.to_string()).await };
            for address in addresses {
                let addr = format!("{address}:{port}");
                if is_ipv4(&address) && !found.contains(&addr) {
                    found.push(addr);
                }
            }
        }
        if self.stopped.load(Ordering::Relaxed) {
            return;
        }
        self.machine().set_seeds(&found);
    }

    fn poll(&self) {
        if !self.running.load(Ordering::Relaxed) {
            return;
        }
        let now = now_ms();
        let peer = self.peer();
        let (outs, events, members) = {
            let mut machine = self.machine();
            if let Some(peer) = &peer {
                let (version, hash) = peer.interest_digest();
                machine.set_digest(version, Some(&hash));
            }
            let outs = machine.poll(now);
            (outs, machine.take_events(), machine.list())
        };
        self.dispatch(outs);
        self.settle(events, &members, now);
        // What gossip knows, fresh: the registry's entries and the peers' targets last a lease.
        let mut registry = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        for m in members.iter().filter(|m| m.st.live()) {
            registry.heard(&m.i, m.b.as_deref(), now);
        }
        drop(registry);
        if let Some(peer) = &peer {
            for m in members.iter().filter(|m| m.st.live()) {
                if let Some(base) = &m.b {
                    peer.discovered(base);
                }
                peer.peer_digest(&m.i, m.v, m.h.as_deref());
            }
        }
    }

    fn datagram(&self, bytes: &[u8], from: SocketAddr) {
        if !self.running.load(Ordering::Relaxed) {
            return;
        }
        let now = now_ms();
        let ip = from.ip().to_string();
        let accepted = self.inbox.lock().unwrap_or_else(|e| e.into_inner()).accept(bytes, &ip, now);
        let body = match accepted {
            Ok(body) => body,
            Err(reject) => {
                *self.counts().dropped.entry(reject.as_str()).or_insert(0) += 1;
                crate::telemetry::record_gossip_dropped(reject.as_str());
                gatecast_core::dp_debug!("[gossip] dropped a datagram from {ip}: {}", reject.as_str());
                return;
            }
        };
        self.counts().received += 1;
        crate::telemetry::record_gossip_datagram("received", body.k.as_str());
        let (outs, events, members) = {
            let mut machine = self.machine();
            let outs = machine.receive(now, &format!("{ip}:{}", from.port()), &body, bytes.len());
            (outs, machine.take_events(), machine.list())
        };
        self.dispatch(outs);
        self.settle(events, &members, now);
        // Something may be due sooner (a member learned, a probe answered).
        self.wake.notify_one();
    }

    fn dispatch(&self, outs: Vec<GossipOut>) {
        let Some(socket) = self.socket.get() else { return };
        for out in outs {
            let Ok(to) = out.to.parse::<SocketAddr>() else { continue };
            let datagram = encode_gossip(&self.settings.secret, &out.body, out.pad);
            match socket.try_send_to(&datagram, to) {
                Ok(_) => self.sent(out.body.k.as_str()),
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    // The socket's buffer is full: send when it drains.
                    let socket = Arc::clone(socket);
                    let kind = out.body.k.as_str();
                    tokio::spawn(async move {
                        if socket.send_to(&datagram, to).await.is_ok() {
                            crate::telemetry::record_gossip_datagram("sent", kind);
                        }
                    });
                }
                Err(err) => gatecast_core::dp_debug!("[gossip] send to {}: {err}", out.to),
            }
        }
    }

    async fn send_now(&self, socket: &UdpSocket, out: &GossipOut) {
        let Ok(to) = out.to.parse::<SocketAddr>() else { return };
        let datagram = encode_gossip(&self.settings.secret, &out.body, out.pad);
        match tokio::time::timeout(Duration::from_millis(200), socket.send_to(&datagram, to)).await {
            Ok(Ok(_)) => self.sent(out.body.k.as_str()),
            Ok(Err(err)) => gatecast_core::dp_debug!("[gossip] send to {}: {err}", out.to),
            Err(_) => {}
        }
    }

    fn sent(&self, kind: &'static str) {
        self.counts().sent += 1;
        crate::telemetry::record_gossip_datagram("sent", kind);
    }

    /// Events into logs, metrics and the registry; members by state counted again.
    fn settle(&self, events: Vec<GossipEvent>, members: &[MemberRecord], now: u64) {
        for event in events {
            self.note(event, members, now);
        }
        self.adjust_counts();
    }

    fn note(&self, event: GossipEvent, members: &[MemberRecord], now: u64) {
        let (tag, from, to) = match event {
            GossipEvent::Refuted { incarnation } => {
                self.counts().refutations += 1;
                crate::telemetry::record_gossip_refutation();
                gatecast_core::dp_info!("gatecast: gossip: refuted a suspicion of this instance (incarnation {incarnation})");
                return;
            }
            GossipEvent::State { tag, from, to } => (tag, from, to),
        };
        let member = members.iter().find(|m| m.i == tag);
        if to == Some(MemberState::Suspect) {
            self.counts().suspicions += 1;
            crate::telemetry::record_gossip_suspicion();
        }
        if to == Some(MemberState::Dead) {
            self.counts().deaths += 1;
            crate::telemetry::record_gossip_death();
        }
        match (from, to) {
            (None, _) => gatecast_core::dp_info!(
                "gatecast: gossip: {tag} joined ({})",
                member.and_then(|m| m.b.as_deref()).unwrap_or("no callbackBaseUrl")
            ),
            (_, None) => gatecast_core::dp_debug!("[gossip] {tag} forgotten"),
            (_, Some(MemberState::Alive)) => gatecast_core::dp_info!("gatecast: gossip: {tag} is alive again"),
            (_, Some(MemberState::Left)) => gatecast_core::dp_info!("gatecast: gossip: {tag} left"),
            (_, Some(st)) => gatecast_core::dp_info!("gatecast: gossip: {tag} is {}", st.as_str()),
        }
        let mut registry = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        if let (None, Some(_), Some(member)) = (from, to, member) {
            registry.heard(&tag, member.b.as_deref(), now);
        }
        if matches!(to, None | Some(MemberState::Dead) | Some(MemberState::Left)) {
            registry.forget(&tag);
        }
    }

    fn adjust_counts(&self) {
        if self.stopped.load(Ordering::Relaxed) {
            return;
        }
        let mut next = [0i64; 4];
        let index = |st: MemberState| MemberState::ALL.iter().position(|s| *s == st).unwrap_or(0);
        next[index(MemberState::Alive)] = 1; // this instance
        for m in self.machine().list() {
            next[index(m.st)] += 1;
        }
        let mut counts = self.counts();
        for (i, st) in MemberState::ALL.iter().enumerate() {
            crate::telemetry::record_gossip_members(st.as_str(), next[i] - counts.states[i]);
            counts.states[i] = next[i];
        }
    }
}
