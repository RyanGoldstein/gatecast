//! The peer transport (docs/PEER-TRANSPORT.md), live: in-process gateways on
//! 127.0.0.1 connected to each other over `{prefix}/peer` — delivery by
//! interest, hellos, reconnects, a partition healing, a slow peer's queue,
//! DNS changes, the handshake's refusals, leadership and replay across
//! instances with no broker and no Redis.

#![allow(non_snake_case)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::connections::Transport;
use gatecast_core::json::Value;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::peer::{auth_frame, decode_peer_frame, interest_frames, PeerConfig, PeerFrame, PEER_SUBPROTOCOL};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_core::ws::{self, Decoded, Message, OpCode, WsLimits};
use gatecast_proxy::cluster::Cluster;
use gatecast_proxy::control::{Admission, ControlPlane};
use gatecast_proxy::leadership::{Leadership, LeadershipMode};
use gatecast_proxy::pubsub::peer::{Lookup, PeerTransport};
use gatecast_proxy::pubsub::{PubSubTransport, TransportContext};
use gatecast_proxy::{Backend, DrainOptions, HttpServer, ProxyConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

const SECRET: &str = "a-test-secret-of-some-length";

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

async fn until<F: std::future::Future<Output = bool>>(what: &str, check: impl Fn() -> F) {
    within(what, 10_000, check).await
}

/// As `until`, in at most `ms` — shorter than the 5 s between full interest
/// lists, so only a delta can make it.
async fn within<F: std::future::Future<Output = bool>>(what: &str, ms: u64, check: impl Fn() -> F) {
    for _ in 0..ms / 25 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for: {what}");
}

fn map(text: &str) -> gatecast_core::json::Map {
    gatecast_core::json::parse(text).unwrap().as_object().unwrap().clone()
}

#[derive(Clone)]
struct Opts {
    port: Option<u16>,
    urls: Vec<String>,
    dns: Option<String>,
    lookup: Option<Lookup>,
    secret: String,
    cidrs: Option<String>,
    internal_cidrs: Vec<String>,
    trusted: bool,
    queue_messages: Option<u64>,
    cluster: bool,
    replay: Option<&'static str>,
    replay_redis: Option<String>,
    leadership: Option<&'static str>,
    /// Gossip finds the others: `dns` and `urls` optional.
    gossip: bool,
}

impl Default for Opts {
    fn default() -> Self {
        Opts {
            port: None,
            urls: Vec::new(),
            dns: None,
            lookup: None,
            secret: SECRET.into(),
            cidrs: None,
            internal_cidrs: vec!["127.0.0.0/8".into()],
            trusted: false,
            queue_messages: None,
            cluster: false,
            replay: None,
            replay_redis: None,
            leadership: None,
            gossip: false,
        }
    }
}

struct Node {
    port: u16,
    base: String,
    plane: Arc<ControlPlane>,
    peer: Arc<PeerTransport>,
    ctx: TransportContext,
    cluster: Option<Arc<Cluster>>,
    leadership: Option<Arc<Leadership>>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Node {
    fn tag(&self) -> String {
        self.peer.tag().unwrap()
    }

    fn connect(&self, id: &str) -> mpsc::UnboundedReceiver<Bytes> {
        self.plane.open_admitted(id.into(), Transport::WebSocket, Admission { route: "all".into(), ..Admission::default() })
    }

    async fn stop(mut self) {
        if let Some(l) = &self.leadership {
            l.stop().await;
        }
        self.peer.stop(&self.ctx).await;
        if let Some(c) = &self.cluster {
            c.stop().await;
        }
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn policy(route: Route, trusted: bool) -> PolicySet {
    let mut surface = gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["publish".into(), "callback".into(), "message".into()]);
    surface.trusted = trusted;
    PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: vec![surface],
        default_method: None,
    }
}

async fn start(opts: Opts) -> Result<Node, String> {
    let port = opts.port.unwrap_or_else(free_port);
    let base = format!("http://127.0.0.1:{port}");
    let mut route = Route::new("all", ShouldHandle::path("/"));
    route.messaging = true;
    route.replay = opts.replay.and_then(gatecast_core::json::parse);
    route.leadership = opts.leadership.and_then(gatecast_core::json::parse);
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(policy(route.clone(), opts.trusted)));
    let plane = Arc::new(ControlPlane::new(gatecast_core::messaging::random_secret(), "/_proxy"));
    config.control = Some(Arc::clone(&plane));
    config.internal_cidrs = gatecast_core::net::expand_rules(&opts.internal_cidrs);
    config.callback_base_url = Some(base.clone());
    if opts.replay.is_some() {
        let redis = opts.replay_redis.as_deref().map(|url| (url, None));
        plane.set_replay(gatecast_proxy::replay::Replay::from_routes(&[route.clone()], plane.instance_id(), redis).unwrap());
    }
    let mut peer = PeerTransport::new(PeerConfig {
        dns: opts.dns.clone(),
        urls: opts.urls.clone(),
        secret: Some(opts.secret.clone()),
        resolve_interval_ms: Some(100),
        cidrs: opts.cidrs.clone(),
        queue_messages: opts.queue_messages,
        queue_bytes: None,
        gossip: opts.gossip,
    })?;
    if let Some(lookup) = opts.lookup.clone() {
        peer = peer.with_lookup(lookup);
    }
    let peer = Arc::new(peer);
    let ctx = plane.attach_transport(Arc::clone(&peer) as Arc<dyn PubSubTransport>);
    let cluster = opts.cluster.then(|| {
        let cluster = plane.enable_cluster(Some(&base), None);
        cluster.set_timing(100, 1000);
        cluster
    });
    let leadership = match (opts.leadership, cluster.as_ref()) {
        (Some(option), Some(cluster)) => {
            let mut r = Route::new("all", ShouldHandle::path("/"));
            r.leadership = gatecast_core::json::parse(option);
            let rules = gatecast_core::leadership::LeadershipRules::from_routes(&[r]).unwrap();
            let leadership = Leadership::new(&plane, rules, Arc::clone(cluster), None);
            plane.set_leadership(Arc::clone(&leadership));
            Some(leadership)
        }
        _ => None,
    };
    let server = HttpServer::bind(format!("127.0.0.1:{port}").parse().unwrap(), config).await.map_err(|e| e.to_string())?;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(server.serve_with_drain(
        async move {
            let _ = rx.await;
        },
        DrainOptions::immediate(),
    ));
    peer.start(&ctx).await?;
    if let Some(cluster) = &cluster {
        cluster.start().await;
    }
    if let Some(l) = &leadership {
        assert_eq!(l.mode(), LeadershipMode::Transport);
        l.start();
    }
    Ok(Node { port, base, plane, peer, ctx, cluster, leadership, shutdown: Some(tx) })
}

/// Three gateways, each dialing the other two.
async fn mesh(opts: Opts) -> (Node, Node, Node) {
    let ports = [free_port(), free_port(), free_port()];
    let url = |p: u16| format!("http://127.0.0.1:{p}");
    let node = |me: usize| {
        let mut o = opts.clone();
        o.port = Some(ports[me]);
        o.urls = ports.iter().enumerate().filter(|(i, _)| *i != me).map(|(_, p)| url(*p)).collect();
        o
    };
    let a = start(node(0)).await.unwrap();
    let b = start(node(1)).await.unwrap();
    let c = start(node(2)).await.unwrap();
    for n in [&a, &b, &c] {
        let peer = Arc::clone(&n.peer);
        until("a full mesh", || {
            let peer = Arc::clone(&peer);
            async move { peer.stats().connected.len() == 2 }
        })
        .await;
    }
    (a, b, c)
}

/// The frames pushed to a connection whose text contains `needle`.
fn pushed(rx: &mut mpsc::UnboundedReceiver<Bytes>, needle: &str) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        let text = String::from_utf8(frame.to_vec()).unwrap();
        if text.contains(needle) {
            out.push(text);
        }
    }
    out
}

async fn received(rx: &mut mpsc::UnboundedReceiver<Bytes>, needle: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let frame = tokio::time::timeout_at(deadline, rx.recv()).await.expect("timed out").expect("closed");
        let text = String::from_utf8(frame.to_vec()).unwrap();
        if text.contains(needle) {
            return text;
        }
    }
}

fn stats_of(n: &Node) -> gatecast_proxy::pubsub::peer::PeerStats {
    n.peer.stats()
}

// ── Delivery ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_message_published_on_A_reaches_a_subscriber_on_C_and_only_the_peers_that_want_it() {
    let (a, b, c) = mesh(Opts::default()).await;
    // One connection per pair, and it stays: no churn between duplicates.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for n in [&a, &b, &c] {
        assert_eq!(stats_of(n).connected.len(), 2);
        assert_eq!(stats_of(n).reconnects, 0, "a stable mesh");
    }
    let _p = a.connect("p");
    let mut s = c.connect("s");
    c.plane.subscribe_action("s", "room.*", None).await;
    within("A knows C wants room.* (a delta)", 2_000, || async { stats_of(&a).interest >= 1 }).await;
    let sent_before = stats_of(&a).sent;
    a.plane.publish_action("p", "room.1", None, &map(r#"{"topic":"room.1","n":1}"#)).await;
    assert!(received(&mut s, r#""n":1"#).await.contains("room.1"));
    until("sent once", || async { stats_of(&a).sent == sent_before + 1 }).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(stats_of(&a).sent, sent_before + 1, "only C wanted it");
    assert_eq!(stats_of(&b).received, 0, "B has no subscriber for it");

    // Unsubscribed: the delta reaches A at once; nothing is sent.
    c.plane.unsubscribe_action("s", "room.*", None).await;
    within("A forgot C's interest (a delta)", 2_000, || async { stats_of(&a).interest == 0 }).await;
    a.plane.publish_action("p", "room.1", None, &map(r#"{"topic":"room.1","n":2}"#)).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(stats_of(&a).sent, sent_before + 1);

    // A topic handler is interest too.
    let got = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = Arc::clone(&got);
    c.plane.on_topic(
        Some("alerts.*"),
        Arc::new(move |topic, _message| {
            let sink = Arc::clone(&sink);
            Box::pin(async move { sink.lock().unwrap().push(topic) })
        }),
    );
    until("A knows C's handler", || async { stats_of(&a).interest >= 1 }).await;
    a.plane.publish_action("p", "alerts.x", None, &map(r#"{"topic":"alerts.x"}"#)).await;
    until("C's handler ran", || {
        let got = Arc::clone(&got);
        async move { got.lock().unwrap().as_slice() == ["alerts.x"] }
    })
    .await;
    assert!(pushed(&mut s, "room.1").is_empty());
    for n in [a, b, c] {
        n.stop().await;
    }
}

#[tokio::test]
async fn hellos_flow_over_the_peers_and_name_more_of_them_to_dial() {
    // B knows only A; C knows only B. B learns C from C's hello, and dials it.
    let (pa, pb, pc) = (free_port(), free_port(), free_port());
    let url = |p: u16| format!("http://127.0.0.1:{p}");
    let a = start(Opts { port: Some(pa), urls: vec![url(pb)], cluster: true, ..Opts::default() }).await.unwrap();
    let b = start(Opts { port: Some(pb), urls: vec![url(pa)], cluster: true, ..Opts::default() }).await.unwrap();
    let c = start(Opts { port: Some(pc), urls: vec![url(pb)], cluster: true, ..Opts::default() }).await.unwrap();
    until("B dials C's hello base", || async { stats_of(&b).targets.contains(&url(pc)) }).await;
    let (b_cluster, c_tag) = (b.cluster.clone().unwrap(), c.tag());
    until("B's registry knows C", || {
        let (b_cluster, c_tag) = (Arc::clone(&b_cluster), c_tag.clone());
        async move { b_cluster.base_known(&c_tag).is_some() }
    })
    .await;
    assert_eq!(b_cluster.base_known(&c.tag()), Some(url(pc)));
    assert_eq!(b.cluster.as_ref().unwrap().base_known(&a.tag()), Some(url(pa)));
    for n in [a, b, c] {
        n.stop().await;
    }
}

#[tokio::test]
async fn with_gossip_a_view_not_matching_the_digest_asks_for_the_full_list_once() {
    // Gossip carries the digests (docs/GOSSIP.md): no full list every interval,
    // and a `sync` only for a view that does not match.
    let (pa, pb) = (free_port(), free_port());
    let url = |p: u16| format!("http://127.0.0.1:{p}");
    let a = start(Opts { port: Some(pa), urls: vec![url(pb)], cluster: true, ..Opts::default() }).await.unwrap();
    let b = start(Opts { port: Some(pb), cluster: true, gossip: true, ..Opts::default() }).await.unwrap();
    a.peer.handle().use_gossip();
    b.peer.handle().use_gossip();
    until("connected", || async { stats_of(&a).connected.len() == 1 }).await;
    let _s = b.connect("s");
    b.plane.subscribe_action("s", "room.*", None).await;
    within("A knows B's interest (a delta)", 2_000, || async { stats_of(&a).interest == 1 }).await;
    // B's digest as gossip would carry it: A's view matches, nothing is asked.
    let (version, hash) = b.peer.handle().interest_digest();
    assert_eq!(hash, gatecast_core::gossip::interest_hash(&["room.*"]));
    a.peer.handle().peer_digest(&b.tag(), version, Some(&hash));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(stats_of(&a).syncs, 0, "a matching view asks for nothing");
    // A digest A's view does not match (a delta lost, say): after two intervals, one `sync`.
    a.peer.handle().peer_digest(&b.tag(), version + 1, Some(&gatecast_core::gossip::interest_hash(&["room.*", "other"])));
    until("A asked B for its full list", || async { stats_of(&a).syncs >= 1 }).await;
    // The connection stays up on pings alone.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(stats_of(&a).connected.len(), 1);
    assert_eq!(stats_of(&a).reconnects, 0);
    for n in [a, b] {
        n.stop().await;
    }
}

#[tokio::test]
async fn a_restarted_peer_is_reconnected_and_gets_messages_again() {
    let (pa, pb) = (free_port(), free_port());
    let url = |p: u16| format!("http://127.0.0.1:{p}");
    let a = start(Opts { port: Some(pa), urls: vec![url(pb)], ..Opts::default() }).await.unwrap();
    let b = start(Opts { port: Some(pb), urls: vec![url(pa)], ..Opts::default() }).await.unwrap();
    until("connected", || async { stats_of(&a).connected == [b.tag()] }).await;
    b.stop().await;
    until("A noticed", || async { stats_of(&a).connected.is_empty() }).await;

    let b2 = start(Opts { port: Some(pb), urls: vec![url(pa)], ..Opts::default() }).await.unwrap();
    until("A reconnected to the new B", || async { stats_of(&a).connected == [b2.tag()] }).await;
    let _p = a.connect("p");
    let mut s = b2.connect("s");
    b2.plane.subscribe_action("s", "room.1", None).await;
    until("A knows B2 wants room.1", || async { stats_of(&a).interest >= 1 }).await;
    a.plane.publish_action("p", "room.1", None, &map(r#"{"topic":"room.1","n":7}"#)).await;
    received(&mut s, r#""n":7"#).await;
    a.stop().await;
    b2.stop().await;
}

/// Bytes between two ends, cut and healed at will (a network partition).
struct Relay {
    base: String,
    open: Arc<AtomicBool>,
    links: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl Relay {
    async fn to(target: SocketAddr) -> Relay {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let open = Arc::new(AtomicBool::new(true));
        let links: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>> = Arc::default();
        let (o, l) = (Arc::clone(&open), Arc::clone(&links));
        tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else { return };
                if !o.load(Ordering::SeqCst) {
                    continue;
                }
                let link = tokio::spawn(async move {
                    if let Ok(mut outbound) = TcpStream::connect(target).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                });
                l.lock().unwrap().push(link);
            }
        });
        Relay { base, open, links }
    }

    fn cut(&self) {
        self.open.store(false, Ordering::SeqCst);
        for link in self.links.lock().unwrap().drain(..) {
            link.abort();
        }
    }

    fn heal(&self) {
        self.open.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn a_partition_heals_the_same_peer_reconnects_and_both_note_a_replay_hole() {
    let pb = free_port();
    let relay = Relay::to(format!("127.0.0.1:{pb}").parse().unwrap()).await;
    let dead = format!("http://127.0.0.1:{}", free_port());
    let replay = Some(r#"{"maxMessages":10}"#);
    let a = start(Opts { urls: vec![relay.base.clone()], replay, ..Opts::default() }).await.unwrap();
    let b = start(Opts { port: Some(pb), urls: vec![dead], replay, ..Opts::default() }).await.unwrap();
    until("connected through the relay", || async { stats_of(&a).connected == [b.tag()] }).await;
    let (a_whole, b_whole) = (a.plane.replay().unwrap().whole_from(), b.plane.replay().unwrap().whole_from());
    tokio::time::sleep(Duration::from_millis(20)).await;

    relay.cut();
    until("both ends noticed", || async { stats_of(&a).connected.is_empty() && stats_of(&b).connected.is_empty() }).await;
    assert!(a.plane.replay().unwrap().whole_from() > a_whole, "lost without bye: a hole");
    assert!(b.plane.replay().unwrap().whole_from() > b_whole, "lost without bye: a hole");
    relay.heal();
    until("healed", || async { stats_of(&a).connected == [b.tag()] }).await;
    assert!(stats_of(&a).reconnects >= 1);
    assert!(stats_of(&b).reconnects >= 1);

    // And an orderly stop is no hole.
    let before = a.plane.replay().unwrap().whole_from();
    tokio::time::sleep(Duration::from_millis(20)).await;
    b.stop().await;
    until("A noticed", || async { stats_of(&a).connected.is_empty() }).await;
    assert_eq!(a.plane.replay().unwrap().whole_from(), before, "bye: no hole");
    a.stop().await;
}

// ── A raw peer, to misbehave ───────────────────────────────────────────────

/// Open `{prefix}/peer` as a WebSocket client: the status line and the stream.
async fn raw_upgrade(port: u16, protocol: &str) -> (String, TcpStream, Vec<u8>) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let request = format!(
        "GET /_proxy/peer HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: {protocol}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let end = loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break end;
        }
        let n = stream.read(&mut chunk).await.unwrap();
        assert!(n > 0, "closed during the upgrade");
        buf.extend_from_slice(&chunk[..n]);
    };
    let status = String::from_utf8_lossy(&buf[..end]).lines().next().unwrap_or("").to_string();
    let rest = buf[end + 4..].to_vec();
    (status, stream, rest)
}

struct Raw {
    stream: TcpStream,
    buf: Vec<u8>,
    /// Reading as a client (frames from a server, unmasked) or as a server.
    client: bool,
}

impl Raw {
    async fn next(&mut self) -> Option<Message> {
        let limits = WsLimits { max_frame: 64 << 20, max_message: 64 << 20 };
        let mut assembler = ws::Assembler::new(limits);
        loop {
            let decoded = if self.client { ws::decode_server_frame(&self.buf, &limits) } else { ws::decode_frame(&self.buf, &limits) };
            match decoded {
                Decoded::Frame { frame, consumed } => {
                    self.buf.drain(..consumed);
                    if let Ok(Some(message)) = assembler.accept(frame) {
                        return Some(message);
                    }
                }
                Decoded::Error(e) => panic!("protocol error {e}"),
                Decoded::Incomplete => {
                    let mut chunk = vec![0u8; 256 * 1024];
                    let n = tokio::time::timeout(Duration::from_secs(10), self.stream.read(&mut chunk)).await.ok()?.ok()?;
                    if n == 0 {
                        return None;
                    }
                    self.buf.extend_from_slice(&chunk[..n]);
                }
            }
        }
    }

    async fn text(&mut self) -> String {
        match self.next().await {
            Some(Message::Text(text)) => text,
            other => panic!("expected text, got {other:?}"),
        }
    }

    /// The close code the other end ends with (skipping anything before it).
    async fn close_code(&mut self) -> Option<u16> {
        loop {
            match self.next().await? {
                Message::Close { code, .. } => return code,
                _ => continue,
            }
        }
    }

    async fn send(&mut self, text: &str) {
        let bytes = if self.client { ws::encode_client_frame(OpCode::Text, text.as_bytes(), [9, 8, 7, 6]) } else { ws::encode_frame(OpCode::Text, text.as_bytes()) };
        self.stream.write_all(&bytes).await.unwrap();
    }
}

/// Dial `port` as peer `tag` with `secret`: the raw connection after the
/// challenge was answered, and the auth frame sent.
async fn raw_peer(port: u16, tag: &str, secret: &str) -> (Raw, String, String) {
    let (status, stream, buf) = raw_upgrade(port, PEER_SUBPROTOCOL).await;
    assert!(status.contains("101"), "{status}");
    let mut raw = Raw { stream, buf, client: true };
    let Some(PeerFrame::Challenge { from, nonce }) = decode_peer_frame(&raw.text().await) else { panic!("no challenge") };
    let auth = auth_frame(secret, tag, &from, &nonce, "Dz0123456789abcdefABCD");
    raw.send(&auth).await;
    (raw, from, auth)
}

#[tokio::test]
async fn a_peer_that_stops_reading_loses_the_OLDEST_messages_and_hears_lost_first() {
    let a = start(Opts { urls: vec![format!("http://127.0.0.1:{}", free_port())], queue_messages: Some(20), ..Opts::default() }).await.unwrap();
    let (mut raw, _, _) = raw_peer(a.port, "ffff9999", SECRET).await;
    assert!(matches!(decode_peer_frame(&raw.text().await), Some(PeerFrame::Accept { .. })));
    for frame in interest_frames(&["**"], 1, 60_000) {
        raw.send(&frame).await;
    }
    until("A knows the raw peer wants everything", || async { stats_of(&a).interest >= 1 }).await;
    // Then it stops reading, while A publishes far more than fits anywhere.
    let _p = a.connect("p");
    let big = "x".repeat(64 * 1024);
    for n in 0..600 {
        a.plane.publish_action("p", "big.x", None, &map(&format!(r#"{{"topic":"big.x","n":{n},"data":"{big}"}}"#))).await;
    }
    until("the queue overflowed", || async { stats_of(&a).dropped_queue_full > 0 }).await;
    let queued = stats_of(&a).queued.into_iter().find(|(t, _)| t == "ffff9999").map(|(_, n)| n).unwrap();
    assert!(queued <= 20, "bounded: {queued}");
    // Reading again: `lost` comes before what is left, and the newest is there.
    let mut lost = false;
    let mut last = String::new();
    while let Some(Message::Text(text)) = tokio::time::timeout(Duration::from_secs(5), raw.next()).await.ok().flatten() {
        if text == gatecast_core::peer::LOST_FRAME {
            lost = true;
        } else if let Some(PeerFrame::Msg { message, .. }) = decode_peer_frame(&text) {
            last = message.get("n").map(|v| v.to_string()).unwrap_or_default();
            if last == "599" {
                break;
            }
        }
    }
    assert!(lost, "the peer heard it lost messages");
    assert_eq!(last, "599");
    a.stop().await;
}

// ── Discovery by DNS ───────────────────────────────────────────────────────

#[tokio::test]
async fn DNS_a_name_resolved_again_adds_new_instances_and_stops_dialing_gone_ones() {
    let dead = || vec![format!("http://127.0.0.1:{}", free_port())];
    let b = start(Opts { urls: dead(), ..Opts::default() }).await.unwrap();
    let c = start(Opts { urls: dead(), ..Opts::default() }).await.unwrap();
    let answer = Arc::new(Mutex::new(vec![b.base.clone()]));
    let asked = Arc::clone(&answer);
    let lookup: Lookup = Arc::new(move |dns: String| {
        assert_eq!(dns, "http://peers.test:3000");
        let found = asked.lock().unwrap().clone();
        Box::pin(async move { found })
    });
    let a = start(Opts { dns: Some("http://peers.test:3000".into()), lookup: Some(lookup), ..Opts::default() }).await.unwrap();
    until("A dials B from DNS", || async { stats_of(&a).connected == [b.tag()] }).await;
    assert_eq!(stats_of(&a).targets, std::slice::from_ref(&b.base));

    *answer.lock().unwrap() = vec![c.base.clone()];
    until("C added, B no longer a target", || async { stats_of(&a).targets == [c.base.clone()] }).await;
    until("A connected to C", || async { stats_of(&a).connected.contains(&c.tag()) }).await;
    // B is not dialed again once its connection ends.
    let b_port = b.port;
    b.stop().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let b2 = start(Opts { port: Some(b_port), urls: dead(), ..Opts::default() }).await.unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(!stats_of(&a).connected.contains(&b2.tag()), "gone from DNS: not dialed");
    for n in [a, b2, c] {
        n.stop().await;
    }
}

// ── Security ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn SECURITY_a_wrong_secret_is_closed_4401_and_counted_both_ends() {
    let b = start(Opts { urls: vec![format!("http://127.0.0.1:{}", free_port())], ..Opts::default() }).await.unwrap();
    let (mut raw, _, _) = raw_peer(b.port, "cccc3333", "not-the-secret-at-all!").await;
    assert_eq!(raw.close_code().await, Some(4401));
    until("B counted it", || async { stats_of(&b).refused_unauthorized == 1 }).await;
    assert!(stats_of(&b).connected.is_empty());

    // A gateway with the wrong secret: refused, never connected.
    let a = start(Opts { urls: vec![b.base.clone()], secret: "another-secret-entirely".into(), ..Opts::default() }).await.unwrap();
    until("A counted the refusal", || async { stats_of(&a).refused_unauthorized >= 1 }).await;
    assert!(stats_of(&a).connected.is_empty());
    assert!(stats_of(&b).connected.is_empty());
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn SECURITY_a_replayed_auth_frame_is_refused() {
    let b = start(Opts { urls: vec![format!("http://127.0.0.1:{}", free_port())], ..Opts::default() }).await.unwrap();
    let (mut first, _, auth) = raw_peer(b.port, "dddd4444", SECRET).await;
    assert!(matches!(decode_peer_frame(&first.text().await), Some(PeerFrame::Accept { .. })), "the real one is accepted");
    // The same frame on a new connection answers the wrong challenge.
    let (status, stream, buf) = raw_upgrade(b.port, PEER_SUBPROTOCOL).await;
    assert!(status.contains("101"));
    let mut second = Raw { stream, buf, client: true };
    let _challenge = second.text().await;
    second.send(&auth).await;
    assert_eq!(second.close_code().await, Some(4401));
    until("counted", || async { stats_of(&b).refused_unauthorized == 1 }).await;
    b.stop().await;
}

#[tokio::test]
async fn SECURITY_no_cluster_message_is_taken_before_the_handshake() {
    let b = start(Opts { urls: vec![format!("http://127.0.0.1:{}", free_port())], cluster: true, ..Opts::default() }).await.unwrap();
    let (status, stream, buf) = raw_upgrade(b.port, PEER_SUBPROTOCOL).await;
    assert!(status.contains("101"));
    let mut raw = Raw { stream, buf, client: true };
    let _challenge = raw.text().await;
    raw.send(r#"{"op":"msg","topic":"$gatecast.cluster","message":{"op":"hello","from":"evil","base":"http://evil:1"}}"#).await;
    assert_eq!(raw.close_code().await, Some(4401));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(b.cluster.as_ref().unwrap().base_known("evil").is_none());
    assert!(!stats_of(&b).targets.iter().any(|t| t.contains("evil")));
    b.stop().await;
}

#[tokio::test]
async fn SECURITY_a_listener_whose_acceptance_does_not_verify_is_refused_by_the_dialer() {
    // A fake listener: a real challenge, then an acceptance signed with nothing.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake = format!("http://{}", listener.local_addr().unwrap());
    let closed_with = Arc::new(Mutex::new(None::<u16>));
    let seen = Arc::clone(&closed_with);
    tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else { return };
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let end = loop {
            if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break end;
            }
            let n = stream.read(&mut chunk).await.unwrap();
            buf.extend_from_slice(&chunk[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..end]).to_string();
        let key = head.lines().find_map(|l| l.strip_prefix("Sec-WebSocket-Key: ")).unwrap().trim().to_string();
        let answer = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nSec-WebSocket-Protocol: {PEER_SUBPROTOCOL}\r\n\r\n",
            ws::accept_key(&key)
        );
        stream.write_all(answer.as_bytes()).await.unwrap();
        let mut raw = Raw { stream, buf: buf[end + 4..].to_vec(), client: false };
        raw.send(&gatecast_core::peer::challenge_frame("eeee5555", "Lz0123456789abcdefABCD")).await;
        let _auth = raw.text().await;
        raw.send(&format!(r#"{{"op":"accept","from":"eeee5555","sig":"{}"}}"#, "A".repeat(43))).await;
        *seen.lock().unwrap() = raw.close_code().await;
    });
    let a = start(Opts { urls: vec![fake], ..Opts::default() }).await.unwrap();
    until("the dialer refused it", || async { stats_of(&a).refused_unauthorized >= 1 }).await;
    until("closed 4401", || {
        let c = Arc::clone(&closed_with);
        async move { *c.lock().unwrap() == Some(4401) }
    })
    .await;
    assert!(stats_of(&a).connected.is_empty());
    a.stop().await;
}

#[tokio::test]
async fn SECURITY_outside_the_peer_networks_is_403_and_a_plain_request_400() {
    let b = start(Opts { urls: vec![format!("http://127.0.0.1:{}", free_port())], cidrs: Some("10.0.0.0/8".into()), ..Opts::default() })
        .await
        .unwrap();
    let (status, _, _) = raw_upgrade(b.port, PEER_SUBPROTOCOL).await;
    assert!(status.contains("403"), "{status}");
    assert_eq!(stats_of(&b).refused_network, 1);
    b.stop().await;

    let c = start(Opts { urls: vec![format!("http://127.0.0.1:{}", free_port())], ..Opts::default() }).await.unwrap();
    let (status, _, _) = raw_upgrade(c.port, "something.else").await;
    assert!(status.contains("400"), "{status}");
    c.stop().await;
}

#[tokio::test]
async fn SECURITY_refuses_to_start_without_a_secret_a_way_to_find_peers_or_networks_to_accept_from() {
    let urls = vec!["http://127.0.0.1:1".to_string()];
    let no_secret = PeerTransport::new(PeerConfig { urls: urls.clone(), ..PeerConfig::default() });
    assert!(no_secret.err().unwrap().contains("secret"));
    let nowhere = PeerTransport::new(PeerConfig { secret: Some(SECRET.into()), ..PeerConfig::default() });
    assert!(nowhere.is_err());
    // Untrusted surface, no PEER_CIDRS, no internal networks: nobody could connect.
    let refused = start(Opts { urls: urls.clone(), internal_cidrs: Vec::new(), ..Opts::default() }).await;
    assert!(refused.err().unwrap().contains("networks"));
    // A trusted surface needs none.
    let trusted = start(Opts { urls, internal_cidrs: Vec::new(), trusted: true, ..Opts::default() }).await.unwrap();
    trusted.stop().await;
}

// ── Leadership over the peer transport ─────────────────────────────────────

#[tokio::test]
async fn LEADERSHIP_three_instances_agree_hand_over_when_the_leaders_instance_stops() {
    let (one, two, three) = mesh(Opts { cluster: true, leadership: Some(r#"{"topics":{"doc.*":{}}}"#), ..Opts::default() }).await;
    let _a = one.connect("a");
    let _b = two.connect("b");
    let _c = three.connect("c");
    one.plane.subscribe_action("a", "doc.1", None).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    two.plane.subscribe_action("b", "doc.1", None).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    three.plane.subscribe_action("c", "doc.1", None).await;
    let planes = [Arc::clone(&one.plane), Arc::clone(&two.plane), Arc::clone(&three.plane)];
    until("all agree on a", || {
        let planes = planes.clone();
        async move {
            for p in &planes {
                if p.leader("doc.1").await.map(|l| l.connection_id).as_deref() != Some("a") {
                    return false;
                }
            }
            true
        }
    })
    .await;
    one.stop().await;
    let rest = [Arc::clone(&two.plane), Arc::clone(&three.plane)];
    until("two and three agree on a new leader", || {
        let rest = rest.clone();
        async move {
            let x = rest[0].leader("doc.1").await.map(|l| l.connection_id);
            let y = rest[1].leader("doc.1").await.map(|l| l.connection_id);
            x.is_some() && x == y && x.as_deref() != Some("a")
        }
    })
    .await;
    two.stop().await;
    three.stop().await;
}

#[tokio::test]
async fn LEADERSHIP_a_joiner_elsewhere_gets_the_state_moved_over_HTTP_by_state_request() {
    let (one, two, three) = mesh(Opts { cluster: true, leadership: Some(r#"{"topics":{"doc.*":{"state":{}}}}"#), ..Opts::default() }).await;
    let _a = one.connect("a");
    let mut b = two.connect("b");
    one.plane.subscribe_action("a", "doc.1", None).await;
    let set = map(r#"{"dataBase64":"AQID","covers":"id-1","term":1}"#);
    assert!(one.plane.state_action("a", "doc.1", None, &set).await.unwrap().contains(r#""ok":true"#));
    let (two_plane, one_tag) = (Arc::clone(&two.plane), one.tag());
    until("two knows a leads and where one is", || {
        let (p, t) = (Arc::clone(&two_plane), one_tag.clone());
        async move { p.leader("doc.1").await.is_some_and(|l| l.connection_id == "a") && p.cluster().unwrap().base_known(&t).is_some() }
    })
    .await;
    let (one_cluster, two_tag) = (one.cluster.clone().unwrap(), two.tag());
    until("one knows two's base", || {
        let (c, t) = (Arc::clone(&one_cluster), two_tag.clone());
        async move { c.base_known(&t).is_some() }
    })
    .await;
    two.plane.subscribe_action("b", "doc.1", None).await;
    let state = received(&mut b, r#""action":"state""#).await;
    assert!(state.contains(r#""dataBase64":"AQID""#), "{state}");
    for n in [one, two, three] {
        n.stop().await;
    }
}

// ── Replay across instances, no Redis ──────────────────────────────────────

fn reply_data(reply: &str) -> String {
    let value = gatecast_core::json::parse(reply).unwrap();
    value.as_object().unwrap().get("data").map(|d| d.to_string()).unwrap_or_default()
}

fn published_id(reply: &str) -> String {
    let value = gatecast_core::json::parse(reply).unwrap();
    match value.as_object().unwrap().get("data").and_then(|d| d.as_object()).and_then(|d| d.get("id")) {
        Some(Value::String(id)) => id.clone(),
        _ => panic!("no id in {reply}"),
    }
}

#[tokio::test]
async fn REPLAY_a_late_instance_resumes_from_the_others_memory_a_gap_when_none_holds_it_and_never_with_Redis() {
    let replay = Some(r#"{"maxMessages":10}"#);
    let (pa, pb, pc, pd) = (free_port(), free_port(), free_port(), free_port());
    let url = |p: u16| format!("http://127.0.0.1:{p}");
    let a = start(Opts { port: Some(pa), urls: vec![url(pb)], cluster: true, replay, ..Opts::default() }).await.unwrap();
    let b = start(Opts { port: Some(pb), urls: vec![url(pa)], cluster: true, replay, ..Opts::default() }).await.unwrap();
    until("a and b connected", || async { stats_of(&a).connected.len() == 1 }).await;
    let asked = Arc::new(AtomicUsize::new(0));
    for n in [&a, &b] {
        let asked = Arc::clone(&asked);
        n.cluster.as_ref().unwrap().on_message(Arc::new(move |m| {
            if m.op == "replay.request" {
                asked.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }
    let _p = a.connect("p");
    let ids: Vec<String> = {
        let mut ids = Vec::new();
        for n in 1..=3 {
            ids.push(published_id(&a.plane.publish_action("p", "room.1", None, &map(&format!(r#"{{"topic":"room.1","n":{n}}}"#))).await));
        }
        ids
    };
    // Recorded messages reach every peer: B's memory is whole too.
    let (b_replay, last) = (Arc::clone(b.plane.replay().unwrap()), ids[2].clone());
    until("B recorded them", || {
        let (r, id) = (Arc::clone(&b_replay), last.clone());
        async move { r.memory_since("room.1", &id).is_some() }
    })
    .await;

    // A late instance: its memory starts empty.
    let c = start(Opts { port: Some(pc), urls: vec![url(pa), url(pb)], cluster: true, replay, ..Opts::default() }).await.unwrap();
    let c_cluster = c.cluster.clone().unwrap();
    until("C knows the others", || {
        let c = Arc::clone(&c_cluster);
        async move { c.others().len() == 2 }
    })
    .await;
    let (a_cluster, c_tag) = (a.cluster.clone().unwrap(), c.tag());
    until("A knows where C is", || {
        let (a, t) = (Arc::clone(&a_cluster), c_tag.clone());
        async move { a.base_known(&t).is_some() }
    })
    .await;
    let mut s = c.connect("s");
    let reply = c.plane.subscribe_action_since("s", "room.1", None, Some(&ids[0])).await;
    assert_eq!(reply_data(&reply), r#"{"replayed":2}"#, "{reply}");
    let frames = pushed(&mut s, "room.1");
    assert_eq!(frames.len(), 2, "{frames:?}");
    assert!(frames[0].contains(r#""n":2"#) && frames[1].contains(r#""n":3"#));
    assert!(asked.load(Ordering::SeqCst) >= 1);

    // Nobody holds it: a gap, after the wait.
    let _t = c.connect("t");
    let reply = c.plane.subscribe_action_since("t", "room.1", None, Some("nobody-has-this")).await;
    assert_eq!(reply_data(&reply), r#"{"replayed":0,"gap":true}"#);

    // With Redis behind replay (here unreachable), nobody is asked.
    let d = start(Opts {
        port: Some(pd),
        urls: vec![url(pa), url(pb)],
        cluster: true,
        replay,
        replay_redis: Some(format!("redis://127.0.0.1:{}", free_port())),
        ..Opts::default()
    })
    .await
    .unwrap();
    let d_cluster = d.cluster.clone().unwrap();
    until("D knows the others", || {
        let d = Arc::clone(&d_cluster);
        async move { d.others().len() >= 2 }
    })
    .await;
    let before = asked.load(Ordering::SeqCst);
    let _u = d.connect("u");
    let reply = d.plane.subscribe_action_since("u", "room.1", None, Some(&ids[0])).await;
    assert_eq!(reply_data(&reply), r#"{"replayed":0,"gap":true}"#);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(asked.load(Ordering::SeqCst), before, "Redis answers or it is a gap: no replay.request");
    for n in [a, b, c, d] {
        n.stop().await;
    }
}

#[tokio::test]
async fn REPLAY_an_answer_is_refused_unsigned_403_and_unasked_404() {
    let replay = Some(r#"{"maxMessages":10}"#);
    let a = start(Opts { urls: vec![format!("http://127.0.0.1:{}", free_port())], cluster: true, replay, ..Opts::default() }).await.unwrap();
    let cluster = a.cluster.clone().unwrap();
    let reply_url = cluster.reply_url().unwrap();
    let post = |url: String, id: &'static str, body: &'static str| async move {
        let mut stream = TcpStream::connect(url.trim_start_matches("http://").split('/').next().unwrap()).await.unwrap();
        let path = format!("/{}", url.trim_start_matches("http://").split_once('/').unwrap().1);
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: x\r\ncontent-type: application/json\r\ngatecast-replay: {id}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut out = String::new();
        let _ = stream.read_to_string(&mut out).await;
        out.lines().next().unwrap_or("").to_string()
    };
    // Not pending: 404, nothing read.
    assert!(post(reply_url.clone(), "Rq0123456789abcdefABCD", r#"{"frames":[]}"#).await.contains("404"));
    // A bad signature: 403.
    let forged = format!("{}x", reply_url.trim_end_matches('/'));
    assert!(post(forged, "Rq0123456789abcdefABCD", r#"{"frames":[]}"#).await.contains("403"));
    a.stop().await;
}

// ── Interest, as the control plane reports it ──────────────────────────────

#[tokio::test]
async fn INTEREST_every_way_a_pattern_is_held_or_let_go_is_reported_once_and_gatecasts_own_never() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    let _x = plane.open_admitted("x".into(), Transport::WebSocket, Admission { route: "all".into(), ..Admission::default() });
    let _y = plane.open_admitted("y".into(), Transport::WebSocket, Admission { route: "all".into(), ..Admission::default() });
    plane.subscribe_action("x", "held.before", None).await;
    let (now, mut changes) = plane.watch_interest();
    assert_eq!(now, ["held.before"]);
    let mut next = || changes.try_recv().ok();

    plane.subscribe_action("x", "room.*", None).await;
    assert_eq!(next(), Some(("room.*".to_string(), true)));
    plane.subscribe("y", "room.*"); // server-side, the same pattern: no change
    assert_eq!(next(), None);
    plane.subscribe("y", "$gatecast.cluster"); // never asked for
    assert_eq!(next(), None);
    plane.unsubscribe_action("x", "room.*", None).await;
    assert_eq!(next(), None, "y still holds it");
    plane.revoke(&["room.*".to_string()], None, Some("y"));
    assert_eq!(next(), Some(("room.*".to_string(), false)));
    plane.close("x");
    assert_eq!(next(), Some(("held.before".to_string(), false)));

    let handler = plane.on_topic(None, Arc::new(|_, _| Box::pin(async {})));
    assert_eq!(next(), Some(("**".to_string(), true)));
    plane.off_topic(handler);
    assert_eq!(next(), Some(("**".to_string(), false)));
    assert_eq!(next(), None);
}
