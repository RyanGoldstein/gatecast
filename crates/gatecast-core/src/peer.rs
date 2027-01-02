//! The peer transport's pure rules (docs/PEER-TRANSPORT.md): instances talking
//! to each other directly, with no broker. The handshake that authenticates a
//! peer, the frames on a peer connection, who a publish goes to (interest),
//! which of two connections to one peer is kept, discovery targets, the
//! configuration check, and replay across instances (`replay.request`).
//!
//! Nothing here does I/O; `gatecast_proxy::pubsub::peer` runs it. ⇄
//! TypeScript `peer-rules.ts`, held to `test/fixtures/peer.json`.

use std::collections::{HashMap, HashSet};

use crate::cluster::CLUSTER_TOPIC;
use crate::glob::Pattern;
use crate::json::{Map, Value};

/// Appended to the prefix of the surface hosting `callback`: where peers connect.
pub const PEER_PATH: &str = "/peer";
/// The WebSocket subprotocol of a peer connection.
pub const PEER_SUBPROTOCOL: &str = "gatecast.peer.v1";
/// How long either side has to finish the handshake.
pub const PEER_HANDSHAKE_MS: u64 = 5_000;
/// How often the DNS name is resolved again.
pub const PEER_RESOLVE_INTERVAL_MS: u64 = 10_000;
/// The first and the longest wait before dialing a peer again.
pub const PEER_BACKOFF_MIN_MS: u64 = 100;
pub const PEER_BACKOFF_MAX_MS: u64 = 5_000;
/// A peer's outbound queue: at most this many messages, bytes, and this old.
pub const PEER_QUEUE_MESSAGES: usize = 10_000;
pub const PEER_QUEUE_BYTES: usize = 16 * 1024 * 1024;
pub const PEER_QUEUE_MAX_AGE_MS: u64 = 30_000;
/// Bytes written to a peer's socket and not yet flushed before writing waits.
pub const PEER_HIGH_WATER_BYTES: usize = 1024 * 1024;
/// The largest frame on a peer connection.
pub const PEER_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// A full interest list goes in parts of at most this many bytes.
pub const INTEREST_PART_MAX_BYTES: usize = 60_000;
/// The shortest secret accepted.
pub const PEER_SECRET_MIN_LENGTH: usize = 16;
/// Close codes: the handshake failed; the connection reached this instance
/// itself; another connection to the same peer is kept.
pub const PEER_CLOSE_UNAUTHORIZED: u16 = 4401;
pub const PEER_CLOSE_SELF: u16 = 4000;
pub const PEER_CLOSE_DUPLICATE: u16 = 4009;

/// `{"op":"lost"}`: the sender dropped messages meant for the receiver.
pub const LOST_FRAME: &str = r#"{"op":"lost"}"#;
/// `{"op":"bye"}`: the sender is stopping, nothing it sent was lost.
pub const BYE_FRAME: &str = r#"{"op":"bye"}"#;
/// `{"op":"sync"}`: send me your full interest list (docs/GOSSIP.md).
pub const SYNC_FRAME: &str = r#"{"op":"sync"}"#;

/// Whether to ask a peer for its full interest list, with gossip on: its
/// gossiped digest has not matched this instance's view for `mismatches`
/// intervals in a row. ⇄ TypeScript `peerWantsSync`.
pub fn peer_wants_sync(mismatches: u32) -> bool {
    mismatches >= 2
}

/// How long a peer stays connected without sending anything: three missed
/// full interest lists (with gossip on, pings when the peer's view already
/// matches: docs/GOSSIP.md). ⇄ TypeScript `peerIdleMs`.
pub fn peer_idle_ms(interval_ms: u64) -> u64 {
    interval_ms * 3 + 1_000
}

// ── Configuration ────────────────────────────────────────────────────────

/// The `peer` transport's configuration — TypeScript's `PeerConfig`
/// (`pubsubConfig.peer`; gatecast-server `pubsub.peer`, or `PEER_*`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PeerConfig {
    /// A URL whose host resolves to every instance (`PEER_DNS`).
    pub dns: Option<String>,
    /// Peers' base URLs (`PEER_URLS`, comma-separated there).
    pub urls: Vec<String>,
    /// The shared secret, at least 16 characters. **Required.** (`PEER_SECRET`)
    pub secret: Option<String>,
    /// How often `dns` is resolved again, ms (default 10000).
    pub resolve_interval_ms: Option<u64>,
    /// Networks peers may connect from; default the internal networks.
    pub cidrs: Option<String>,
    /// A peer's outbound queue, in messages (default 10000).
    pub queue_messages: Option<u64>,
    /// A peer's outbound queue, in bytes (default 16 MiB).
    pub queue_bytes: Option<u64>,
    /// Gossip finds the others (docs/GOSSIP.md): `dns` and `urls` become
    /// optional. Set by the server, not configured. ⇄ TypeScript
    /// `peerConfigError`'s `gossip` and `PeerHost.gossip`.
    pub gossip: bool,
}

/// JavaScript's `.length` of a string: UTF-16 code units.
fn js_len(s: &str) -> usize {
    s.encode_utf16().count()
}

/// `JSON.stringify` of a string.
fn json_str(s: &str) -> String {
    Value::String(s.to_string()).to_string()
}

fn strip_trailing_slashes(s: &str) -> &str {
    s.trim_end_matches('/')
}

/// Base URLs from a list: trimmed, without a trailing `/`, unique, in order.
/// ⇄ TypeScript `peerUrls` given a list.
pub fn peer_urls<S: AsRef<str>>(raw: &[S]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for item in raw {
        let url = strip_trailing_slashes(item.as_ref().trim()).to_string();
        if !url.is_empty() && !out.contains(&url) {
            out.push(url);
        }
    }
    out
}

/// Base URLs from a comma-separated string (`PEER_URLS`). ⇄ TypeScript
/// `peerUrls` given a string.
pub fn peer_urls_from_str(raw: &str) -> Vec<String> {
    peer_urls(&raw.split(',').collect::<Vec<_>>())
}

/// An `http(s)://host[:port]` base with nothing after it.
fn is_base(url: &str) -> bool {
    let rest = url.strip_prefix("http://").or_else(|| url.strip_prefix("https://"));
    match rest {
        Some(rest) => !rest.is_empty() && !rest.chars().any(|c| matches!(c, '/' | '?' | '#' | '@') || c.is_whitespace()),
        None => false,
    }
}

/// Why `config` cannot run, or `None` when it can. ⇄ TypeScript `peerConfigError`.
pub fn peer_config_error(config: &PeerConfig) -> Option<String> {
    let secret = config.secret.as_deref().unwrap_or("");
    if secret.is_empty() {
        return Some("pubsub \"peer\" needs a shared secret (pubsubConfig.peer.secret, PEER_SECRET)".into());
    }
    if js_len(secret) < PEER_SECRET_MIN_LENGTH {
        return Some(format!("pubsub \"peer\": the secret must be at least {PEER_SECRET_MIN_LENGTH} characters"));
    }
    let dns = config.dns.as_deref().map(|d| strip_trailing_slashes(d.trim()).to_string()).unwrap_or_default();
    let urls = peer_urls(&config.urls);
    if dns.is_empty() && urls.is_empty() && !config.gossip {
        return Some("pubsub \"peer\" needs a discovery setting: dns (PEER_DNS) and/or urls (PEER_URLS)".into());
    }
    if !dns.is_empty() && !is_base(&dns) {
        return Some(format!("pubsub \"peer\": dns must be http(s)://host[:port], not {}", json_str(&dns)));
    }
    for url in &urls {
        if !is_base(url) {
            return Some(format!("pubsub \"peer\": urls must be http(s)://host[:port], not {}", json_str(url)));
        }
    }
    if config.resolve_interval_ms == Some(0) {
        return Some("pubsub \"peer\": resolveIntervalMs must be a positive whole number".into());
    }
    for (name, value) in [("queueMessages", config.queue_messages), ("queueBytes", config.queue_bytes)] {
        if value == Some(0) {
            return Some(format!("pubsub \"peer\": {name} must be a positive whole number"));
        }
    }
    None
}

// ── Discovery ────────────────────────────────────────────────────────────

/// `scheme`, `host` (as written, brackets kept) and `port` of a
/// `http(s)://host[:port]` URL.
fn split_base(url: &str) -> Option<(&str, &str, Option<&str>)> {
    let url = strip_trailing_slashes(url.trim());
    let (scheme, rest) = url.split_once("://")?;
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let (host, port) = if rest.starts_with('[') {
        let close = rest.find(']')?;
        let host = &rest[..=close];
        if close == 1 {
            return None;
        }
        let after = &rest[close + 1..];
        if after.is_empty() {
            (host, None)
        } else {
            (host, Some(after.strip_prefix(':')?))
        }
    } else {
        match rest.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (rest, None),
        }
    };
    if host.is_empty() || (!host.starts_with('[') && host.contains(['/', ':'])) {
        return None;
    }
    if let Some(port) = port {
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
    }
    Some((scheme, host, port))
}

/// The base URLs a DNS answer names: each address on `dns_url`'s scheme and
/// port (IPv6 bracketed), sorted, unique. ⇄ TypeScript `dnsTargets`.
pub fn dns_targets<S: AsRef<str>>(dns_url: &str, addresses: &[S]) -> Vec<String> {
    let Some((scheme, _, port)) = split_base(dns_url) else { return Vec::new() };
    let mut out: Vec<String> = addresses
        .iter()
        .map(|address| {
            let address = address.as_ref();
            let host = if address.contains(':') { format!("[{address}]") } else { address.to_string() };
            match port {
                Some(port) => format!("{scheme}://{host}:{port}"),
                None => format!("{scheme}://{host}"),
            }
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The host name `dns_url` resolves (brackets removed). ⇄ TypeScript `dnsHost`.
pub fn dns_host(dns_url: &str) -> Option<String> {
    let (_, host, _) = split_base(dns_url)?;
    Some(host.trim_start_matches('[').trim_end_matches(']').to_string())
}

/// The port `dns_url` names, or its scheme's default.
pub fn dns_port(dns_url: &str) -> Option<u16> {
    let (scheme, _, port) = split_base(dns_url)?;
    match port {
        Some(port) => port.parse().ok(),
        None => Some(if scheme == "https" { 443 } else { 80 }),
    }
}

/// Where a peer at `base` accepts connections: `ws(s)://…{prefix}/peer`.
/// ⇄ TypeScript `peerEndpoint`.
pub fn peer_endpoint(base: &str, prefix: &str) -> String {
    let base = strip_trailing_slashes(base);
    let base = match base.strip_prefix("http") {
        Some(rest) => format!("ws{rest}"),
        None => base.to_string(),
    };
    format!("{base}{prefix}{PEER_PATH}")
}

/// The wait before dialing again after `failures` failed attempts in a row.
/// ⇄ TypeScript `peerBackoffMs`.
pub fn peer_backoff_ms(failures: u64) -> u64 {
    if failures == 0 {
        return 0;
    }
    PEER_BACKOFF_MAX_MS.min(PEER_BACKOFF_MIN_MS.saturating_mul(1u64 << (failures - 1).min(16)))
}

// ── Who may connect ──────────────────────────────────────────────────────

/// Whether the network may reach the peer endpoint at all: the surface is
/// trusted, or the caller's address is in `cidrs`. ⇄ TypeScript `peerNetworkAllowed`.
pub fn peer_network_allowed(trusted: bool, remote_address: Option<&str>, cidrs: &[String]) -> bool {
    crate::net::internal_provenance(trusted, remote_address, cidrs).is_some()
}

/// Why peers could not connect, or `None`. ⇄ TypeScript `peerListenError`.
pub fn peer_listen_error(callback_hosted: bool, trusted: bool, cidrs: &[String]) -> Option<String> {
    if !callback_hosted {
        return Some("pubsub \"peer\" needs a surface hosting the callback endpoint: peers connect to {prefix}/peer there".into());
    }
    if !trusted && cidrs.is_empty() {
        return Some("pubsub \"peer\": set the networks peers connect from (pubsubConfig.peer.cidrs, PEER_CIDRS, or the internal networks), or make the surface hosting callback trusted".into());
    }
    None
}

// ── The handshake ────────────────────────────────────────────────────────

/// An instance tag as a peer sends it. ⇄ TypeScript `isPeerTag`.
pub fn is_peer_tag(value: &str) -> bool {
    (1..=128).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

fn is_b64url(value: &str) -> bool {
    value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn is_nonce(value: &str) -> bool {
    (16..=128).contains(&value.len()) && is_b64url(value)
}

/// `auth` (the dialer) or `accept` (the listener).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProofKind {
    Auth,
    Accept,
}

impl ProofKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ProofKind::Auth => "auth",
            ProofKind::Accept => "accept",
        }
    }
}

/// HMAC-SHA256 over `gatecast-peer/1\n{kind}\n{from}\n{to}\n{nonceA}\n{nonceB}`
/// with the shared secret, base64url. ⇄ TypeScript `peerProof`.
pub fn peer_proof(secret: &str, kind: ProofKind, from: &str, to: &str, nonce_a: &str, nonce_b: &str) -> String {
    use hmac::{Hmac, Mac};
    let mut mac = <Hmac<sha2::Sha256> as Mac>::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(format!("gatecast-peer/1\n{}\n{from}\n{to}\n{nonce_a}\n{nonce_b}", kind.as_str()).as_bytes());
    crate::base64::encode_url_unpadded(&mac.finalize().into_bytes())
}

/// `sig` is [`peer_proof`], compared in constant time. ⇄ TypeScript `verifyPeerProof`.
pub fn verify_peer_proof(secret: &str, kind: ProofKind, from: &str, to: &str, nonce_a: &str, nonce_b: &str, sig: &str) -> bool {
    if sig.len() != 43 || !is_b64url(sig) {
        return false;
    }
    let want = peer_proof(secret, kind, from, to, nonce_a, nonce_b);
    let mut diff = 0u8;
    for (a, b) in want.bytes().zip(sig.bytes()) {
        diff |= a ^ b;
    }
    want.len() == sig.len() && diff == 0
}

// ── Frames ───────────────────────────────────────────────────────────────

/// A frame on a peer connection, decoded. ⇄ TypeScript `PeerFrame`.
#[derive(Debug, Clone, PartialEq)]
pub enum PeerFrame {
    Challenge { from: String, nonce: String },
    Auth { from: String, to: String, nonce: String, sig: String },
    Accept { from: String, sig: String },
    Msg { topic: String, message: Map },
    InterestFull { round: u64, part: u64, parts: u64, patterns: Vec<String> },
    InterestDelta { add: Vec<String>, remove: Vec<String> },
    Lost,
    Bye,
    /// Send me your full interest list (docs/GOSSIP.md).
    Sync,
    Unknown,
}

fn string_list(value: Option<&Value>) -> Option<Vec<String>> {
    match value {
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item {
                Value::String(s) if !s.is_empty() => Some(s.clone()),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

fn whole(value: Option<&Value>, min: u64) -> Option<u64> {
    let Some(Value::Number(n)) = value else { return None };
    let v = n.parse::<f64>().ok()?;
    (v.is_finite() && v.fract() == 0.0 && v >= min as f64 && v <= 9_007_199_254_740_991.0).then_some(v as u64)
}

fn text(object: &Map, key: &str) -> Option<String> {
    match object.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    }
}

/// A frame from its text, or `None` when it is malformed. ⇄ TypeScript `decodePeerFrame`.
pub fn decode_peer_frame(raw: &str) -> Option<PeerFrame> {
    let value = crate::json::parse(raw)?;
    let frame = value.as_object()?;
    let op = match frame.get("op") {
        Some(Value::String(op)) => op.as_str(),
        _ => return None,
    };
    let tag = |key: &str| text(frame, key).filter(|t| is_peer_tag(t));
    match op {
        "challenge" => Some(PeerFrame::Challenge { from: tag("from")?, nonce: text(frame, "nonce").filter(|n| is_nonce(n))? }),
        "auth" => Some(PeerFrame::Auth {
            from: tag("from")?,
            to: tag("to")?,
            nonce: text(frame, "nonce").filter(|n| is_nonce(n))?,
            sig: text(frame, "sig")?,
        }),
        "accept" => Some(PeerFrame::Accept { from: tag("from")?, sig: text(frame, "sig")? }),
        "msg" => {
            let topic = text(frame, "topic").filter(|t| !t.is_empty())?;
            let Some(Value::Object(message)) = frame.get("message") else { return None };
            Some(PeerFrame::Msg { topic, message: message.clone() })
        }
        "interest" => match frame.get("full") {
            Some(Value::Bool(true)) => {
                let patterns = string_list(frame.get("patterns"))?;
                let round = whole(frame.get("round"), 0)?;
                let part = whole(frame.get("part"), 0)?;
                let parts = whole(frame.get("parts"), 1)?;
                (part < parts).then_some(PeerFrame::InterestFull { round, part, parts, patterns })
            }
            None | Some(Value::Bool(false)) => {
                // `?? []`: absent or null is empty.
                let empty = Value::Array(Vec::new());
                let or_empty = |key: &str| match frame.get(key) {
                    None | Some(Value::Null) => Some(&empty),
                    other => other,
                };
                let add = string_list(or_empty("add"))?;
                let remove = string_list(or_empty("remove"))?;
                Some(PeerFrame::InterestDelta { add, remove })
            }
            _ => None,
        },
        "lost" => Some(PeerFrame::Lost),
        "bye" => Some(PeerFrame::Bye),
        "sync" => Some(PeerFrame::Sync),
        "" => None,
        _ => Some(PeerFrame::Unknown),
    }
}

fn object(pairs: Vec<(&str, Value)>) -> String {
    Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()).to_string()
}

fn s(v: &str) -> Value {
    Value::String(v.to_string())
}

fn list(items: &[String]) -> Value {
    Value::Array(items.iter().map(|i| s(i)).collect())
}

/// The listener's first frame. ⇄ TypeScript `challengeFrame`.
pub fn challenge_frame(from: &str, nonce: &str) -> String {
    object(vec![("op", s("challenge")), ("from", s(from)), ("nonce", s(nonce))])
}

/// The dialer's answer. ⇄ TypeScript `authFrame`.
pub fn auth_frame(secret: &str, from: &str, to: &str, challenge: &str, nonce: &str) -> String {
    let sig = peer_proof(secret, ProofKind::Auth, from, to, challenge, nonce);
    object(vec![("op", s("auth")), ("from", s(from)), ("to", s(to)), ("nonce", s(nonce)), ("sig", s(&sig))])
}

/// The listener's acceptance. ⇄ TypeScript `acceptFrame`.
pub fn accept_frame(secret: &str, from: &str, to: &str, dialer_nonce: &str, challenge: &str) -> String {
    let sig = peer_proof(secret, ProofKind::Accept, from, to, dialer_nonce, challenge);
    object(vec![("op", s("accept")), ("from", s(from)), ("sig", s(&sig))])
}

/// A publish. ⇄ TypeScript `msgFrame`.
pub fn msg_frame(topic: &str, message: &Map) -> String {
    object(vec![("op", s("msg")), ("topic", s(topic)), ("message", Value::Object(message.clone()))])
}

/// An interest delta. ⇄ TypeScript `interestDeltaFrame`.
pub fn interest_delta_frame(add: &[String], remove: &[String]) -> String {
    object(vec![("op", s("interest")), ("add", list(add)), ("remove", list(remove))])
}

fn full_frame(round: u64, part: u64, parts: u64, patterns: &[String]) -> String {
    object(vec![
        ("op", s("interest")),
        ("full", Value::Bool(true)),
        ("round", Value::Number(round.to_string())),
        ("part", Value::Number(part.to_string())),
        ("parts", Value::Number(parts.to_string())),
        ("patterns", list(patterns)),
    ])
}

/// A full interest list as frames of at most `max_bytes` each, patterns
/// sorted. ⇄ TypeScript `interestFrames`.
pub fn interest_frames<S: AsRef<str>>(patterns: &[S], round: u64, max_bytes: usize) -> Vec<String> {
    let mut sorted: Vec<String> = patterns.iter().map(|p| p.as_ref().to_string()).collect::<HashSet<_>>().into_iter().collect();
    sorted.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
    let overhead = js_len(&full_frame(round, 99_999, 99_999, &[]));
    let mut groups: Vec<Vec<String>> = Vec::new();
    let mut current: Vec<String> = Vec::new();
    let mut size = overhead;
    for pattern in sorted {
        let cost = js_len(&json_str(&pattern)) + 1;
        if !current.is_empty() && size + cost > max_bytes {
            groups.push(std::mem::take(&mut current));
            size = overhead;
        }
        current.push(pattern);
        size += cost;
    }
    groups.push(current);
    let parts = groups.len() as u64;
    groups.iter().enumerate().map(|(part, group)| full_frame(round, part as u64, parts, group)).collect()
}

// ── Interest ─────────────────────────────────────────────────────────────

/// Whether a message is recorded by replay: a string `id`, not ephemeral.
/// ⇄ TypeScript `peerRecorded`.
pub fn peer_recorded(message: &Map) -> bool {
    matches!(message.get("id"), Some(Value::String(_))) && !matches!(message.get("ephemeral"), Some(Value::Bool(true)))
}

/// One peer's interest: exact topics by lookup, patterns by matching.
#[derive(Default)]
struct Interest {
    exact: HashSet<String>,
    globs: HashMap<String, Pattern>,
}

impl Interest {
    fn add(&mut self, pattern: &str) {
        if pattern.contains('*') {
            self.globs.entry(pattern.to_string()).or_insert_with(|| Pattern::compile_topic(pattern));
        } else {
            self.exact.insert(pattern.to_string());
        }
    }

    fn remove(&mut self, pattern: &str) {
        if pattern.contains('*') {
            self.globs.remove(pattern);
        } else {
            self.exact.remove(pattern);
        }
    }

    fn wants(&self, topic: &str) -> bool {
        self.exact.contains(topic) || self.globs.values().any(|p| p.matches(topic))
    }

    fn size(&self) -> usize {
        self.exact.len() + self.globs.len()
    }

    fn list(&self) -> Vec<String> {
        let mut out: Vec<String> = self.exact.iter().chain(self.globs.keys()).cloned().collect();
        out.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
        out
    }
}

/// A full list arriving in parts: its round, and each part once it is in.
type Round = (u64, Vec<Option<Vec<String>>>);

/// What every other instance has subscribers for. ⇄ TypeScript `InterestTable`.
#[derive(Default)]
pub struct InterestTable {
    peers: HashMap<String, Interest>,
    rounds: HashMap<String, Round>,
}

impl std::fmt::Debug for InterestTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InterestTable").field("peers", &self.peers.len()).field("size", &self.size()).finish()
    }
}

impl InterestTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply an `interest` frame from `tag`; true when its interest changed.
    /// Any other frame is ignored (false).
    pub fn receive(&mut self, tag: &str, frame: &PeerFrame) -> bool {
        match frame {
            PeerFrame::InterestDelta { add, remove } => {
                let interest = self.peers.entry(tag.to_string()).or_default();
                let before = interest.list();
                for pattern in remove {
                    interest.remove(pattern);
                }
                for pattern in add {
                    interest.add(pattern);
                }
                before != interest.list()
            }
            PeerFrame::InterestFull { round, part, parts, patterns } => {
                let fresh = match self.rounds.get(tag) {
                    Some((r, pending)) => *r != *round || pending.len() as u64 != *parts,
                    None => true,
                };
                if fresh {
                    self.rounds.insert(tag.to_string(), (*round, vec![None; *parts as usize]));
                }
                let (_, pending) = self.rounds.get_mut(tag).expect("inserted above");
                pending[*part as usize] = Some(patterns.clone());
                if pending.iter().any(Option::is_none) {
                    return false;
                }
                let (_, pending) = self.rounds.remove(tag).expect("present");
                let mut next = Interest::default();
                for pattern in pending.into_iter().flatten().flatten() {
                    next.add(&pattern);
                }
                let before = self.peers.get(tag).map(Interest::list);
                let changed = before.as_ref() != Some(&next.list());
                self.peers.insert(tag.to_string(), next);
                changed
            }
            _ => false,
        }
    }

    /// Forget a peer that is gone.
    pub fn forget(&mut self, tag: &str) {
        self.peers.remove(tag);
        self.rounds.remove(tag);
    }

    /// Whether `tag` has subscribers for `topic`.
    pub fn wants(&self, tag: &str, topic: &str) -> bool {
        self.peers.get(tag).is_some_and(|i| i.wants(topic))
    }

    /// `tag`'s patterns, sorted.
    pub fn patterns(&self, tag: &str) -> Vec<String> {
        self.peers.get(tag).map(Interest::list).unwrap_or_default()
    }

    /// Entries in the table, over every peer.
    pub fn size(&self) -> usize {
        self.peers.values().map(Interest::size).sum()
    }
}

/// Which of `peers` a publish on `topic` goes to: every peer for a cluster
/// message and for a recorded one; otherwise those with subscribers for it.
/// ⇄ TypeScript `peerRecipients`.
pub fn peer_recipients(topic: &str, message: &Map, peers: &[String], table: &InterestTable) -> Vec<String> {
    if topic == CLUSTER_TOPIC || peer_recorded(message) {
        return peers.to_vec();
    }
    peers.iter().filter(|tag| table.wants(tag, topic)).cloned().collect()
}

/// Which of two connections to one peer to keep. ⇄ TypeScript `keepConnection`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    Existing,
    Incoming,
}

impl Keep {
    pub fn as_str(self) -> &'static str {
        match self {
            Keep::Existing => "existing",
            Keep::Incoming => "incoming",
        }
    }
}

/// The one dialed by the smaller tag wins; two dialed by the same end keep the
/// older. ⇄ TypeScript `keepConnection`.
pub fn keep_connection(local_tag: &str, remote_tag: &str, existing_dialer: &str, incoming_dialer: &str) -> Keep {
    if existing_dialer == incoming_dialer {
        return Keep::Existing;
    }
    let preferred = if local_tag < remote_tag { local_tag } else { remote_tag };
    if incoming_dialer == preferred {
        Keep::Incoming
    } else {
        Keep::Existing
    }
}

// ── Replay across instances (docs/REPLAY.md) ─────────────────────────────

/// How long a resume waits for another instance's answer.
pub const REPLAY_REQUEST_WAIT_MS: u64 = 1_000;
/// The largest answer, in bytes; a holder with more does not answer.
pub const REPLAY_ANSWER_MAX_BYTES: usize = 4 * 1024 * 1024;
/// The header an answer names its request in.
pub const REPLAY_REQUEST_HEADER: &str = "gatecast-replay";
/// The content type of an answer.
pub const REPLAY_ANSWER_TYPE: &str = "application/json";

/// `replay.request`, on `$gatecast.cluster`. ⇄ TypeScript `replayRequestMessage`.
pub fn replay_request_message(from: &str, subject: &str, since: &str, request_id: &str, reply_url: &str) -> Map {
    [("op", "replay.request"), ("from", from), ("subject", subject), ("since", since), ("requestId", request_id), ("replyUrl", reply_url)]
        .into_iter()
        .map(|(k, v)| (k.to_string(), s(v)))
        .collect()
}

/// A decoded `replay.request`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayRequest {
    pub subject: String,
    pub since: String,
    pub request_id: String,
    pub reply_url: String,
}

/// A `replay.request`'s fields, or `None` when malformed. ⇄ TypeScript `decodeReplayRequest`.
pub fn decode_replay_request(message: &Map) -> Option<ReplayRequest> {
    if text(message, "op").as_deref() != Some("replay.request") {
        return None;
    }
    let subject = text(message, "subject").filter(|t| !t.is_empty() && !t.contains('*'))?;
    let since = text(message, "since").filter(|t| !t.is_empty())?;
    let request_id = text(message, "requestId").filter(|t| is_nonce(t))?;
    let reply_url = text(message, "replyUrl").filter(|u| u.starts_with("http://") || u.starts_with("https://"))?;
    Some(ReplayRequest { subject, since, request_id, reply_url })
}

/// An answer's body, or `None` when it exceeds `max_bytes`. ⇄ TypeScript `replayAnswerBody`.
pub fn replay_answer_body(frames: &[String], max_bytes: usize) -> Option<String> {
    let body = object(vec![("frames", list(frames))]);
    (body.len() <= max_bytes).then_some(body)
}

/// An answer's frames, or `None` when malformed (each must be a JSON object's
/// text). ⇄ TypeScript `decodeReplayAnswer`.
pub fn decode_replay_answer(raw: &str) -> Option<Vec<String>> {
    let value = crate::json::parse(raw)?;
    let Some(Value::Array(frames)) = value.as_object()?.get("frames") else { return None };
    frames
        .iter()
        .map(|frame| match frame {
            Value::String(text) => match crate::json::parse(text) {
                Some(Value::Object(_)) => Some(text.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// An instance's pending `replay.request`s: each answered once, and only in
/// time. ⇄ TypeScript `ReplayAskBook`.
#[derive(Debug)]
pub struct ReplayAskBook {
    wait_ms: u64,
    pending: HashMap<String, (String, String, u64)>,
}

impl Default for ReplayAskBook {
    fn default() -> Self {
        Self::new(REPLAY_REQUEST_WAIT_MS)
    }
}

impl ReplayAskBook {
    pub fn new(wait_ms: u64) -> Self {
        ReplayAskBook { wait_ms, pending: HashMap::new() }
    }

    /// A request `id` for `topic` after `since`, sent at `now`.
    pub fn ask(&mut self, id: &str, topic: &str, since: &str, now: u64) {
        self.expire(now);
        self.pending.insert(id.to_string(), (topic.to_string(), since.to_string(), now));
    }

    /// An answer naming `id`: `(topic, since)` when pending and in time. Used either way.
    pub fn answer(&mut self, id: &str, now: u64) -> Option<(String, String)> {
        let (topic, since, sent) = self.pending.remove(id)?;
        (now.saturating_sub(sent) < self.wait_ms).then_some((topic, since))
    }

    /// Whether `id` is pending and in time, without using it.
    pub fn waiting(&self, id: &str, now: u64) -> bool {
        self.pending.get(id).is_some_and(|(_, _, sent)| now.saturating_sub(*sent) < self.wait_ms)
    }

    /// The wait for `id` is over: whether it was still pending.
    pub fn timeout(&mut self, id: &str) -> bool {
        self.pending.remove(id).is_some()
    }

    /// Forget requests no longer waited on.
    pub fn expire(&mut self, now: u64) {
        let wait = self.wait_ms;
        self.pending.retain(|_, (_, _, sent)| now.saturating_sub(*sent) < wait);
    }

    pub fn size(&self) -> usize {
        self.pending.len()
    }
}
