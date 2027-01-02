//! The gossip layer's pure rules (docs/GOSSIP.md): the cluster's membership
//! and failure detection by SWIM-style gossip over unicast UDP. The
//! configuration check, the datagram format (signed with the fleet secret),
//! the checks every datagram passes before it is read (networks, size,
//! signature, timestamp window, per-sender sequence numbers), the interest
//! digest, and the membership state machine itself — with the clock and the
//! random source injected, so both runtimes are held to the same sequences.
//!
//! Nothing here does I/O; `gatecast_proxy::gossip` runs it. ⇄ TypeScript
//! `gossip-rules.ts`, held to `test/fixtures/gossip.json`.

use std::collections::{BTreeMap, HashMap, HashSet};

use indexmap::IndexMap;

use crate::json::{Map, Value};
use crate::peer::is_peer_tag;

/// The first four bytes of every datagram (and the start of what is signed).
pub const GOSSIP_MAGIC: &[u8; 4] = b"GCG1";
/// The magic and the HMAC-SHA256 before the body.
pub const GOSSIP_HEADER_BYTES: usize = 36;
/// The largest datagram sent or accepted: under 1,200 bytes.
pub const GOSSIP_MAX_BYTES: usize = 1_150;
/// The UDP port when none is configured.
pub const GOSSIP_DEFAULT_PORT: u64 = 7946;
/// The protocol period: one member probed per period.
pub const GOSSIP_INTERVAL_MS: u64 = 1_000;
/// Members asked to probe for this one when a direct probe goes unanswered (k).
pub const GOSSIP_INDIRECT_PROBES: usize = 3;
/// The suspicion timeout is this many periods, times the scale.
pub const GOSSIP_SUSPICION_MULT: u64 = 4;
/// A membership change is piggybacked this many times, times the scale (λ).
pub const GOSSIP_RETRANSMIT_MULT: u64 = 4;
/// A datagram whose timestamp is further than this from now is refused.
pub const GOSSIP_WINDOW_MS: u64 = 30_000;
/// Sequence numbers remembered per sender.
pub const GOSSIP_REPLAY_WINDOW: u64 = 64;
/// Senders whose sequence numbers are remembered.
pub const GOSSIP_SENDERS_MAX: usize = 4_096;
/// Every this many periods, one membership sync (anti-entropy).
pub const GOSSIP_SYNC_EVERY: u64 = 30;
/// A dead (or departed) member is remembered this many periods.
pub const GOSSIP_DEAD_KEEP_PERIODS: u64 = 30;
/// Seeds are resolved again every this many periods.
pub const GOSSIP_RESOLVE_PERIODS: u64 = 30;
/// The shortest secret accepted.
pub const GOSSIP_SECRET_MIN_LENGTH: usize = 16;
/// Records in one datagram, at most.
pub const GOSSIP_RECORDS_MAX: usize = 64;

const MAX_SAFE: f64 = 9_007_199_254_740_991.0;

// ── Configuration ────────────────────────────────────────────────────────

/// The gossip layer's configuration — TypeScript's `GossipConfig`
/// (`startServer({ gossip })`; gatecast-server `"gossip"`, or `GOSSIP_*`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GossipConfig {
    /// The UDP port (default 7946; 0 picks a free one). (`GOSSIP_PORT`)
    pub port: Option<u64>,
    /// `host[:port]` entries (`GOSSIP_SEEDS`, comma-separated there). **Required.**
    pub seeds: Vec<String>,
    /// The fleet secret; default the peer transport's. (`GOSSIP_SECRET`)
    pub secret: Option<String>,
    /// Networks datagrams are accepted from; default the internal networks. (`GOSSIP_CIDRS`)
    pub cidrs: Option<String>,
    /// The protocol period, ms (default 1000). (`GOSSIP_INTERVAL_MS`)
    pub interval_ms: Option<u64>,
}

/// A configuration checked and with its defaults. ⇄ TypeScript `GossipSettings`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GossipSettings {
    pub port: u16,
    /// `host:port`, lower case, unique.
    pub seeds: Vec<String>,
    pub secret: String,
    /// Expanded CIDRs.
    pub cidrs: Vec<String>,
    pub interval_ms: u64,
}

/// What a configuration falls back on. ⇄ TypeScript `GossipDefaults`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GossipDefaults {
    /// The peer transport's secret, when it runs.
    pub secret: Option<String>,
    /// The server's internal networks, expanded.
    pub cidrs: Vec<String>,
}

fn js_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn json_str(s: &str) -> String {
    Value::String(s.to_string()).to_string()
}

/// An IPv4 address in dotted decimal, no leading zeros. ⇄ TypeScript `isIpv4`.
pub fn is_ipv4(value: &str) -> bool {
    let parts: Vec<&str> = value.split('.').collect();
    parts.len() == 4
        && parts.iter().all(|p| {
            !p.is_empty()
                && p.len() <= 3
                && p.bytes().all(|b| b.is_ascii_digit())
                && !(p.len() > 1 && p.starts_with('0'))
                && p.parse::<u32>().is_ok_and(|n| n <= 255)
        })
}

fn is_label(label: &str) -> bool {
    let b = label.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
}

fn is_host(value: &str) -> bool {
    if is_ipv4(value) {
        return true;
    }
    !value.is_empty() && value.len() <= 253 && value.split('.').all(is_label)
}

fn port_of(text: &str) -> Option<u64> {
    let b = text.as_bytes();
    if b.is_empty() || b.len() > 5 || !b.iter().all(u8::is_ascii_digit) || b[0] == b'0' {
        return None;
    }
    text.parse::<u64>().ok().filter(|p| *p <= 65_535)
}

/// `ip:port`, as a member's address is written. ⇄ TypeScript `isGossipAddr`.
pub fn is_gossip_addr(value: &str) -> bool {
    match value.rfind(':') {
        Some(colon) if colon > 0 => is_ipv4(&value[..colon]) && port_of(&value[colon + 1..]).is_some(),
        _ => false,
    }
}

/// The seeds as `host:port` (lower case, unique, in order), or the first
/// entry that is not one (`Err`). A missing port is `port`.
/// ⇄ TypeScript `gossipSeeds` given a list.
pub fn gossip_seeds<S: AsRef<str>>(raw: &[S], port: u64) -> Result<Vec<String>, String> {
    let mut seeds: Vec<String> = Vec::new();
    for item in raw {
        let trimmed = item.as_ref().trim();
        let entry = trimmed.to_lowercase();
        if entry.is_empty() {
            continue;
        }
        let (host, seed_port) = match entry.rfind(':') {
            Some(colon) => (&entry[..colon], port_of(&entry[colon + 1..])),
            None => (entry.as_str(), (port > 0).then_some(port)),
        };
        let Some(seed_port) = seed_port.filter(|_| is_host(host)) else {
            return Err(trimmed.to_string());
        };
        let seed = format!("{host}:{seed_port}");
        if !seeds.contains(&seed) {
            seeds.push(seed);
        }
    }
    Ok(seeds)
}

/// [`gossip_seeds`] of a comma-separated string (`GOSSIP_SEEDS`).
pub fn gossip_seeds_from_str(raw: &str, port: u64) -> Result<Vec<String>, String> {
    gossip_seeds(&raw.split(',').collect::<Vec<_>>(), port)
}

fn cidrs_of(raw: &str) -> Vec<String> {
    crate::net::expand_rules(&crate::config::split_list(Some(raw)))
}

/// Why `config` cannot run, or `None` when it can. ⇄ TypeScript `gossipConfigError`.
pub fn gossip_config_error(config: &GossipConfig, defaults: &GossipDefaults) -> Option<String> {
    let port = config.port.unwrap_or(GOSSIP_DEFAULT_PORT);
    if port > 65_535 {
        return Some("gossip: port must be a whole number from 0 to 65535".into());
    }
    match gossip_seeds(&config.seeds, port) {
        Err(bad) => return Some(format!("gossip: seeds must be host[:port] (IPv4 or a DNS name), not {}", json_str(&bad))),
        Ok(seeds) if seeds.is_empty() => {
            return Some(
                "gossip needs at least one seed (gossip.seeds, GOSSIP_SEEDS): a DNS name resolving to every instance, or host:port entries".into(),
            )
        }
        Ok(_) => {}
    }
    let secret = config.secret.as_deref().or(defaults.secret.as_deref()).unwrap_or("");
    if secret.is_empty() {
        return Some("gossip needs the fleet secret (gossip.secret, GOSSIP_SECRET; default the peer transport's)".into());
    }
    if js_len(secret) < GOSSIP_SECRET_MIN_LENGTH {
        return Some(format!("gossip: the secret must be at least {GOSSIP_SECRET_MIN_LENGTH} characters"));
    }
    if config.interval_ms.unwrap_or(GOSSIP_INTERVAL_MS) == 0 {
        return Some("gossip: intervalMs must be a positive whole number".into());
    }
    let cidrs = match config.cidrs.as_deref() {
        Some(raw) => cidrs_of(raw),
        None => defaults.cidrs.clone(),
    };
    if cidrs.is_empty() {
        return Some("gossip: set the networks datagrams are accepted from (gossip.cidrs, GOSSIP_CIDRS, or the internal networks)".into());
    }
    None
}

/// `config` checked ([`gossip_config_error`]) and with its defaults. ⇄ TypeScript `resolveGossip`.
pub fn resolve_gossip(config: &GossipConfig, defaults: &GossipDefaults) -> Result<GossipSettings, String> {
    if let Some(why) = gossip_config_error(config, defaults) {
        return Err(why);
    }
    let port = config.port.unwrap_or(GOSSIP_DEFAULT_PORT);
    Ok(GossipSettings {
        port: port as u16,
        seeds: gossip_seeds(&config.seeds, port)?,
        secret: config.secret.clone().or_else(|| defaults.secret.clone()).unwrap_or_default(),
        cidrs: match config.cidrs.as_deref() {
            Some(raw) => cidrs_of(raw),
            None => defaults.cidrs.clone(),
        },
        interval_ms: config.interval_ms.unwrap_or(GOSSIP_INTERVAL_MS),
    })
}

// ── Scale ────────────────────────────────────────────────────────────────

/// ⌈log10(n + 1)⌉, the digits of `live` (at least 1). ⇄ TypeScript `gossipScale`.
pub fn gossip_scale(live: u64) -> u64 {
    live.max(1).to_string().len() as u64
}

/// How long a suspect member has to refute. ⇄ TypeScript `gossipSuspicionMs`.
pub fn gossip_suspicion_ms(live: u64, interval_ms: u64) -> u64 {
    GOSSIP_SUSPICION_MULT * gossip_scale(live) * interval_ms
}

/// How many datagrams piggyback one change. ⇄ TypeScript `gossipRetransmits`.
pub fn gossip_retransmits(live: u64) -> u64 {
    GOSSIP_RETRANSMIT_MULT * gossip_scale(live)
}

// ── The interest digest ──────────────────────────────────────────────────

/// The digest of an interest list: the first 8 bytes of SHA-256 over the
/// JSON array of its patterns, unique and sorted by their UTF-8 bytes, in
/// hex. ⇄ TypeScript `interestHash`.
pub fn interest_hash<S: AsRef<str>>(patterns: &[S]) -> String {
    use sha2::Digest;
    let mut sorted: Vec<String> = patterns.iter().map(|p| p.as_ref().to_string()).collect::<HashSet<_>>().into_iter().collect();
    sorted.sort();
    let text = Value::Array(sorted.into_iter().map(Value::String).collect()).to_string();
    let digest = sha2::Sha256::digest(text.as_bytes());
    digest[..8].iter().map(|b| format!("{b:02x}")).collect()
}

// ── Datagrams ────────────────────────────────────────────────────────────

/// A member's state. ⇄ TypeScript `MemberState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemberState {
    Alive,
    Suspect,
    Dead,
    Left,
}

impl MemberState {
    pub fn as_str(self) -> &'static str {
        match self {
            MemberState::Alive => "alive",
            MemberState::Suspect => "suspect",
            MemberState::Dead => "dead",
            MemberState::Left => "left",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "alive" => Some(MemberState::Alive),
            "suspect" => Some(MemberState::Suspect),
            "dead" => Some(MemberState::Dead),
            "left" => Some(MemberState::Left),
            _ => None,
        }
    }

    /// Alive or suspect.
    pub fn live(self) -> bool {
        matches!(self, MemberState::Alive | MemberState::Suspect)
    }

    fn rank(self) -> u8 {
        match self {
            MemberState::Alive => 0,
            MemberState::Suspect => 1,
            MemberState::Dead | MemberState::Left => 2,
        }
    }

    /// Every state, in the order metrics report them.
    pub const ALL: [MemberState; 4] = [MemberState::Alive, MemberState::Suspect, MemberState::Dead, MemberState::Left];
}

/// One member, as gossip carries it. ⇄ TypeScript `MemberRecord`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberRecord {
    /// The instance tag.
    pub i: String,
    /// Its `callbackBaseUrl`.
    pub b: Option<String>,
    /// Its gossip address, `ip:port` (left out of a member's own record).
    pub a: Option<String>,
    /// Its incarnation.
    pub n: u64,
    pub st: MemberState,
    /// The version of its interest list.
    pub v: u64,
    /// The digest of its interest list.
    pub h: Option<String>,
}

/// What a datagram is. ⇄ TypeScript `GossipKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GossipKind {
    Ping,
    Ack,
    PingReq,
    Sync,
    Members,
    Leave,
}

impl GossipKind {
    pub fn as_str(self) -> &'static str {
        match self {
            GossipKind::Ping => "ping",
            GossipKind::Ack => "ack",
            GossipKind::PingReq => "ping-req",
            GossipKind::Sync => "sync",
            GossipKind::Members => "members",
            GossipKind::Leave => "leave",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "ping" => Some(GossipKind::Ping),
            "ack" => Some(GossipKind::Ack),
            "ping-req" => Some(GossipKind::PingReq),
            "sync" => Some(GossipKind::Sync),
            "members" => Some(GossipKind::Members),
            "leave" => Some(GossipKind::Leave),
            _ => None,
        }
    }
}

/// A datagram's body. ⇄ TypeScript `GossipBody`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GossipBody {
    pub k: GossipKind,
    pub f: String,
    pub s: u64,
    pub t: u64,
    pub p: Option<u64>,
    pub x: Option<String>,
    pub c: Option<String>,
    pub me: Option<MemberRecord>,
    pub m: Option<Vec<MemberRecord>>,
}

impl GossipBody {
    /// A body with only the fields every datagram has.
    pub fn new(k: GossipKind, f: &str, s: u64, t: u64) -> Self {
        GossipBody { k, f: f.to_string(), s, t, p: None, x: None, c: None, me: None, m: None }
    }
}

fn number(n: u64) -> Value {
    Value::Number(n.to_string())
}

/// A record as a JSON object, keys in the wire order.
pub fn record_json(record: &MemberRecord) -> Map {
    let mut out = Map::new();
    out.insert("i".into(), Value::String(record.i.clone()));
    if let Some(b) = &record.b {
        out.insert("b".into(), Value::String(b.clone()));
    }
    if let Some(a) = &record.a {
        out.insert("a".into(), Value::String(a.clone()));
    }
    out.insert("n".into(), number(record.n));
    out.insert("st".into(), Value::String(record.st.as_str().into()));
    out.insert("v".into(), number(record.v));
    if let Some(h) = &record.h {
        out.insert("h".into(), Value::String(h.clone()));
    }
    out
}

/// A body as a JSON object, keys in the wire order.
pub fn body_json(body: &GossipBody) -> Map {
    let mut out = Map::new();
    out.insert("k".into(), Value::String(body.k.as_str().into()));
    out.insert("f".into(), Value::String(body.f.clone()));
    out.insert("s".into(), number(body.s));
    out.insert("t".into(), number(body.t));
    if let Some(p) = body.p {
        out.insert("p".into(), number(p));
    }
    if let Some(x) = &body.x {
        out.insert("x".into(), Value::String(x.clone()));
    }
    if let Some(c) = &body.c {
        out.insert("c".into(), Value::String(c.clone()));
    }
    if let Some(me) = &body.me {
        out.insert("me".into(), Value::Object(record_json(me)));
    }
    if let Some(m) = &body.m {
        out.insert("m".into(), Value::Array(m.iter().map(|r| Value::Object(record_json(r))).collect()));
    }
    out
}

/// A body as the JSON text sent. ⇄ TypeScript `encodeGossipBody`.
pub fn encode_gossip_body(body: &GossipBody) -> String {
    Value::Object(body_json(body)).to_string()
}

/// The bytes a body takes as a datagram, unpadded. ⇄ TypeScript `gossipSize`.
pub fn gossip_size(body: &GossipBody) -> usize {
    GOSSIP_HEADER_BYTES + encode_gossip_body(body).len()
}

fn sign(secret: &str, parts: &[&[u8]]) -> [u8; 32] {
    use hmac::{Hmac, Mac};
    let mut mac = <Hmac<sha2::Sha256> as Mac>::new_from_slice(secret.as_bytes()).expect("any key length");
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().into()
}

/// A datagram: `GCG1`, HMAC-SHA256 with the secret over `GCG1` and the
/// body, then the body, padded with spaces to `pad_to` bytes. ⇄ TypeScript `encodeGossip`.
pub fn encode_gossip(secret: &str, body: &GossipBody, pad_to: usize) -> Vec<u8> {
    let mut text = encode_gossip_body(body).into_bytes();
    let size = GOSSIP_HEADER_BYTES + text.len();
    if pad_to > size {
        text.resize(text.len() + pad_to - size, b' ');
    }
    let mac = sign(secret, &[GOSSIP_MAGIC, &text]);
    let mut out = Vec::with_capacity(GOSSIP_HEADER_BYTES + text.len());
    out.extend_from_slice(GOSSIP_MAGIC);
    out.extend_from_slice(&mac);
    out.extend_from_slice(&text);
    out
}

fn whole(value: Option<&Value>) -> Option<u64> {
    match value {
        Some(Value::Number(text)) => {
            let n: f64 = text.parse().ok()?;
            (n.is_finite() && n.fract() == 0.0 && (0.0..=MAX_SAFE).contains(&n)).then_some(n as u64)
        }
        _ => None,
    }
}

fn string(value: Option<&Value>) -> Option<&str> {
    match value {
        Some(Value::String(s)) => Some(s),
        _ => None,
    }
}

fn is_base(value: &str) -> bool {
    let rest = value.strip_prefix("http://").or_else(|| value.strip_prefix("https://"));
    match rest {
        Some(rest) => (1..=240).contains(&rest.len()) && rest.bytes().all(|b| (0x21..=0x7e).contains(&b)),
        None => false,
    }
}

fn is_hash(value: &str) -> bool {
    value.len() == 16 && value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A record from JSON, or `None` when it is malformed.
pub fn decode_record(value: &Value) -> Option<MemberRecord> {
    let r = value.as_object()?;
    let i = string(r.get("i")).filter(|i| is_peer_tag(i))?;
    let n = whole(r.get("n"))?;
    let v = whole(r.get("v"))?;
    let st = MemberState::parse(string(r.get("st"))?)?;
    let b = match r.get("b") {
        None => None,
        Some(Value::String(b)) if is_base(b) => Some(b.clone()),
        Some(_) => return None,
    };
    let a = match r.get("a") {
        None => None,
        Some(Value::String(a)) if is_gossip_addr(a) => Some(a.clone()),
        Some(_) => return None,
    };
    let h = match r.get("h") {
        None => None,
        Some(Value::String(h)) if is_hash(h) => Some(h.clone()),
        Some(_) => return None,
    };
    Some(MemberRecord { i: i.to_string(), b, a, n, st, v, h })
}

/// A body from its JSON text, or `None` when it is malformed.
/// ⇄ TypeScript `decodeGossipBody`.
pub fn decode_gossip_body(text: &str) -> Option<GossipBody> {
    let value = crate::json::parse(text)?;
    let v = value.as_object()?;
    let k = GossipKind::parse(string(v.get("k"))?)?;
    let f = string(v.get("f")).filter(|f| is_peer_tag(f))?;
    let s = whole(v.get("s"))?;
    let t = whole(v.get("t"))?;
    let mut body = GossipBody::new(k, f, s, t);
    if v.get("p").is_some() {
        body.p = Some(whole(v.get("p"))?);
    }
    if let Some(x) = v.get("x") {
        body.x = Some(string(Some(x)).filter(|x| is_peer_tag(x))?.to_string());
    }
    if let Some(c) = v.get("c") {
        body.c = Some(string(Some(c)).filter(|c| c.is_empty() || is_peer_tag(c))?.to_string());
    }
    if let Some(me) = v.get("me") {
        let me = decode_record(me).filter(|me| me.i == body.f)?;
        body.me = Some(me);
    }
    if let Some(m) = v.get("m") {
        let Value::Array(items) = m else { return None };
        if items.len() > GOSSIP_RECORDS_MAX {
            return None;
        }
        body.m = Some(items.iter().map(decode_record).collect::<Option<Vec<_>>>()?);
    }
    let complete = match body.k {
        GossipKind::Ping | GossipKind::Ack => body.p.is_some(),
        GossipKind::PingReq => body.p.is_some() && body.x.is_some(),
        GossipKind::Leave => body.me.is_some(),
        GossipKind::Sync | GossipKind::Members => true,
    };
    complete.then_some(body)
}

/// Why a datagram was dropped. ⇄ TypeScript `GossipReject`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GossipReject {
    Network,
    Oversize,
    Malformed,
    Signature,
    Stale,
    Replay,
}

impl GossipReject {
    pub fn as_str(self) -> &'static str {
        match self {
            GossipReject::Network => "network",
            GossipReject::Oversize => "oversize",
            GossipReject::Malformed => "malformed",
            GossipReject::Signature => "signature",
            GossipReject::Stale => "stale",
            GossipReject::Replay => "replay",
        }
    }
}

/// A datagram's body, once its signature checks out and its timestamp is
/// within `GOSSIP_WINDOW_MS` of `now`; else why not. ⇄ TypeScript `decodeGossip`.
pub fn decode_gossip(secret: &str, datagram: &[u8], now: u64) -> Result<GossipBody, GossipReject> {
    if datagram.len() > GOSSIP_MAX_BYTES {
        return Err(GossipReject::Oversize);
    }
    if datagram.len() < GOSSIP_HEADER_BYTES + 2 || &datagram[..4] != GOSSIP_MAGIC {
        return Err(GossipReject::Malformed);
    }
    let text = &datagram[GOSSIP_HEADER_BYTES..];
    let want = sign(secret, &[GOSSIP_MAGIC, text]);
    let mut diff = 0u8;
    for (a, b) in want.iter().zip(&datagram[4..GOSSIP_HEADER_BYTES]) {
        diff |= a ^ b;
    }
    if diff != 0 {
        return Err(GossipReject::Signature);
    }
    let text = std::str::from_utf8(text).map_err(|_| GossipReject::Malformed)?;
    let body = decode_gossip_body(text).ok_or(GossipReject::Malformed)?;
    if now.abs_diff(body.t) > GOSSIP_WINDOW_MS {
        return Err(GossipReject::Stale);
    }
    Ok(body)
}

/// Per-sender sequence numbers, each accepted once and only within the
/// last `window` of the highest seen. ⇄ TypeScript `GossipReplayGuard`.
#[derive(Debug)]
pub struct GossipReplayGuard {
    senders: IndexMap<String, (u64, HashSet<u64>)>,
    window: u64,
    max_senders: usize,
}

impl Default for GossipReplayGuard {
    fn default() -> Self {
        Self::new(GOSSIP_REPLAY_WINDOW, GOSSIP_SENDERS_MAX)
    }
}

impl GossipReplayGuard {
    pub fn new(window: u64, max_senders: usize) -> Self {
        GossipReplayGuard { senders: IndexMap::new(), window, max_senders }
    }

    /// Whether `seq` from `from` is new; it is remembered when it is.
    pub fn accept(&mut self, from: &str, seq: u64) -> bool {
        let Some(entry) = self.senders.shift_remove(from) else {
            self.senders.insert(from.to_string(), (seq, HashSet::from([seq])));
            if self.senders.len() > self.max_senders {
                self.senders.shift_remove_index(0);
            }
            return true;
        };
        self.senders.insert(from.to_string(), entry);
        let (high, seen) = self.senders.get_mut(from).expect("just inserted");
        if seq > *high {
            *high = seq;
            seen.insert(seq);
            if seq >= self.window {
                let floor = seq - self.window;
                seen.retain(|old| *old > floor);
            }
            return true;
        }
        if (*high >= self.window && seq <= *high - self.window) || seen.contains(&seq) {
            return false;
        }
        seen.insert(seq);
        true
    }

    pub fn len(&self) -> usize {
        self.senders.len()
    }

    pub fn is_empty(&self) -> bool {
        self.senders.is_empty()
    }
}

/// Every check a datagram passes before it is read: the network, its size,
/// its signature, its timestamp, its sequence number. ⇄ TypeScript `GossipInbox`.
#[derive(Debug)]
pub struct GossipInbox {
    secret: String,
    cidrs: Vec<String>,
    guard: GossipReplayGuard,
}

impl GossipInbox {
    pub fn new(secret: &str, cidrs: &[String]) -> Self {
        GossipInbox { secret: secret.to_string(), cidrs: cidrs.to_vec(), guard: GossipReplayGuard::default() }
    }

    pub fn accept(&mut self, datagram: &[u8], from_ip: &str, now: u64) -> Result<GossipBody, GossipReject> {
        if self.cidrs.is_empty() || !crate::net::matches_any(Some(from_ip), &self.cidrs) {
            return Err(GossipReject::Network);
        }
        let body = decode_gossip(&self.secret, datagram, now)?;
        if !self.guard.accept(&body.f, body.s) {
            return Err(GossipReject::Replay);
        }
        Ok(body)
    }
}

// ── Membership ───────────────────────────────────────────────────────────

/// Whether what `incoming` says of a member replaces what `current` says.
/// ⇄ TypeScript `gossipOverrides`.
pub fn gossip_overrides(incoming: &MemberRecord, current: &MemberRecord) -> bool {
    if incoming.n != current.n {
        return incoming.n > current.n;
    }
    if incoming.st.rank() != current.st.rank() {
        return incoming.st.rank() > current.st.rank();
    }
    incoming.st == MemberState::Alive && current.st == MemberState::Alive && incoming.v > current.v
}

/// The deterministic random source (xorshift32). ⇄ TypeScript `GossipRandom`.
#[derive(Debug, Clone)]
pub struct GossipRandom(u32);

impl GossipRandom {
    pub fn new(seed: u32) -> Self {
        GossipRandom(if seed == 0 { 0x9e37_79b9 } else { seed })
    }

    pub fn next_u32(&mut self) -> u32 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        self.0 = x;
        x
    }

    /// A whole number below `n` (n ≥ 1).
    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u32() as usize) % n
    }
}

/// A datagram to send. ⇄ TypeScript `GossipOut`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GossipOut {
    pub to: String,
    pub body: GossipBody,
    pub pad: usize,
}

/// What changed. ⇄ TypeScript `GossipEvent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GossipEvent {
    /// `from` `None`: a member learned; `to` `None`: one forgotten.
    State { tag: String, from: Option<MemberState>, to: Option<MemberState> },
    /// This instance refuted what another said of it.
    Refuted { incarnation: u64 },
}

/// ⇄ TypeScript `GossipMachineOptions`.
#[derive(Debug, Clone)]
pub struct GossipMachineOptions {
    pub tag: String,
    pub base: Option<String>,
    pub interval_ms: u64,
    pub seed: u32,
    pub seq: u64,
    pub now: u64,
}

#[derive(Debug)]
struct Member {
    rec: MemberRecord,
    since: u64,
}

#[derive(Debug)]
struct Update {
    id: u64,
    rec: MemberRecord,
    sent: u64,
}

#[derive(Debug)]
struct Probe {
    id: u64,
    target: String,
    indirect_at: u64,
    acked: bool,
    indirect: bool,
}

#[derive(Debug)]
struct Relay {
    requester: String,
    probe: u64,
    budget: usize,
    expires: u64,
}

#[derive(Default)]
struct Fields {
    p: Option<u64>,
    x: Option<String>,
    c: Option<String>,
}

/// SWIM, as a state machine, with the clock and the random source injected.
/// ⇄ TypeScript `GossipMachine`; see docs/GOSSIP.md.
#[derive(Debug)]
pub struct GossipMachine {
    tag: String,
    interval_ms: u64,
    random: GossipRandom,
    me: MemberRecord,
    seq: u64,
    members: BTreeMap<String, Member>,
    order: Vec<String>,
    order_at: usize,
    queue: Vec<Update>,
    next_update: u64,
    probe: Option<Probe>,
    probe_ids: u64,
    next_probe_at: u64,
    period: u64,
    relays: HashMap<u64, Relay>,
    syncing: HashMap<String, u64>,
    seeds: Vec<String>,
    events: Vec<GossipEvent>,
}

impl GossipMachine {
    pub fn new(options: GossipMachineOptions) -> Self {
        GossipMachine {
            me: MemberRecord { i: options.tag.clone(), b: options.base, a: None, n: 0, st: MemberState::Alive, v: 0, h: None },
            tag: options.tag,
            interval_ms: options.interval_ms,
            random: GossipRandom::new(options.seed),
            seq: options.seq,
            members: BTreeMap::new(),
            order: Vec::new(),
            order_at: 0,
            queue: Vec::new(),
            next_update: 1,
            probe: None,
            probe_ids: 0,
            next_probe_at: options.now,
            period: 0,
            relays: HashMap::new(),
            syncing: HashMap::new(),
            seeds: Vec::new(),
            events: Vec::new(),
        }
    }

    pub fn tag(&self) -> &str {
        &self.tag
    }

    /// This instance's own record.
    pub fn self_record(&self) -> MemberRecord {
        self.me.clone()
    }

    /// Every member known but this one, by tag.
    pub fn list(&self) -> Vec<MemberRecord> {
        self.members.values().map(|m| m.rec.clone()).collect()
    }

    /// Live members, this one included.
    pub fn live(&self) -> u64 {
        1 + self.members.values().filter(|m| m.rec.st.live()).count() as u64
    }

    /// The addresses to join through.
    pub fn set_seeds(&mut self, addrs: &[String]) {
        let mut seeds: Vec<String> = addrs.iter().cloned().collect::<HashSet<_>>().into_iter().collect();
        seeds.sort();
        self.seeds = seeds;
    }

    /// This instance's interest digest; a change is gossiped.
    pub fn set_digest(&mut self, version: u64, hash: Option<&str>) {
        if self.me.v == version && self.me.h.as_deref() == hash {
            return;
        }
        self.me.v = version;
        self.me.h = hash.map(str::to_string);
        if self.me.st == MemberState::Alive {
            let me = self.me.clone();
            self.enqueue(&me);
        }
    }

    /// What changed since the last call.
    pub fn take_events(&mut self) -> Vec<GossipEvent> {
        std::mem::take(&mut self.events)
    }

    /// When `poll` next has something to do.
    pub fn next_wake(&self, now: u64) -> u64 {
        let mut wake = self.next_probe_at;
        if let Some(probe) = self.probe.as_ref().filter(|p| !p.acked && !p.indirect) {
            wake = wake.min(probe.indirect_at);
        }
        let suspicion = gossip_suspicion_ms(self.live(), self.interval_ms);
        let keep = GOSSIP_DEAD_KEEP_PERIODS * self.interval_ms;
        for m in self.members.values() {
            match m.rec.st {
                MemberState::Suspect => wake = wake.min(m.since + suspicion),
                MemberState::Dead | MemberState::Left => wake = wake.min(m.since + keep),
                MemberState::Alive => {}
            }
        }
        now.max(wake)
    }

    // ── Time passing ─────────────────────────────────────────────────────

    /// Whatever is due at `now`.
    pub fn poll(&mut self, now: u64) -> Vec<GossipOut> {
        let mut out = Vec::new();
        self.relays.retain(|_, r| now < r.expires);
        self.syncing.retain(|_, until| now < *until);

        let due = self.probe.as_ref().filter(|p| !p.acked && !p.indirect && now >= p.indirect_at).map(|p| (p.id, p.target.clone()));
        if let Some((id, target)) = due {
            if let Some(probe) = self.probe.as_mut() {
                probe.indirect = true;
            }
            let candidates: Vec<String> =
                self.reachable(|m| m.rec.st == MemberState::Alive && m.rec.i != target).into_iter().filter_map(|m| m.a).collect();
            for helper in self.pick(&candidates, GOSSIP_INDIRECT_PROBES) {
                self.send(&mut out, now, GossipKind::PingReq, Fields { p: Some(id), x: Some(target.clone()), c: None }, &helper, GOSSIP_MAX_BYTES, GOSSIP_MAX_BYTES);
            }
        }

        if now >= self.next_probe_at {
            if let Some(probe) = self.probe.take() {
                if !probe.acked {
                    self.suspect(&probe.target, now);
                }
            }
            self.period += 1;
            self.next_probe_at = now + self.interval_ms;
            if let Some((tag, addr)) = self.next_target() {
                self.probe_ids += 1;
                let id = self.probe_ids;
                self.probe = Some(Probe { id, target: tag, indirect_at: now + self.interval_ms / 2, acked: false, indirect: false });
                self.send(&mut out, now, GossipKind::Ping, Fields { p: Some(id), ..Fields::default() }, &addr, GOSSIP_MAX_BYTES, GOSSIP_MAX_BYTES);
            }
            let alone = self.live() == 1;
            if alone && !self.seeds.is_empty() {
                let seeds = self.seeds.clone();
                for seed in self.pick(&seeds, GOSSIP_INDIRECT_PROBES) {
                    self.sync(&mut out, now, &seed);
                }
            } else if self.period.is_multiple_of(GOSSIP_SYNC_EVERY) {
                let others: Vec<String> = self.reachable(|_| true).into_iter().filter_map(|m| m.a).collect();
                let from = if self.seeds.is_empty() { others } else { self.seeds.clone() };
                if !from.is_empty() {
                    let at = self.random.below(from.len());
                    self.sync(&mut out, now, &from[at]);
                }
            }
        }

        let suspicion = gossip_suspicion_ms(self.live(), self.interval_ms);
        let tags: Vec<String> = self.members.keys().cloned().collect();
        for tag in &tags {
            let due = self.members.get(tag).is_some_and(|m| m.rec.st == MemberState::Suspect && now >= m.since + suspicion);
            if due {
                self.set_state(tag, MemberState::Dead, now);
            }
        }
        let keep = GOSSIP_DEAD_KEEP_PERIODS * self.interval_ms;
        for tag in &tags {
            let due = self
                .members
                .get(tag)
                .is_some_and(|m| matches!(m.rec.st, MemberState::Dead | MemberState::Left) && now >= m.since + keep);
            if due {
                self.forget(tag);
            }
        }
        out
    }

    /// Stopping in order: every live member is told, directly.
    pub fn leave(&mut self, now: u64) -> Vec<GossipOut> {
        let mut out = Vec::new();
        if self.me.st == MemberState::Left {
            return out;
        }
        self.me.n += 1;
        self.me.st = MemberState::Left;
        self.queue.clear();
        let addrs: Vec<String> = self.reachable(|_| true).into_iter().filter_map(|m| m.a).collect();
        for addr in addrs {
            self.send(&mut out, now, GossipKind::Leave, Fields::default(), &addr, GOSSIP_MAX_BYTES, 0);
        }
        out
    }

    // ── Datagrams arriving ───────────────────────────────────────────────

    /// A datagram from `from` (`ip:port`) of `bytes` bytes, already checked.
    pub fn receive(&mut self, now: u64, from: &str, body: &GossipBody, bytes: usize) -> Vec<GossipOut> {
        let mut out = Vec::new();
        if body.f == self.tag || self.me.st == MemberState::Left {
            return out;
        }
        if let Some(me) = &body.me {
            let mut me = me.clone();
            me.a = Some(from.to_string());
            self.apply(me, now);
        }
        for record in body.m.iter().flatten() {
            self.apply(record.clone(), now);
        }
        // Never more bytes back than arrived: gossip cannot amplify.
        let budget = bytes.min(GOSSIP_MAX_BYTES);
        match body.k {
            GossipKind::Ping => {
                self.send(&mut out, now, GossipKind::Ack, Fields { p: body.p, ..Fields::default() }, from, budget, 0);
            }
            GossipKind::Ack => {
                if let Some(probe) = self.probe.as_mut().filter(|p| !p.acked && body.p == Some(p.id)) {
                    probe.acked = true;
                } else if let Some(relay) = body.p.and_then(|p| self.relays.remove(&p)) {
                    self.send(&mut out, now, GossipKind::Ack, Fields { p: Some(relay.probe), ..Fields::default() }, &relay.requester, relay.budget, 0);
                }
            }
            GossipKind::PingReq => {
                let target = body.x.as_deref().and_then(|x| self.members.get(x));
                if let Some(addr) = target.filter(|t| t.rec.st.live() && t.rec.i != self.tag).and_then(|t| t.rec.a.clone()) {
                    self.probe_ids += 1;
                    let id = self.probe_ids;
                    self.relays.insert(id, Relay { requester: from.to_string(), probe: body.p.unwrap_or(0), budget, expires: now + self.interval_ms });
                    self.send(&mut out, now, GossipKind::Ping, Fields { p: Some(id), ..Fields::default() }, &addr, budget, budget);
                }
            }
            GossipKind::Sync => {
                let cursor = body.c.clone().unwrap_or_default();
                self.page(&mut out, now, from, &cursor, budget);
            }
            GossipKind::Members => {
                if self.syncing.contains_key(from) {
                    match &body.c {
                        None => {
                            self.syncing.remove(from);
                        }
                        Some(c) => {
                            self.syncing.insert(from.to_string(), now + 2 * self.interval_ms);
                            self.send(&mut out, now, GossipKind::Sync, Fields { c: Some(c.clone()), ..Fields::default() }, from, GOSSIP_MAX_BYTES, GOSSIP_MAX_BYTES);
                        }
                    }
                }
            }
            GossipKind::Leave => {}
        }
        out
    }

    // ── Membership ───────────────────────────────────────────────────────

    fn apply(&mut self, record: MemberRecord, now: u64) {
        if record.i == self.tag {
            // Only this instance speaks for itself: anything newer is refuted.
            if self.me.st != MemberState::Left && gossip_overrides(&record, &self.me) {
                self.me.n = record.n + 1;
                self.events.push(GossipEvent::Refuted { incarnation: self.me.n });
                let me = self.me.clone();
                self.enqueue(&me);
            }
            return;
        }
        let Some(current) = self.members.get_mut(&record.i) else {
            if !record.st.live() || record.a.is_none() {
                return;
            }
            let at = self.order_at + self.random.below(self.order.len() - self.order_at + 1);
            self.order.insert(at, record.i.clone());
            self.events.push(GossipEvent::State { tag: record.i.clone(), from: None, to: Some(record.st) });
            self.enqueue(&record);
            self.members.insert(record.i.clone(), Member { rec: record, since: now });
            return;
        };
        if !gossip_overrides(&record, &current.rec) {
            return;
        }
        let was = current.rec.st;
        let mut next = record;
        if next.a.is_none() {
            next.a = current.rec.a.clone();
        }
        current.rec = next;
        if was != current.rec.st {
            current.since = now;
            self.events.push(GossipEvent::State { tag: current.rec.i.clone(), from: Some(was), to: Some(current.rec.st) });
        }
        let rec = current.rec.clone();
        self.enqueue(&rec);
    }

    fn set_state(&mut self, tag: &str, st: MemberState, now: u64) {
        let Some(member) = self.members.get_mut(tag) else { return };
        let was = member.rec.st;
        member.rec.st = st;
        member.since = now;
        let rec = member.rec.clone();
        self.events.push(GossipEvent::State { tag: tag.to_string(), from: Some(was), to: Some(st) });
        self.enqueue(&rec);
    }

    fn suspect(&mut self, tag: &str, now: u64) {
        if self.members.get(tag).is_some_and(|m| m.rec.st == MemberState::Alive) {
            self.set_state(tag, MemberState::Suspect, now);
        }
    }

    fn forget(&mut self, tag: &str) {
        let Some(m) = self.members.remove(tag) else { return };
        if let Some(at) = self.order.iter().position(|t| t == tag) {
            self.order.remove(at);
            if at < self.order_at {
                self.order_at -= 1;
            }
        }
        self.queue.retain(|u| u.rec.i != tag);
        self.events.push(GossipEvent::State { tag: tag.to_string(), from: Some(m.rec.st), to: None });
    }

    fn enqueue(&mut self, record: &MemberRecord) {
        self.queue.retain(|u| u.rec.i != record.i);
        self.queue.push(Update { id: self.next_update, rec: record.clone(), sent: 0 });
        self.next_update += 1;
    }

    /// Live members with an address, by tag, for which `keep` holds.
    fn reachable(&self, keep: impl Fn(&Member) -> bool) -> Vec<MemberRecord> {
        self.members.values().filter(|m| m.rec.st.live() && m.rec.a.is_some() && keep(m)).map(|m| m.rec.clone()).collect()
    }

    /// Up to `k` of `items`, at random.
    fn pick(&mut self, items: &[String], k: usize) -> Vec<String> {
        let mut copy = items.to_vec();
        let n = k.min(copy.len());
        for i in 0..n {
            let j = i + self.random.below(copy.len() - i);
            copy.swap(i, j);
        }
        copy.truncate(n);
        copy
    }

    /// The next member to probe: its tag and address.
    fn next_target(&mut self) -> Option<(String, String)> {
        for _ in 0..2 {
            while self.order_at < self.order.len() {
                let tag = self.order[self.order_at].clone();
                self.order_at += 1;
                if let Some(m) = self.members.get(&tag).filter(|m| m.rec.st.live()) {
                    if let Some(a) = &m.rec.a {
                        return Some((tag, a.clone()));
                    }
                }
            }
            let mut tags: Vec<String> = self.reachable(|_| true).into_iter().map(|m| m.i).collect();
            for i in (1..tags.len()).rev() {
                let j = self.random.below(i + 1);
                tags.swap(i, j);
            }
            let empty = tags.is_empty();
            self.order = tags;
            self.order_at = 0;
            if empty {
                return None;
            }
        }
        None
    }

    // ── Datagrams leaving ────────────────────────────────────────────────

    fn sync(&mut self, out: &mut Vec<GossipOut>, now: u64, addr: &str) {
        self.syncing.insert(addr.to_string(), now + 2 * self.interval_ms);
        self.send(out, now, GossipKind::Sync, Fields::default(), addr, GOSSIP_MAX_BYTES, GOSSIP_MAX_BYTES);
    }

    fn page(&mut self, out: &mut Vec<GossipOut>, now: u64, to: &str, cursor: &str, budget: usize) {
        let mut body = GossipBody::new(GossipKind::Members, &self.tag, self.seq, now);
        body.me = Some(self.me.clone());
        if gossip_size(&body) > budget {
            body.me = None;
        }
        if gossip_size(&body) > budget {
            return;
        }
        let candidates: Vec<MemberRecord> =
            self.members.iter().filter(|(tag, _)| tag.as_str() > cursor).map(|(_, m)| m.rec.clone()).collect();
        let mut picks: Vec<MemberRecord> = Vec::new();
        for (i, candidate) in candidates.iter().enumerate() {
            let mut trial = body.clone();
            let mut tentative = picks.clone();
            tentative.push(candidate.clone());
            trial.m = Some(tentative);
            if i + 1 < candidates.len() {
                trial.c = Some(candidate.i.clone());
            }
            if gossip_size(&trial) > budget {
                break;
            }
            picks.push(candidate.clone());
        }
        if !picks.is_empty() {
            if picks.len() < candidates.len() {
                body.c = picks.last().map(|p| p.i.clone());
            }
            body.m = Some(picks);
        }
        self.seq += 1;
        out.push(GossipOut { to: to.to_string(), body, pad: 0 });
    }

    #[allow(clippy::too_many_arguments)]
    fn send(&mut self, out: &mut Vec<GossipOut>, now: u64, kind: GossipKind, fields: Fields, to: &str, budget: usize, pad: usize) {
        let mut body = GossipBody::new(kind, &self.tag, self.seq, now);
        body.p = fields.p;
        body.x = fields.x;
        body.c = fields.c;
        body.me = Some(self.me.clone());
        if gossip_size(&body) > budget {
            body.me = None;
        }
        if gossip_size(&body) > budget {
            return;
        }
        let limit = gossip_retransmits(self.live());
        let mut order: Vec<usize> = (0..self.queue.len()).collect();
        order.sort_by_key(|&i| (self.queue[i].sent, self.queue[i].id));
        let mut picks: Vec<usize> = Vec::new();
        for i in order {
            if picks.len() >= GOSSIP_RECORDS_MAX {
                break;
            }
            let mut trial = body.clone();
            let mut records: Vec<MemberRecord> = picks.iter().map(|&p| self.queue[p].rec.clone()).collect();
            records.push(self.queue[i].rec.clone());
            trial.m = Some(records);
            if gossip_size(&trial) <= budget {
                picks.push(i);
            }
        }
        if !picks.is_empty() {
            body.m = Some(picks.iter().map(|&p| self.queue[p].rec.clone()).collect());
        }
        for &p in &picks {
            self.queue[p].sent += 1;
        }
        self.queue.retain(|u| u.sent < limit);
        self.seq += 1;
        out.push(GossipOut { to: to.to_string(), body, pad: if pad > 0 { pad.min(budget) } else { 0 } });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_datagram_round_trips_and_a_flipped_byte_is_refused() {
        let mut body = GossipBody::new(GossipKind::Ping, "aaaa", 1, 1_000);
        body.p = Some(1);
        let datagram = encode_gossip("s".repeat(16).as_str(), &body, 0);
        assert_eq!(decode_gossip(&"s".repeat(16), &datagram, 1_000), Ok(body));
        for i in 0..datagram.len() {
            let mut bad = datagram.clone();
            bad[i] ^= 0x20;
            assert!(decode_gossip(&"s".repeat(16), &bad, 1_000).is_err(), "byte {i}");
        }
    }
}
