//! Large messages fetched by GET (docs/BY-REFERENCE.md): the pure rules. A
//! frame for one connection larger than its route's
//! `messaging.byReference.minBytes` is kept by the server, and the connection
//! gets `{"byRef":{"url","bytes","contentType","topic"?}}` in its place; the client
//! GETs the URL (the connection's message URL with `?ref=`) once, within
//! `ttlMs`. The runtime is `gatecast_proxy::control` (`egress`, `take_ref`).
//!
//! ⇄ TypeScript `by-reference-rules.ts`; both are held to
//! `packages/gatecast/test/fixtures/by-reference.json`.

use std::collections::VecDeque;

use crate::json::{Map, Value};

/// How long a kept frame waits for its GET when not given: 30 s. ⇄ TypeScript `BY_REFERENCE_DEFAULT_TTL_MS`.
pub const DEFAULT_TTL_MS: u64 = 30_000;

/// The most bytes kept for one connection when not given: 16 MiB. ⇄ TypeScript `BY_REFERENCE_DEFAULT_MAX_HELD_BYTES`.
pub const DEFAULT_MAX_HELD_BYTES: u64 = 16 * 1024 * 1024;

/// What a kept frame is served as.
pub const CONTENT_TYPE: &str = "application/json";

/// `messaging.byReference`, checked. ⇄ TypeScript `ByReferenceRule`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByReferenceRule {
    pub min_bytes: u64,
    pub ttl_ms: u64,
    pub max_held_bytes: u64,
}

/// Whether a route's `messaging` turns messaging on: `true`, or an options
/// object. Anything else — `"true"`, `1`, absent — is off (default-deny).
/// ⇄ TypeScript `messagingEnabled`.
pub fn messaging_enabled(value: Option<&Value>) -> bool {
    matches!(value, Some(Value::Bool(true)) | Some(Value::Object(_)))
}

const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

fn positive_integer(value: &Value, what: &str) -> Result<u64, String> {
    let Value::Number(text) = value else { return Err(format!("{what} must be a positive whole number")) };
    match text.parse::<f64>() {
        Ok(n) if n.is_finite() && n.fract() == 0.0 && (1.0..=MAX_SAFE_INTEGER).contains(&n) => Ok(n as u64),
        _ => Err(format!("{what} must be a positive whole number")),
    }
}

/// A route's `messaging`, checked: its `byReference` rule, or `None` when it
/// has none. `Err` on a malformed option. ⇄ TypeScript `byReferenceRule`.
pub fn by_reference_rule(messaging: Option<&Value>) -> Result<Option<ByReferenceRule>, String> {
    let Some(Value::Object(object)) = messaging else { return Ok(None) };
    if let Some(key) = object.keys().find(|k| k.as_str() != "byReference") {
        return Err(format!("messaging: unknown field {}", Value::String(key.clone()).to_string()));
    }
    let Some(option) = object.get("byReference") else { return Ok(None) };
    let Value::Object(fields) = option else { return Err("messaging.byReference must be an object".into()) };
    if let Some(key) = fields.keys().find(|k| !["minBytes", "ttlMs", "maxHeldBytes"].contains(&k.as_str())) {
        return Err(format!("messaging.byReference: unknown field {}", Value::String(key.clone()).to_string()));
    }
    let Some(min) = fields.get("minBytes") else { return Err("messaging.byReference.minBytes is required".into()) };
    let min_bytes = positive_integer(min, "messaging.byReference.minBytes")?;
    let ttl_ms = match fields.get("ttlMs") {
        None => DEFAULT_TTL_MS,
        Some(v) => positive_integer(v, "messaging.byReference.ttlMs")?,
    };
    let max_held_bytes = match fields.get("maxHeldBytes") {
        None => DEFAULT_MAX_HELD_BYTES,
        Some(v) => positive_integer(v, "messaging.byReference.maxHeldBytes")?,
    };
    Ok(Some(ByReferenceRule { min_bytes, ttl_ms, max_held_bytes }))
}

/// Does a frame of `bytes` go by reference? Larger than `minBytes`. ⇄ TypeScript `byRefWanted`.
pub fn by_ref_wanted(bytes: u64, rule: Option<&ByReferenceRule>) -> bool {
    rule.is_some_and(|r| bytes > r.min_bytes)
}

/// The URL a kept frame is fetched at: the connection's message URL, `?ref=`. ⇄ TypeScript `byRefUrl`.
pub fn by_ref_url(message_url: &str, ref_id: &str) -> String {
    format!("{message_url}?ref={ref_id}")
}

/// The frame sent in a kept frame's place, naming the kept frame's topic when
/// it has one (`frame_topic`). ⇄ TypeScript `byRefFrame`.
pub fn by_ref_frame(url: &str, bytes: u64, topic: Option<&str>) -> String {
    let mut inner = Map::new();
    inner.insert("url".into(), Value::String(url.to_string()));
    inner.insert("bytes".into(), Value::Number(bytes.to_string()));
    inner.insert("contentType".into(), Value::String(CONTENT_TYPE.into()));
    if let Some(topic) = topic {
        inner.insert("topic".into(), Value::String(topic.to_string()));
    }
    let mut outer = Map::new();
    outer.insert("byRef".into(), Value::Object(inner));
    crate::frames::gatecast_frame(outer)
}

/// The topic a kept frame is about — its top-level string `topic` — for the
/// `byRef` frame in its place, so a client whose GET fails knows which topic
/// has a hole; `None` for any other frame. ⇄ TypeScript `frameTopic`.
pub fn frame_topic(frame: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(frame).ok()?;
    match crate::json::parse(text)?.as_object()?.get("topic")? {
        Value::String(topic) => Some(topic.clone()),
        _ => None,
    }
}

/// A ref id as the server makes them: 22 base64url characters (128 random bits).
fn ref_id_shape(value: &str) -> bool {
    value.len() == 22 && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// A new ref id: 128 random bits, base64url (22 characters).
pub fn new_ref_id() -> String {
    crate::base64::encode_url_unpadded(&crate::messaging::random_bytes::<16>())
}

/// The ref id a message URL's query names (`ref=`), or `None` when it names
/// none or not one the server could have made. ⇄ TypeScript `refQuery`.
pub fn ref_query(query: &str) -> Option<String> {
    for pair in query.strip_prefix('?').unwrap_or(query).split('&') {
        let Some((name, value)) = pair.split_once('=') else { continue };
        if name != "ref" {
            continue;
        }
        return ref_id_shape(value).then(|| value.to_string());
    }
    None
}

struct Kept<T> {
    id: String,
    body: T,
    bytes: u64,
    /// Gone at this time (ms): valid while `now < expires`.
    expires: u64,
}

/// One connection's kept frames: single use, gone after `ttl_ms`, and at most
/// `max_held_bytes` in all — past it the oldest are dropped (a frame larger
/// than the whole budget is kept alone). ⇄ TypeScript `RefStore`.
pub struct RefStore<T> {
    kept: VecDeque<Kept<T>>,
    held: u64,
    max_held_bytes: u64,
    ttl_ms: u64,
}

impl<T> RefStore<T> {
    pub fn new(max_held_bytes: u64, ttl_ms: u64) -> Self {
        RefStore { kept: VecDeque::new(), held: 0, max_held_bytes, ttl_ms }
    }

    /// Keep `body` as `id`; the ids dropped to make room (or expired).
    pub fn put(&mut self, id: &str, body: T, bytes: u64, now: u64) -> Vec<String> {
        let mut dropped = self.expire(now);
        self.kept.push_back(Kept { id: id.to_string(), body, bytes, expires: now + self.ttl_ms });
        self.held += bytes;
        while self.held > self.max_held_bytes && self.kept.len() > 1 {
            let oldest = self.kept.pop_front().expect("more than one kept");
            self.held -= oldest.bytes;
            dropped.push(oldest.id);
        }
        dropped
    }

    /// The frame kept as `id`, once: `None` when unknown, already taken, or expired.
    pub fn take(&mut self, id: &str, now: u64) -> Option<T> {
        let index = self.kept.iter().position(|k| k.id == id)?;
        let kept = self.kept.remove(index).expect("found");
        self.held -= kept.bytes;
        (now < kept.expires).then_some(kept.body)
    }

    /// Drop what has expired; the ids dropped.
    pub fn expire(&mut self, now: u64) -> Vec<String> {
        let mut dropped = Vec::new();
        let mut held = self.held;
        self.kept.retain(|k| {
            if now >= k.expires {
                held -= k.bytes;
                dropped.push(k.id.clone());
                false
            } else {
                true
            }
        });
        self.held = held;
        dropped
    }

    /// The bytes kept now.
    pub fn held_bytes(&self) -> u64 {
        self.held
    }

    /// How many frames are kept now.
    pub fn len(&self) -> usize {
        self.kept.len()
    }

    pub fn is_empty(&self) -> bool {
        self.kept.is_empty()
    }

    /// When the next kept frame expires, if any.
    pub fn next_expiry(&self) -> Option<u64> {
        self.kept.iter().map(|k| k.expires).min()
    }
}
