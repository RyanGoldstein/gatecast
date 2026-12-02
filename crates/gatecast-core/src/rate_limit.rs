//! Rate limits (`docs/LIMITS.md` §2): the pure part. Parsing a limit, deriving
//! its key, and the GCRA decision (a token bucket kept as one timestamp per
//! key). The store is the caller's (`LocalStore` here; a fleet store later).
//!
//! ⚠ The SAME functions as TypeScript's `rate-limit-core.ts`, held to the
//! shared corpus `packages/gatecast/test/fixtures/rate-limit.json`. Times are
//! integer MICROseconds, so both runtimes compute identical bucket states.

use std::collections::HashMap;

/// What a limit counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counted {
    /// Proxied HTTP requests.
    Requests,
    /// WebSocket and SSE connections opened.
    Connections,
    /// Client frames on a connection.
    Messages,
    /// Pub-sub publishes, from any transport.
    Publishes,
    /// Pub-sub subscribes.
    Subscribes,
}

impl Counted {
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "requests" => Counted::Requests,
            "connections" => Counted::Connections,
            "messages" => Counted::Messages,
            "publishes" => Counted::Publishes,
            "subscribes" => Counted::Subscribes,
            _ => return None,
        })
    }
}

/// What a limit is keyed by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyKind {
    Ip,
    /// The authenticated principal; anonymous callers are not limited by it.
    User,
    UserOrIp,
    Header(String),
    Route,
    Global,
}

impl KeyKind {
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "ip" => KeyKind::Ip,
            "user" => KeyKind::User,
            "user-or-ip" => KeyKind::UserOrIp,
            "route" => KeyKind::Route,
            "global" => KeyKind::Global,
            other => {
                let name = other.strip_prefix("header:")?.trim().to_ascii_lowercase();
                if name.is_empty() {
                    return None;
                }
                KeyKind::Header(name)
            }
        })
    }
}

/// `"10/s"`, `"600/min"`, `"5000/h"` → the emission interval in microseconds
/// (the time one unit of the rate takes). Refuses zero and anything else.
pub fn parse_rate(value: &str) -> Result<u64, String> {
    let bad = || format!("rate {value:?}: expected <count>/s, /min or /h");
    let (count, unit) = value.trim().split_once('/').ok_or_else(bad)?;
    let count = count.trim();
    if count.is_empty() || !count.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let count: u64 = count.parse().map_err(|_| bad())?;
    let period_us: u64 = match unit.trim() {
        "s" | "sec" | "second" => 1_000_000,
        "m" | "min" | "minute" => 60_000_000,
        "h" | "hour" => 3_600_000_000,
        _ => return Err(bad()),
    };
    if count == 0 || count > period_us {
        return Err(format!("rate {value:?}: the count must be between 1 and one per microsecond"));
    }
    Ok(period_us / count)
}

/// The caller as a limit's key sees it.
pub struct Caller<'a> {
    /// `client_address`'s answer.
    pub address: Option<&'a str>,
    /// The authenticated principal; `None` when anonymous.
    pub user: Option<&'a str>,
    pub route: &'a str,
    /// The request's header value for `header:<name>`, lowercase name.
    pub header: &'a dyn Fn(&str) -> Option<String>,
}

/// A limit's key for this caller; `None`: this limit does not apply to them.
pub fn key_for(kind: &KeyKind, caller: &Caller<'_>) -> Option<String> {
    match kind {
        KeyKind::Ip => caller.address.map(|a| format!("ip:{a}")),
        KeyKind::User => caller.user.map(|u| format!("u:{u}")),
        KeyKind::UserOrIp => caller
            .user
            .map(|u| format!("u:{u}"))
            .or_else(|| caller.address.map(|a| format!("ip:{a}"))),
        KeyKind::Header(name) => (caller.header)(name).filter(|v| !v.is_empty()).map(|v| format!("h:{v}")),
        KeyKind::Route => Some(format!("r:{}", caller.route)),
        KeyKind::Global => Some("*".into()),
    }
}

/// One GCRA decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Allowed; store this theoretical arrival time.
    Allow { tat: u64 },
    /// Refused; try again in this many microseconds.
    Refuse { retry_after_us: u64 },
}

/// GCRA: `tat` is the key's stored theoretical arrival time (`None`: unseen),
/// `interval_us` the rate's emission interval, `burst` how many may arrive at
/// once (at least 1).
pub fn decide(tat: Option<u64>, now_us: u64, interval_us: u64, burst: u32) -> Decision {
    let tat = tat.map_or(now_us, |t| t.max(now_us));
    let next = tat + interval_us;
    let allow_at = next.saturating_sub(u64::from(burst.max(1)) * interval_us);
    if now_us < allow_at {
        Decision::Refuse { retry_after_us: allow_at - now_us }
    } else {
        Decision::Allow { tat: next }
    }
}

/// `Retry-After`, in whole seconds (at least 1).
pub fn retry_after_secs(retry_after_us: u64) -> u64 {
    retry_after_us.div_ceil(1_000_000).max(1)
}

/// Per-process bucket state: `limit name + key → tat`. Expired entries (a
/// `tat` in the past is a full bucket) are swept as the map grows.
#[derive(Default)]
pub struct LocalStore {
    tats: HashMap<String, u64>,
    next_sweep: usize,
}

const SWEEP_AT: usize = 10_000;

impl LocalStore {
    pub fn check(&mut self, bucket: &str, now_us: u64, interval_us: u64, burst: u32) -> Decision {
        let decision = decide(self.tats.get(bucket).copied(), now_us, interval_us, burst);
        if let Decision::Allow { tat } = decision {
            self.tats.insert(bucket.to_string(), tat);
            if self.tats.len() >= self.next_sweep.max(SWEEP_AT) {
                self.tats.retain(|_, t| *t > now_us);
                self.next_sweep = self.tats.len() * 2;
            }
        }
        decision
    }

    pub fn len(&self) -> usize {
        self.tats.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tats.is_empty()
    }
}

/// One configured limit: `{ name, count, key, rate, burst?, routes?, paths? }`
/// — TypeScript's `RateLimitOption`.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimit {
    pub name: String,
    pub counted: Counted,
    pub key: KeyKind,
    pub interval_us: u64,
    /// How many may arrive at once. Default 1.
    pub burst: u32,
    /// Route names it applies to; empty: every route.
    pub routes: Vec<String>,
    /// Path globs it applies to; empty: every path.
    pub paths: Vec<String>,
}

impl RateLimit {
    pub fn from_json(value: &serde_json::Value) -> Result<Self, String> {
        let object = value.as_object().ok_or("a rate limit must be an object")?;
        for key in object.keys() {
            if !["name", "count", "key", "rate", "burst", "routes", "paths"].contains(&key.as_str()) {
                return Err(format!("rate limit: unknown field {key:?}"));
            }
        }
        let text = |field: &str| object.get(field).and_then(|v| v.as_str()).ok_or_else(|| format!("rate limit: {field} is required"));
        let name = text("name")?.to_string();
        if name.is_empty() || name.contains('|') {
            return Err("rate limit: name must be non-empty, without `|`".into());
        }
        let count = text("count")?;
        let counted = Counted::parse(count).ok_or_else(|| format!("rate limit {name:?}: count {count:?} is not requests, connections, messages, publishes or subscribes"))?;
        let key_text = text("key")?;
        let key = KeyKind::parse(key_text).ok_or_else(|| format!("rate limit {name:?}: key {key_text:?} is not ip, user, user-or-ip, header:<name>, route or global"))?;
        let interval_us = parse_rate(text("rate")?).map_err(|e| format!("rate limit {name:?}: {e}"))?;
        let whole = |field: &str, default: u32| -> Result<u32, String> {
            match object.get(field) {
                None => Ok(default),
                Some(v) => v.as_u64().filter(|n| *n >= 1 && *n <= u32::MAX as u64).map(|n| n as u32).ok_or_else(|| format!("rate limit {name:?}: {field} must be a whole number of at least 1")),
            }
        };
        let list = |field: &str| -> Result<Vec<String>, String> {
            match object.get(field) {
                None => Ok(Vec::new()),
                Some(v) => v
                    .as_array()
                    .and_then(|a| a.iter().map(|s| s.as_str().map(str::to_string)).collect::<Option<Vec<_>>>())
                    .ok_or_else(|| format!("rate limit {name:?}: {field} must be a list of strings")),
            }
        };
        Ok(RateLimit {
            burst: whole("burst", 1)?,
            routes: list("routes")?,
            paths: list("paths")?,
            name,
            counted,
            key,
            interval_us,
        })
    }

    /// Whether this limit counts `counted` on `route` at `path` (no query).
    pub fn applies(&self, counted: Counted, route: &str, path: &str) -> bool {
        self.counted == counted
            && (self.routes.is_empty() || self.routes.iter().any(|r| r == route))
            && (self.paths.is_empty() || self.paths.iter().any(|p| crate::glob::glob_match(p, path)))
    }
}

/// One bucket a request draws from: `limit name|key`, and its limit's rate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bucket {
    pub id: String,
    pub name: String,
    pub interval_us: u64,
    pub burst: u32,
}

/// A refusal: which limit, and when to try again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limited {
    pub name: String,
    pub retry_after_secs: u64,
}

/// Every limit, with per-process buckets (`store: local`).
#[derive(Default)]
pub struct Limiter {
    limits: Vec<RateLimit>,
    store: std::sync::Mutex<LocalStore>,
}

impl Limiter {
    pub fn new(limits: Vec<RateLimit>) -> Result<Self, String> {
        let mut names = std::collections::HashSet::new();
        for limit in &limits {
            if !names.insert(limit.name.as_str()) {
                return Err(format!("rate limit {:?}: two limits share the name", limit.name));
            }
        }
        Ok(Limiter { limits, store: Default::default() })
    }

    pub fn is_empty(&self) -> bool {
        self.limits.is_empty()
    }

    /// The configured limits.
    pub fn limits(&self) -> &[RateLimit] {
        &self.limits
    }

    /// Whether any limit counts `counted` at all (to skip the work when none do).
    pub fn counts(&self, counted: Counted) -> bool {
        self.limits.iter().any(|l| l.counted == counted)
    }

    /// Check every limit that applies against the local buckets; the first
    /// refusal wins.
    pub fn check(&self, counted: Counted, path: &str, caller: &Caller<'_>, now_us: u64) -> Option<Limited> {
        for bucket in self.buckets(counted, path, caller) {
            if let Decision::Refuse { retry_after_us } = self.check_local(&bucket, now_us) {
                return Some(Limited { name: bucket.name, retry_after_secs: retry_after_secs(retry_after_us) });
            }
        }
        None
    }

    /// The buckets a request draws from, in the limits' order — for a store
    /// other than the local one (`gatecast_proxy::rate_store`).
    pub fn buckets(&self, counted: Counted, path: &str, caller: &Caller<'_>) -> Vec<Bucket> {
        let path = path.split('?').next().unwrap_or("");
        self.limits
            .iter()
            .filter(|l| l.applies(counted, caller.route, path))
            .filter_map(|limit| {
                let key = key_for(&limit.key, caller)?;
                Some(Bucket { id: format!("{}|{key}", limit.name), name: limit.name.clone(), interval_us: limit.interval_us, burst: limit.burst })
            })
            .collect()
    }

    /// One bucket, in this process.
    pub fn check_local(&self, bucket: &Bucket, now_us: u64) -> Decision {
        self.store.lock().expect("rate-limit store").check(&bucket.id, now_us, bucket.interval_us, bucket.burst)
    }
}

/// Microseconds since the Unix epoch.
pub fn now_us() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64)
}

/// Why a connection was not opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapRefusal {
    /// `connections.total`: 503 — this pod is full, another may not be.
    Total,
    /// `connections.perKey`: 429 — this caller has enough.
    PerKey,
}

/// `limits.connections` (`{ total?, perKey?, key? }`) and
/// `limits.subscriptionsPerConnection`: per process (`docs/LIMITS.md` §3).
#[derive(Default)]
pub struct ConnectionCaps {
    pub total: Option<u32>,
    pub per_key: Option<u32>,
    pub key: Option<KeyKind>,
    pub subscriptions_per_connection: Option<u32>,
    open: std::sync::Mutex<(u32, HashMap<String, u32>)>,
}

impl ConnectionCaps {
    /// From `limits.connections` and `limits.subscriptionsPerConnection` (either may be absent).
    pub fn from_json(connections: Option<&serde_json::Value>, subscriptions: Option<&serde_json::Value>) -> Result<Self, String> {
        let positive = |v: &serde_json::Value, what: &str| v.as_u64().filter(|n| *n >= 1 && *n <= u32::MAX as u64).map(|n| n as u32).ok_or_else(|| format!("{what} must be a whole number of at least 1"));
        let mut caps = ConnectionCaps::default();
        if let Some(c) = connections {
            let object = c.as_object().ok_or("limits.connections must be an object")?;
            for key in object.keys() {
                if !["total", "perKey", "key"].contains(&key.as_str()) {
                    return Err(format!("limits.connections: unknown field {key:?}"));
                }
            }
            caps.total = object.get("total").map(|v| positive(v, "limits.connections.total")).transpose()?;
            caps.per_key = object.get("perKey").map(|v| positive(v, "limits.connections.perKey")).transpose()?;
            let key = object.get("key").map(|v| v.as_str().and_then(KeyKind::parse).ok_or("limits.connections.key is not ip, user, user-or-ip, header:<name>, route or global")).transpose()?;
            if caps.per_key.is_some() && key.is_none() {
                return Err("limits.connections.perKey needs a key".into());
            }
            caps.key = key;
        }
        caps.subscriptions_per_connection = subscriptions.map(|v| positive(v, "limits.subscriptionsPerConnection")).transpose()?;
        Ok(caps)
    }

    /// Take a slot for a new connection; `Ok(key)` names what to give back
    /// on close (`release`).
    pub fn open(&self, caller: &Caller<'_>) -> Result<Option<String>, CapRefusal> {
        let mut open = self.open.lock().expect("connection caps");
        if self.total.is_some_and(|total| open.0 >= total) {
            return Err(CapRefusal::Total);
        }
        let key = match (&self.key, self.per_key) {
            (Some(kind), Some(per_key)) => match key_for(kind, caller) {
                Some(key) => {
                    if open.1.get(&key).copied().unwrap_or(0) >= per_key {
                        return Err(CapRefusal::PerKey);
                    }
                    Some(key)
                }
                None => None,
            },
            _ => None,
        };
        open.0 += 1;
        if let Some(key) = &key {
            *open.1.entry(key.clone()).or_insert(0) += 1;
        }
        Ok(key)
    }

    /// Give back the slot `open` took.
    pub fn release(&self, key: Option<&str>) {
        let mut open = self.open.lock().expect("connection caps");
        open.0 = open.0.saturating_sub(1);
        if let Some(key) = key {
            if let Some(n) = open.1.get_mut(key) {
                *n -= 1;
                if *n == 0 {
                    open.1.remove(key);
                }
            }
        }
    }

    /// Connections open now.
    pub fn open_count(&self) -> u32 {
        self.open.lock().expect("connection caps").0
    }
}

/// The `limits` block (`{ rate?, connections?, subscriptionsPerConnection? }`),
/// checked: the rate limiter (`None` when there are no rate limits) and the
/// connection caps. ⇄ TypeScript `startServer`'s `limits`.
pub fn limits_from_json(value: &serde_json::Value) -> Result<(Option<Limiter>, ConnectionCaps, Store), String> {
    let object = value.as_object().ok_or("limits must be an object")?;
    for key in object.keys() {
        if !["rate", "connections", "subscriptionsPerConnection", "store"].contains(&key.as_str()) {
            return Err(format!("limits: unknown field {key:?}"));
        }
    }
    let store = match object.get("store") {
        None => Store::Local,
        Some(serde_json::Value::String(s)) if s == "local" => Store::Local,
        Some(serde_json::Value::String(s)) if s == "redis" => Store::Redis,
        Some(other) => return Err(format!("limits.store {other} is not \"local\" or \"redis\"")),
    };
    let rate = match object.get("rate") {
        None => Vec::new(),
        Some(list) => list
            .as_array()
            .ok_or("limits.rate must be a list")?
            .iter()
            .map(RateLimit::from_json)
            .collect::<Result<Vec<_>, _>>()?,
    };
    let limiter = if rate.is_empty() { None } else { Some(Limiter::new(rate)?) };
    let caps = ConnectionCaps::from_json(object.get("connections"), object.get("subscriptionsPerConnection"))?;
    Ok((limiter, caps, store))
}

/// Where the rate-limit buckets live: this process, or Redis for the fleet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Store {
    Local,
    Redis,
}

/// GCRA as a Redis script (`docs/LIMITS.md` §2, `store: "redis"`): `decide`,
/// on Redis's own clock so every pod agrees. `KEYS[1]` the bucket,
/// `ARGV[1]` the interval (µs), `ARGV[2]` the burst. Answers `{1, 0}`
/// (allowed) or `{0, retry_after_us}`. ⚠ The same text as TypeScript's
/// `GCRA_LUA` (a test holds them equal).
pub const GCRA_LUA: &str = r#"-- gatecast GCRA
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local interval = tonumber(ARGV[1])
local burst = math.max(1, tonumber(ARGV[2]))
local tat = tonumber(redis.call('GET', KEYS[1]))
if tat == nil or tat < now then tat = now end
local nxt = tat + interval
local allow_at = nxt - burst * interval
if allow_at < 0 then allow_at = 0 end
if now < allow_at then return {0, allow_at - now} end
redis.call('SET', KEYS[1], string.format('%.0f', nxt), 'PX', math.floor((nxt - now) / 1000) + 1)
return {1, 0}
"#;
