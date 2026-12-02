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
