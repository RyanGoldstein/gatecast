//! Topic leadership's pure rules (docs/LEADERSHIP.md): the route option, who
//! leads a topic, the grace rule, and the membership state machine every
//! store runs — in memory here, in Redis as [`LEADERSHIP_LUA`] (the same steps,
//! the same answers). The runtime is `gatecast_proxy::leadership`.
//!
//! ⇄ TypeScript `leadership-rules.ts`; both are held to
//! `packages/gatecast/test/fixtures/leadership.json`.

use std::cmp::Ordering;

use crate::json::{Map, Value};

/// The Redis script both runtimes run: `join`, `leave`, `reap`, `read`,
/// `instances` (see its header). TypeScript loads the same file.
pub const LEADERSHIP_LUA: &str = include_str!("leadership.lua");

/// How long a topic's keys live untouched. ⇄ TypeScript `LEADERSHIP_KEY_TTL_MS`.
pub const LEADERSHIP_KEY_TTL_MS: u64 = 600_000;

/// The state's largest size when not given: 1 MiB. ⇄ TypeScript `DEFAULT_STATE_MAX_BYTES`.
pub const DEFAULT_STATE_MAX_BYTES: u64 = 1_048_576;

/// Who may lead a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Eligible {
    /// Members whose `publish` was allowed when they subscribed (the default).
    Writers,
    /// Every member.
    All,
}

impl Eligible {
    pub fn as_str(self) -> &'static str {
        match self {
            Eligible::Writers => "writers",
            Eligible::All => "all",
        }
    }
}

/// One rule: a topic glob and how its topics are led. ⇄ TypeScript `LeadershipRule`.
#[derive(Debug, Clone, PartialEq)]
pub struct LeadershipRule {
    pub pattern: String,
    pub eligible: Eligible,
    pub grace_ms: f64,
    /// The leader-held state (a later step): parsed and checked, not yet used.
    pub state_max_bytes: u64,
    pub state_keep_ms: f64,
}

/// Every route's rules, in the router's precedence (first match wins).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LeadershipRules {
    pub rules: Vec<LeadershipRule>,
}

impl LeadershipRules {
    /// The routes' `leadership` options, in order. A malformed one is an
    /// error naming the route.
    pub fn from_routes(routes: &[crate::route::Route]) -> Result<Self, String> {
        let mut rules = Vec::new();
        for route in routes {
            rules.extend(leadership_rules(route.leadership.as_ref()).map_err(|why| format!("route \"{}\": {why}", route.name))?);
        }
        Ok(LeadershipRules { rules })
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// The rule `topic` is led under, or `None`.
    pub fn rule_for(&self, topic: &str) -> Option<&LeadershipRule> {
        rule_for(&self.rules, topic)
    }
}

fn number(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

/// A field, with JSON `null` read as absent (as TypeScript's `??`).
fn field<'a>(object: &'a Map, key: &str) -> Option<&'a Value> {
    object.get(key).filter(|v| !matches!(v, Value::Null))
}

/// A route's `leadership` as rules, in order; absent is none. A malformed
/// option is an error naming the field. ⇄ TypeScript `leadershipRules`.
pub fn leadership_rules(option: Option<&Value>) -> Result<Vec<LeadershipRule>, String> {
    let option = match option {
        None => return Ok(Vec::new()),
        Some(Value::Object(object)) => object,
        Some(_) => return Err("leadership must be an object: { topics: { \"<glob>\": { … } } }".into()),
    };
    if let Some(key) = option.keys().find(|k| *k != "topics") {
        return Err(format!("leadership: unknown field \"{key}\""));
    }
    let Some(Value::Object(topics)) = option.get("topics") else {
        return Err("leadership.topics must be an object of topic globs".into());
    };
    let mut rules = Vec::new();
    for (pattern, value) in topics {
        let at = format!("leadership.topics[{}]", Value::String(pattern.clone()).to_string());
        if pattern.is_empty() {
            return Err(format!("{at}: a topic glob cannot be empty"));
        }
        let empty = Map::new();
        let settings = match value {
            Value::Bool(true) => &empty,
            Value::Object(object) => object,
            _ => return Err(format!("{at} must be an object or true")),
        };
        if let Some(key) = settings.keys().find(|k| !matches!(k.as_str(), "eligible" | "graceMs" | "state")) {
            return Err(format!("{at}: unknown field \"{key}\""));
        }
        let eligible = match field(settings, "eligible") {
            None => Eligible::Writers,
            Some(Value::String(s)) if s == "writers" => Eligible::Writers,
            Some(Value::String(s)) if s == "all" => Eligible::All,
            Some(_) => return Err(format!("{at}.eligible must be \"writers\" or \"all\"")),
        };
        let grace_ms = match field(settings, "graceMs") {
            None => 0.0,
            Some(v) => number(v).filter(|n| *n >= 0.0).ok_or_else(|| format!("{at}.graceMs must be a number of milliseconds, 0 or more"))?,
        };
        let state = match field(settings, "state") {
            None => &empty,
            Some(Value::Object(object)) => object,
            Some(_) => return Err(format!("{at}.state must be an object")),
        };
        if let Some(key) = state.keys().find(|k| !matches!(k.as_str(), "maxBytes" | "keepMs")) {
            return Err(format!("{at}.state: unknown field \"{key}\""));
        }
        let state_max_bytes = match field(state, "maxBytes") {
            None => DEFAULT_STATE_MAX_BYTES,
            Some(v) => number(v)
                .filter(|n| *n > 0.0 && n.fract() == 0.0)
                .map(|n| n as u64)
                .ok_or_else(|| format!("{at}.state.maxBytes must be a whole number of bytes, more than 0"))?,
        };
        let state_keep_ms = match field(state, "keepMs") {
            None => 0.0,
            Some(v) => number(v).filter(|n| *n >= 0.0).ok_or_else(|| format!("{at}.state.keepMs must be a number of milliseconds, 0 or more"))?,
        };
        rules.push(LeadershipRule { pattern: pattern.clone(), eligible, grace_ms, state_max_bytes, state_keep_ms });
    }
    Ok(rules)
}

/// The rule `topic` is led under (first match wins), or `None`. A pattern
/// subscription is never led. ⇄ TypeScript `ruleFor`.
pub fn rule_for<'a>(rules: &'a [LeadershipRule], topic: &str) -> Option<&'a LeadershipRule> {
    if topic.contains('*') {
        return None;
    }
    rules.iter().find(|rule| crate::glob::topic_match(&rule.pattern, topic))
}

/// Whether any route asks for leadership.
pub fn routes_use_leadership(routes: &[crate::route::Route]) -> bool {
    routes.iter().any(|route| route.leadership.is_some())
}

// ── Who leads ────────────────────────────────────────────────────────────

/// A member of a topic. ⇄ TypeScript `Member`.
#[derive(Debug, Clone, PartialEq)]
pub struct Member {
    pub connection_id: String,
    pub principal: Option<String>,
    pub eligible: bool,
    /// The instance holding its connection (its cluster tag).
    pub instance: String,
    /// Its place: the join number (memory, Redis) or subscribe time (transport only).
    pub join: f64,
    /// Disconnected, keeping its place until then (grace).
    pub held_until: Option<f64>,
}

/// Join, then instance, then connection id. ⇄ TypeScript `compareMembers`.
pub fn compare_members(a: &Member, b: &Member) -> Ordering {
    a.join
        .partial_cmp(&b.join)
        .unwrap_or(Ordering::Equal)
        .then_with(|| a.instance.cmp(&b.instance))
        .then_with(|| a.connection_id.cmp(&b.connection_id))
}

/// A held member whose grace has run out no longer counts.
pub fn member_live(member: &Member, now: f64) -> bool {
    member.held_until.is_none_or(|until| until > now)
}

/// The eligible, live member with the first place. ⇄ TypeScript `pickLeader`.
pub fn pick_leader(members: &[Member], now: f64) -> Option<&Member> {
    members
        .iter()
        .filter(|m| m.eligible && member_live(m, now))
        .min_by(|a, b| compare_members(a, b))
}

/// When a disconnecting member keeps its place until. ⇄ TypeScript `graceHold`.
pub fn grace_hold(is_leader: bool, principal: Option<&str>, grace_ms: f64, now: f64) -> Option<f64> {
    (is_leader && principal.is_some() && grace_ms > 0.0).then_some(now + grace_ms)
}

// ── The state machine ────────────────────────────────────────────────────

/// Who leads: the connection and its principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderId {
    pub connection_id: String,
    pub principal: Option<String>,
}

/// What a step answers. ⇄ TypeScript `Outcome`, Lua's JSON reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub changed: bool,
    pub term: u64,
    pub leader: Option<LeaderId>,
}

impl Outcome {
    /// The Lua script's reply (`{ changed, term, leader?: { c, p? } }`).
    pub fn from_lua(value: &Value) -> Option<Outcome> {
        let Value::Object(object) = value else { return None };
        let changed = matches!(object.get("changed"), Some(Value::Bool(true)));
        let term = object.get("term").and_then(number)? as u64;
        let leader = match object.get("leader") {
            Some(Value::Object(leader)) => match leader.get("c") {
                Some(Value::String(c)) => Some(LeaderId {
                    connection_id: c.clone(),
                    principal: match leader.get("p") {
                        Some(Value::String(p)) => Some(p.clone()),
                        _ => None,
                    },
                }),
                _ => return None,
            },
            _ => None,
        };
        Some(Outcome { changed, term, leader })
    }
}

/// One topic's membership. ⇄ TypeScript `Board`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Board {
    pub seq: u64,
    pub term: u64,
    pub leader: Option<LeaderId>,
    pub members: Vec<Member>,
}

/// A joiner: everything but its place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Joiner {
    pub connection_id: String,
    pub principal: Option<String>,
    pub eligible: bool,
    pub instance: String,
}

impl Board {
    fn settle(&mut self, now: f64) -> Outcome {
        let next = pick_leader(&self.members, now).map(|m| LeaderId { connection_id: m.connection_id.clone(), principal: m.principal.clone() });
        let changed = next.as_ref().map(|l| &l.connection_id) != self.leader.as_ref().map(|l| &l.connection_id);
        if changed {
            self.term += 1;
            self.leader = next;
        }
        Outcome { changed, term: self.term, leader: self.leader.clone() }
    }

    /// ⇄ TypeScript `boardJoin`, Lua `join`.
    pub fn join(&mut self, joiner: &Joiner, now: f64, join: Option<f64>) -> Outcome {
        if let Some(existing) = self.members.iter_mut().find(|m| m.connection_id == joiner.connection_id) {
            existing.eligible = joiner.eligible;
            existing.instance = joiner.instance.clone();
            existing.principal = joiner.principal.clone();
            existing.held_until = None;
            return self.settle(now);
        }
        let mut place = None;
        if let Some(principal) = &joiner.principal {
            let held = self
                .members
                .iter()
                .filter(|m| m.held_until.is_some_and(|until| until > now) && m.principal.as_ref() == Some(principal))
                .min_by(|a, b| compare_members(a, b))
                .map(|m| m.connection_id.clone());
            if let Some(held) = held {
                let at = self.members.iter().position(|m| m.connection_id == held).expect("held member");
                place = Some(self.members.remove(at).join);
            }
        }
        let place = place.or(join).unwrap_or_else(|| {
            self.seq += 1;
            self.seq as f64
        });
        self.members.push(Member {
            connection_id: joiner.connection_id.clone(),
            principal: joiner.principal.clone(),
            eligible: joiner.eligible,
            instance: joiner.instance.clone(),
            join: place,
            held_until: None,
        });
        self.settle(now)
    }

    /// ⇄ TypeScript `boardLeave`, Lua `leave`.
    pub fn leave(&mut self, connection_id: &str, hold_until: Option<f64>, now: f64) -> Outcome {
        if let Some(at) = self.members.iter().position(|m| m.connection_id == connection_id) {
            let leads = self.leader.as_ref().is_some_and(|l| l.connection_id == connection_id);
            match hold_until {
                Some(until) if until > now && leads && self.members[at].principal.is_some() => self.members[at].held_until = Some(until),
                _ => {
                    self.members.remove(at);
                }
            }
        }
        self.settle(now)
    }

    /// ⇄ TypeScript `boardReap`, Lua `reap`.
    pub fn reap(&mut self, dead_instances: &[String], now: f64) -> Outcome {
        self.members.retain(|m| !dead_instances.contains(&m.instance) && member_live(m, now));
        self.settle(now)
    }

    /// ⇄ TypeScript `boardRead`, Lua `read`.
    pub fn read(&self) -> Outcome {
        Outcome { changed: false, term: self.term, leader: self.leader.clone() }
    }
}

/// A topic's three Redis keys (members, details, state). ⇄ TypeScript `leadershipKeys`.
pub fn redis_keys(key_base: &str, topic: &str) -> [String; 3] {
    let base = format!("{key_base}:lead:{{{topic}}}");
    [format!("{base}:m"), format!("{base}:d"), format!("{base}:s")]
}

// ── The wire ─────────────────────────────────────────────────────────────

/// `leader` for one recipient: `{ connectionId, principal?, term, you }`, or
/// `null`. ⇄ TypeScript `wireLeader`.
pub fn wire_leader(leader: Option<&LeaderId>, term: u64, recipient: &str) -> Value {
    let Some(leader) = leader else { return Value::Null };
    let mut object = Map::new();
    object.insert("connectionId".into(), Value::String(leader.connection_id.clone()));
    if let Some(principal) = &leader.principal {
        object.insert("principal".into(), Value::String(principal.clone()));
    }
    object.insert("term".into(), Value::Number(term.to_string()));
    object.insert("you".into(), Value::Bool(leader.connection_id == recipient));
    Value::Object(object)
}
