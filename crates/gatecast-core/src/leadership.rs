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
/// `instances`, `state`, `getstate` (see its header). TypeScript loads the same file.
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
    /// The topic state's settings; `None`: the topic has no state.
    pub state: Option<StateRule>,
}

/// A led topic's state settings (docs/LEADERSHIP.md). ⇄ TypeScript `LeadershipRule.state`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StateRule {
    /// The largest state accepted, in bytes.
    pub max_bytes: u64,
    /// How long the state is kept after the last member leaves (0: dropped then).
    pub keep_ms: f64,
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
            None => None,
            Some(Value::Bool(true)) => Some(&empty),
            Some(Value::Object(object)) => Some(object),
            Some(_) => return Err(format!("{at}.state must be an object or true")),
        };
        let state = match state {
            None => None,
            Some(state) => {
                if let Some(key) = state.keys().find(|k| !matches!(k.as_str(), "maxBytes" | "keepMs")) {
                    return Err(format!("{at}.state: unknown field \"{key}\""));
                }
                let max_bytes = match field(state, "maxBytes") {
                    None => DEFAULT_STATE_MAX_BYTES,
                    Some(v) => number(v)
                        .filter(|n| *n > 0.0 && n.fract() == 0.0)
                        .map(|n| n as u64)
                        .ok_or_else(|| format!("{at}.state.maxBytes must be a whole number of bytes, more than 0"))?,
                };
                let keep_ms = match field(state, "keepMs") {
                    None => 0.0,
                    Some(v) => number(v).filter(|n| *n >= 0.0).ok_or_else(|| format!("{at}.state.keepMs must be a number of milliseconds, 0 or more"))?,
                };
                Some(StateRule { max_bytes, keep_ms })
            }
        };
        rules.push(LeadershipRule { pattern: pattern.clone(), eligible, grace_ms, state });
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

/// A topic's state as a store keeps it. ⇄ TypeScript `StoredState`.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredState {
    /// The bytes, base64.
    pub data: String,
    pub covers: String,
    pub term: u64,
    pub keep_ms: f64,
    /// Once nobody is left: kept until then.
    pub until: Option<f64>,
}

/// One topic's membership. ⇄ TypeScript `Board`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Board {
    pub seq: u64,
    pub term: u64,
    pub leader: Option<LeaderId>,
    pub members: Vec<Member>,
    /// The leader-held state, when one was set.
    pub state: Option<StoredState>,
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
        self.settle_state(now);
        Outcome { changed, term: self.term, leader: self.leader.clone() }
    }

    /// The state after a step: kept with members; with none, dropped or kept
    /// for its `keep_ms` from then; a countdown that ran out drops it.
    /// ⇄ TypeScript `settleState`, Lua `settle_state`.
    fn settle_state(&mut self, now: f64) {
        let Some(state) = self.state.as_mut() else { return };
        if state.until.is_some_and(|until| until <= now) {
            self.state = None;
            return;
        }
        if !self.members.is_empty() {
            state.until = None;
        } else if state.keep_ms <= 0.0 {
            self.state = None;
        } else if state.until.is_none() {
            state.until = Some(now + state.keep_ms);
        }
    }

    /// The leader sets the state: only the current leader, naming its
    /// current term. ⇄ TypeScript `boardSetState`, Lua `state`.
    pub fn set_state(&mut self, connection_id: &str, term: u64, covers: &str, data: &str, keep_ms: f64, now: f64) -> StateAnswer {
        self.settle_state(now);
        if self.leader.as_ref().map(|l| l.connection_id.as_str()) != Some(connection_id) || self.term != term {
            return StateAnswer { ok: false, term: self.term, leader: self.leader.clone() };
        }
        self.state = Some(StoredState { data: data.to_string(), covers: covers.to_string(), term, keep_ms, until: None });
        self.settle_state(now);
        StateAnswer { ok: true, term, leader: None }
    }

    /// The state, or `None`: none set, dropped, or its keep ran out.
    /// ⇄ TypeScript `boardGetState`, Lua `getstate`.
    pub fn get_state(&mut self, now: f64) -> Option<TopicState> {
        self.settle_state(now);
        self.state.as_ref().map(|s| TopicState { data: s.data.clone(), covers: s.covers.clone(), term: s.term })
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

/// A topic's four Redis keys (members, details, leader state, topic state).
/// ⇄ TypeScript `leadershipKeys`.
pub fn redis_keys(key_base: &str, topic: &str) -> [String; 4] {
    let base = format!("{key_base}:lead:{{{topic}}}");
    [format!("{base}:m"), format!("{base}:d"), format!("{base}:s"), format!("{base}:t")]
}

// ── The topic state ──────────────────────────────────────────────────────

/// A topic's state as served: the bytes (base64), the replay id they cover,
/// the setter's term. ⇄ TypeScript `TopicState`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicState {
    pub data: String,
    pub covers: String,
    pub term: u64,
}

impl TopicState {
    /// The Lua `getstate` reply (`{ data, covers, term }` or `null`).
    pub fn from_lua(value: &Value) -> Option<TopicState> {
        let Value::Object(object) = value else { return None };
        match (object.get("data"), object.get("covers"), object.get("term").and_then(number)) {
            (Some(Value::String(data)), Some(Value::String(covers)), Some(term)) => {
                Some(TopicState { data: data.clone(), covers: covers.clone(), term: term as u64 })
            }
            _ => None,
        }
    }
}

/// What setting the state answers. ⇄ TypeScript `StateAnswer`, Lua `state`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateAnswer {
    pub ok: bool,
    /// The leader's term: the one set (ok), or the current one (refused).
    pub term: u64,
    /// Refused: who leads now.
    pub leader: Option<LeaderId>,
}

impl StateAnswer {
    /// The Lua `state` reply (`{ ok, term, leader?: { c, p? } }`).
    pub fn from_lua(value: &Value) -> Option<StateAnswer> {
        let Value::Object(object) = value else { return None };
        let ok = matches!(object.get("ok"), Some(Value::Bool(true)));
        let outcome = Outcome::from_lua(value)?;
        Some(StateAnswer { ok, term: outcome.term, leader: if ok { None } else { outcome.leader } })
    }
}

/// `state` as a client is told: `{ dataBase64, covers, term }`, or null. ⇄ TypeScript `wireState`.
pub fn wire_state(state: Option<&TopicState>) -> Value {
    let Some(state) = state else { return Value::Null };
    let mut object = Map::new();
    object.insert("dataBase64".into(), Value::String(state.data.clone()));
    object.insert("covers".into(), Value::String(state.covers.clone()));
    object.insert("term".into(), Value::Number(state.term.to_string()));
    Value::Object(object)
}

/// The frame telling a subscriber its topic's leader (`leader` from
/// [`wire_leader`]). ⇄ TypeScript `leaderFrame`.
pub fn leader_frame(topic: &str, leader: Value) -> String {
    let mut object = Map::new();
    object.insert("topic".into(), Value::String(topic.to_string()));
    object.insert("action".into(), Value::String("leader".into()));
    object.insert("leader".into(), leader);
    crate::frames::gatecast_frame(object)
}

/// The frame carrying a topic's state (or `null`). ⇄ TypeScript `stateFrame`.
pub fn state_frame(topic: &str, state: Option<&TopicState>) -> String {
    let mut object = Map::new();
    object.insert("topic".into(), Value::String(topic.to_string()));
    object.insert("action".into(), Value::String("state".into()));
    object.insert("state".into(), wire_state(state));
    crate::frames::gatecast_frame(object)
}

/// The frame asking a leader to set its state now. ⇄ TypeScript `stateWantedFrame`.
pub fn state_wanted_frame(topic: &str) -> String {
    let mut object = Map::new();
    object.insert("topic".into(), Value::String(topic.to_string()));
    object.insert("action".into(), Value::String("stateWanted".into()));
    object.insert("stateWanted".into(), Value::Bool(true));
    crate::frames::gatecast_frame(object)
}

/// What a joiner of a topic with state is sent before its reply, and the
/// reply's `data` (`{ replayed, gap? }`), when it has one. ⇄ TypeScript `StateJoin`.
#[derive(Debug, Clone, PartialEq)]
pub struct StateJoin {
    pub frames: Vec<String>,
    pub resumed: Option<Map>,
}

fn resumed(replayed: usize, gap: bool) -> Map {
    let mut data = Map::new();
    data.insert("replayed".into(), Value::Number(replayed.to_string()));
    if gap {
        data.insert("gap".into(), Value::Bool(true));
    }
    data
}

/// A joiner that gets the state: the state, then the replay after `covers`
/// (`after_covers`: `Some(frames)`, or `None` for a gap). With no state:
/// `state: null`, and a gap when a resume was given. ⇄ TypeScript `joinWithState`.
pub fn join_with_state(topic: &str, state: Option<&TopicState>, resume_given: bool, after_covers: Option<Vec<String>>) -> StateJoin {
    let Some(state) = state else {
        return StateJoin { frames: vec![state_frame(topic, None)], resumed: resume_given.then(|| resumed(0, true)) };
    };
    match after_covers {
        Some(frames) => {
            let n = frames.len();
            let mut all = vec![state_frame(topic, Some(state))];
            all.extend(frames);
            StateJoin { frames: all, resumed: Some(resumed(n, false)) }
        }
        None => StateJoin { frames: vec![state_frame(topic, Some(state))], resumed: Some(resumed(0, true)) },
    }
}

/// Whether a subscriber of a led topic waits for the next state the leader
/// sets (and the leader is asked, `stateWanted`). Only on a topic with state
/// (`state_configured`); there, when it was sent `state: null`, or when its
/// reply says `gap: true` — `covers` trimmed from replay, more live messages
/// held than the hold keeps, or an exact resume whose hold overflowed.
/// `sent` is what it was sent: `None` when no state frame was sent (an exact
/// resume), `Some(None)` for `state: null`. ⇄ TypeScript `joinWaits`.
pub fn join_waits(state_configured: bool, sent: Option<Option<&TopicState>>, reply_gap: bool) -> bool {
    if !state_configured {
        return false;
    }
    matches!(sent, Some(None)) || reply_gap
}

// ── Live messages held for a joiner ──────────────────────────────────────

/// The most live messages held for one joiner while its state and replay are
/// prepared, when replay does not record the topic (otherwise replay's own
/// `maxMessages` for it). ⇄ TypeScript `DEFAULT_HOLD_MAX`.
pub const DEFAULT_HOLD_MAX: usize = 1000;

/// Which held live messages a joiner is sent once its state and replay are:
/// by position in the queue, in order. `queued` holds each message's replay id
/// (`None` when replay did not record it); `covered` the ids already sent or
/// included (the replay frames sent, the state's `covers` or the resume's
/// `since`). Everything up to the last covered one in the queue was recorded
/// before the replay was read, so it is in the state or the replay: dropped,
/// as is any later covered one. ⇄ TypeScript `heldToRelease`.
pub fn held_to_release(queued: &[Option<&str>], covered: &[String]) -> Vec<usize> {
    let is_covered = |id: &Option<&str>| id.is_some_and(|id| covered.iter().any(|c| c == id));
    let last = queued.iter().rposition(is_covered);
    queued
        .iter()
        .enumerate()
        .filter(|(i, id)| last.is_none_or(|last| *i > last) && !is_covered(id))
        .map(|(i, _)| i)
        .collect()
}

/// The replay ids in `frames` (recorded messages, as sent). ⇄ TypeScript `frameIds`.
pub fn frame_ids(frames: &[String]) -> Vec<String> {
    frames
        .iter()
        .filter_map(|f| match crate::json::parse(f) {
            Some(Value::Object(o)) => match o.get("id") {
                Some(Value::String(id)) => Some(id.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

// ── Transport-only member lists ──────────────────────────────────────────

/// The most bytes one `members` cluster message takes, serialized.
/// ⇄ TypeScript `MEMBERS_MESSAGE_MAX_BYTES`.
pub const MEMBERS_MESSAGE_MAX_BYTES: usize = 6000;

/// Room kept for `round`, `part` and `parts` in a message that is one of several.
const PART_FIELDS_BYTES: usize = 64;

fn members_envelope(from: &str, full: bool) -> Map {
    let mut message = Map::new();
    message.insert("op".into(), Value::String("members".into()));
    message.insert("from".into(), Value::String(from.to_string()));
    message.insert("full".into(), Value::Bool(full));
    message
}

/// One topic's members, as `members_messages` takes them: the topic, its
/// members as the wire writes them (`{ c, p?, e, j, h? }`), and its term.
pub type TopicMembers = (String, Vec<Value>, u64);

/// An instance's members as `members` cluster messages, each at most
/// `max_bytes` serialized (a single larger member goes alone); several carry
/// `round`, `part` and `parts`. ⇄ TypeScript `membersMessages`.
pub fn members_messages(from: &str, full: bool, topics: &[TopicMembers], round: u64, max_bytes: usize) -> Vec<Map> {
    let mut empty = members_envelope(from, full);
    empty.insert("topics".into(), Value::Object(Map::new()));
    let budget = max_bytes as i64 - Value::Object(empty).to_string().len() as i64 - PART_FIELDS_BYTES as i64;
    let mut parts: Vec<Vec<(String, Vec<Value>, u64)>> = Vec::new();
    let mut current: Vec<(String, Vec<Value>, u64)> = Vec::new();
    let mut size: i64 = 0;
    for (topic, members, term) in topics {
        let overhead = (Value::String(topic.clone()).to_string().len() + format!(":{{\"members\":[],\"term\":{term}}}").len()) as i64;
        let mut open = false;
        let open_entry = |current: &mut Vec<(String, Vec<Value>, u64)>, parts: &mut Vec<Vec<(String, Vec<Value>, u64)>>, size: &mut i64, extra: i64| {
            let comma = i64::from(!current.is_empty());
            if *size + comma + overhead + extra > budget && !current.is_empty() {
                parts.push(std::mem::take(current));
                *size = 0;
            }
            *size += i64::from(!current.is_empty()) + overhead;
            current.push((topic.clone(), Vec::new(), *term));
        };
        if members.is_empty() {
            open_entry(&mut current, &mut parts, &mut size, 0);
        }
        for member in members {
            let bytes = member.to_string().len() as i64;
            if open {
                let entry = current.last().expect("an open entry");
                let need = i64::from(!entry.1.is_empty()) + bytes;
                if size + need > budget {
                    parts.push(std::mem::take(&mut current));
                    size = 0;
                    open = false;
                }
            }
            if !open {
                open_entry(&mut current, &mut parts, &mut size, bytes);
                open = true;
            }
            let entry = current.last_mut().expect("an open entry");
            size += i64::from(!entry.1.is_empty()) + bytes;
            entry.1.push(member.clone());
        }
    }
    if !current.is_empty() || parts.is_empty() {
        parts.push(current);
    }
    let count = parts.len();
    parts
        .into_iter()
        .enumerate()
        .map(|(n, part)| {
            let mut message = members_envelope(from, full);
            if count > 1 {
                message.insert("round".into(), Value::Number(round.to_string()));
                message.insert("part".into(), Value::Number(n.to_string()));
                message.insert("parts".into(), Value::Number(count.to_string()));
            }
            let mut topics = Map::new();
            for (topic, members, term) in part {
                let mut entry = Map::new();
                entry.insert("members".into(), Value::Array(members));
                entry.insert("term".into(), Value::Number(term.to_string()));
                topics.insert(topic, Value::Object(entry));
            }
            message.insert("topics".into(), Value::Object(topics));
            message
        })
        .collect()
}

/// The parts of one round put back together, in part order: a topic's
/// members concatenated, its term the highest. ⇄ TypeScript `mergeMemberParts`.
pub fn merge_member_parts(parts: &[&Map]) -> Map {
    let mut merged = Map::new();
    for topics in parts {
        for (topic, value) in topics.iter() {
            let Value::Object(entry) = value else { continue };
            let Some(Value::Array(members)) = entry.get("members") else { continue };
            let term = entry.get("term").and_then(number).unwrap_or(0.0);
            match merged.get_mut(topic) {
                Some(Value::Object(into)) => {
                    if let Some(Value::Array(list)) = into.get_mut("members") {
                        list.extend(members.iter().cloned());
                    }
                    let before = into.get("term").and_then(number).unwrap_or(0.0);
                    if term > before {
                        into.insert("term".into(), Value::Number(format!("{}", term as u64)));
                    }
                }
                _ => {
                    let mut entry = Map::new();
                    entry.insert("members".into(), Value::Array(members.clone()));
                    entry.insert("term".into(), Value::Number(format!("{}", term as u64)));
                    merged.insert(topic.clone(), Value::Object(entry));
                }
            }
        }
    }
    merged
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

// ── Moving the state between instances (transport only) ──────────────────

/// How long joiners wait for another instance's copy of the state; an answer
/// after this is discarded. ⇄ TypeScript `TRANSFER_WAIT_MS`.
pub const TRANSFER_WAIT_MS: u64 = 2000;

/// The header a transfer answer names its request in.
pub const TRANSFER_REQUEST_HEADER: &str = "gatecast-request";

/// Whether an instance without a copy asks the others for one: only when one
/// could hold it — another member of the topic anywhere, or a `keepMs`.
/// ⇄ TypeScript `transferWanted`.
pub fn transfer_wanted(other_members: usize, keep_ms: f64) -> bool {
    other_members > 0 || keep_ms > 0.0
}

/// May a holder answer to `reply_url`, sent by an instance registered at
/// `base`? Only under that base. ⇄ TypeScript `replyUrlAllowed`.
pub fn reply_url_allowed(reply_url: &str, base: Option<&str>) -> bool {
    match base {
        None | Some("") => false,
        Some(base) => reply_url.starts_with(&format!("{}/", base.trim_end_matches('/'))),
    }
}

/// An instance's `state.request`s: one per topic at a time (concurrent
/// joiners share it), each id answered once, and only while its joiners still
/// wait ([`TRANSFER_WAIT_MS`]). ⇄ TypeScript `TransferBook`.
#[derive(Debug, Default)]
pub struct TransferBook {
    by_topic: std::collections::HashMap<String, String>,
    by_id: std::collections::HashMap<String, (String, u64)>,
}

impl TransferBook {
    /// The request to wait on for `topic`: the pending one (shared, `true`),
    /// or a new one as `id`. `fresh`: never the pending one — the state
    /// changed since it was sent (its own waiters keep it).
    pub fn request(&mut self, topic: &str, id: &str, now: u64, fresh: bool) -> (String, bool) {
        self.expire(now);
        if let Some(pending) = self.by_topic.get(topic).filter(|_| !fresh) {
            return (pending.clone(), true);
        }
        self.by_topic.insert(topic.to_string(), id.to_string());
        self.by_id.insert(id.to_string(), (topic.to_string(), now));
        (id.to_string(), false)
    }

    /// An answer naming `id`: its topic when accepted — known, not yet
    /// answered, in time. Used either way.
    pub fn answer(&mut self, id: &str, now: u64) -> Option<String> {
        let (topic, sent) = self.forget(id)?;
        (now.saturating_sub(sent) < TRANSFER_WAIT_MS).then_some(topic)
    }

    /// The topic a pending `id` asks for, without using it.
    pub fn topic_of(&self, id: &str, now: u64) -> Option<&str> {
        let (topic, sent) = self.by_id.get(id)?;
        (now.saturating_sub(*sent) < TRANSFER_WAIT_MS).then_some(topic.as_str())
    }

    /// The wait for `id` is over: whether it was still pending.
    pub fn timeout(&mut self, id: &str) -> bool {
        self.forget(id).is_some()
    }

    /// Forget the requests no longer waited on; their ids.
    pub fn expire(&mut self, now: u64) -> Vec<String> {
        let mut gone: Vec<String> = self.by_id.iter().filter(|(_, (_, sent))| now.saturating_sub(*sent) >= TRANSFER_WAIT_MS).map(|(id, _)| id.clone()).collect();
        gone.sort();
        for id in &gone {
            self.forget(id);
        }
        gone
    }

    /// How many requests are pending.
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    fn forget(&mut self, id: &str) -> Option<(String, u64)> {
        let (topic, sent) = self.by_id.remove(id)?;
        if self.by_topic.get(&topic).is_some_and(|pending| pending == id) {
            self.by_topic.remove(&topic);
        }
        Some((topic, sent))
    }
}
