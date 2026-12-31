//! Topic leadership (docs/LEADERSHIP.md): per topic, the eligible member
//! subscribed longest leads, cluster-wide. The rules are
//! `gatecast_core::leadership`; this runs them in one of three stores:
//!
//! - **Redis** — when the app's Redis is configured: membership in Redis,
//!   changed only by `LEADERSHIP_LUA`; a change is told to the other
//!   instances with a `leader` cluster message, and the members of an
//!   instance whose lease is gone are reaped.
//! - **Transport** — several instances, no Redis: each broadcasts its members
//!   (`members` cluster messages, every interval and on every change) and
//!   works out the leader itself. Eventually agreed.
//! - **Memory** — one instance.
//!
//! ⇄ TypeScript `leadership.ts`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use gatecast_core::cluster::ClusterMessage;
use gatecast_core::json::{Map, Value};
use gatecast_core::leadership::{
    grace_hold, member_live, members_messages, merge_member_parts, pick_leader, redis_keys, reply_url_allowed, state_frame, state_wanted_frame,
    transfer_wanted, wire_leader, Board, Eligible, Joiner, LeaderId, LeadershipRule, LeadershipRules, Member, Outcome, StateAnswer, TopicMembers,
    TopicState, TransferBook, LEADERSHIP_KEY_TTL_MS, LEADERSHIP_LUA, MEMBERS_MESSAGE_MAX_BYTES, TRANSFER_REQUEST_HEADER, TRANSFER_WAIT_MS,
};

use crate::cluster::Cluster;
use crate::control::ControlPlane;
use crate::pubsub::redis::RedisLists;

/// Who leads a topic, as the server sees it. ⇄ TypeScript `TopicLeader`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicLeader {
    pub connection_id: String,
    pub principal: Option<String>,
    pub term: u64,
}

/// A topic's leader changed. ⇄ TypeScript `LeaderChange`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderChange {
    pub topic: String,
    pub leader: Option<TopicLeader>,
    pub previous: Option<TopicLeader>,
}

/// A topic's state as the server sees it. ⇄ TypeScript `TopicStateValue`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicStateValue {
    pub bytes: Vec<u8>,
    /// The replay id the state covers.
    pub covers: String,
    /// The term of the leader that set it.
    pub term: u64,
}

/// What setting the state answers. ⇄ TypeScript `SetStateResult`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetStateResult {
    /// Set, by the leader of this term.
    Ok { term: u64 },
    /// Not the current leader, or not its current term: who leads, and its term.
    NotLeader { term: u64, leader: Option<LeaderId> },
    /// Larger than the topic's `maxBytes`.
    TooLarge,
    /// The topic has no state (or the request was malformed).
    Invalid,
}

/// Where membership is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeadershipMode {
    Memory,
    Redis,
    Transport,
}

const REDIS_RETRY: Duration = Duration::from_secs(30);

struct RedisBoards {
    lists: RedisLists,
    key_base: String,
    down_until: Mutex<Option<std::time::Instant>>,
}

impl RedisBoards {
    fn up(&self) -> bool {
        let mut down = self.down_until.lock().unwrap_or_else(|e| e.into_inner());
        match *down {
            Some(until) if std::time::Instant::now() < until => false,
            _ => {
                *down = None;
                true
            }
        }
    }

    async fn run(&self, topic: &str, args: Vec<String>) -> Option<String> {
        if !self.up() {
            return None;
        }
        match self.lists.eval_text(LEADERSHIP_LUA, &redis_keys(&self.key_base, topic), &args).await {
            Ok(reply) => Some(reply),
            Err(why) => {
                gatecast_core::dp_debug!("[leadership] redis failed: {why}");
                *self.down_until.lock().unwrap_or_else(|e| e.into_inner()) = Some(std::time::Instant::now() + REDIS_RETRY);
                None
            }
        }
    }

    async fn step(&self, topic: &str, step: &str, now: u64, rest: Vec<String>) -> Option<Outcome> {
        let mut args = vec![step.to_string(), now.to_string(), LEADERSHIP_KEY_TTL_MS.to_string()];
        args.extend(rest);
        let reply = self.run(topic, args).await?;
        Outcome::from_lua(&gatecast_core::json::parse(&reply)?)
    }
}

struct Known {
    term: u64,
    leader: Option<LeaderId>,
}

/// This instance's copy of a topic's state (Redis, transport).
struct Copy {
    state: TopicState,
    keep_ms: f64,
    /// Counting down its keep (transport: nobody is left anywhere).
    keep_task: Option<tokio::task::JoinHandle<()>>,
}

/// A multi-part `members` message being put back together.
struct Pending {
    round: u64,
    parts: u64,
    got: std::collections::BTreeMap<u64, Map>,
}

struct RemoteView {
    heard: u64,
    topics: HashMap<String, (Vec<Member>, u64)>,
}

#[derive(Default)]
struct State {
    known: HashMap<String, Known>,
    /// Memory: every topic's board; transport: this instance's own members.
    boards: HashMap<String, Board>,
    /// Each local connection's led topics, with its principal.
    joined: HashMap<String, HashMap<String, Option<String>>>,
    /// Topics with a held (disconnected) member of this instance's.
    held: HashSet<String>,
    remote: HashMap<String, RemoteView>,
    /// How many of this instance's connections are members of each topic.
    local_count: HashMap<String, usize>,
    /// This instance's copy of each topic's state (Redis, transport).
    copies: HashMap<String, Copy>,
    /// Subscribers waiting for the next state: told `state: null`, or a state followed by a gap (`join_waits`).
    waiting: HashMap<String, HashSet<String>>,
    /// The term a `stateWanted` was last asked (or sent) for, per topic.
    wanted: HashMap<String, u64>,
    /// Multi-part `members` messages being put back together, per sender.
    parts: HashMap<String, Pending>,
    round: u64,
    /// Transport: this instance's `state.request`s, and who waits on each.
    transfers: TransferBook,
    fetches: HashMap<String, Vec<tokio::sync::oneshot::Sender<Option<TopicState>>>>,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn leader_json(leader: &LeaderId) -> Value {
    let mut object = Map::new();
    object.insert("connectionId".into(), Value::String(leader.connection_id.clone()));
    if let Some(p) = &leader.principal {
        object.insert("principal".into(), Value::String(p.clone()));
    }
    Value::Object(object)
}

fn member_wire(member: &Member) -> Value {
    let mut object = Map::new();
    object.insert("c".into(), Value::String(member.connection_id.clone()));
    if let Some(p) = &member.principal {
        object.insert("p".into(), Value::String(p.clone()));
    }
    object.insert("e".into(), Value::Bool(member.eligible));
    object.insert("j".into(), Value::Number(number_text(member.join)));
    if let Some(h) = member.held_until {
        object.insert("h".into(), Value::Number(number_text(h)));
    }
    Value::Object(object)
}

/// A number as JSON writes it: whole numbers without a fraction.
fn number_text(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 9.0e15 {
        format!("{}", n as i64)
    } else {
        n.to_string()
    }
}

fn as_f64(value: Option<&Value>) -> Option<f64> {
    match value {
        Some(Value::Number(n)) => n.parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

fn member_from_wire(value: &Value, instance: &str) -> Option<Member> {
    let Value::Object(w) = value else { return None };
    let Some(Value::String(c)) = w.get("c") else { return None };
    let Some(Value::Bool(e)) = w.get("e") else { return None };
    let j = as_f64(w.get("j"))?;
    let principal = match w.get("p") {
        None => None,
        Some(Value::String(p)) => Some(p.clone()),
        Some(_) => return None,
    };
    let held_until = match w.get("h") {
        None => None,
        h @ Some(Value::Number(_)) => Some(as_f64(h)?),
        Some(_) => return None,
    };
    Some(Member { connection_id: c.clone(), principal, eligible: *e, instance: instance.to_string(), join: j, held_until })
}

/// Topic leadership for one gateway. ⇄ TypeScript `Leadership`.
pub struct Leadership {
    rules: LeadershipRules,
    tag: String,
    mode: LeadershipMode,
    plane: Weak<ControlPlane>,
    cluster: Option<Arc<Cluster>>,
    redis: Option<RedisBoards>,
    interval_ms: u64,
    lease_ms: u64,
    state: Mutex<State>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for Leadership {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Leadership").field("mode", &self.mode).field("rules", &self.rules.rules.len()).finish()
    }
}

impl Leadership {
    /// `redis`: the app's Redis (URL, key prefix) — membership is kept there.
    /// Otherwise transport-only when the plane has a transport, else memory.
    pub fn new(plane: &Arc<ControlPlane>, rules: LeadershipRules, cluster: Arc<Cluster>, redis: Option<(&str, Option<&str>)>) -> Arc<Self> {
        let redis = redis.and_then(|(url, prefix)| match RedisLists::new(url) {
            Ok(lists) => Some(RedisBoards { lists, key_base: gatecast_core::broadcast::redis_key_base(prefix), down_until: Mutex::new(None) }),
            Err(why) => {
                gatecast_core::dp_error!("gatecast: leadership: Redis unavailable: {why}");
                None
            }
        });
        let mode = if redis.is_some() {
            LeadershipMode::Redis
        } else if plane.transport_name().is_some() {
            LeadershipMode::Transport
        } else {
            LeadershipMode::Memory
        };
        Arc::new(Leadership {
            rules,
            tag: cluster.tag().to_string(),
            mode,
            plane: Arc::downgrade(plane),
            interval_ms: cluster.interval_ms(),
            lease_ms: cluster.lease_ms(),
            cluster: Some(cluster),
            redis,
            state: Mutex::new(State::default()),
            tasks: Mutex::new(Vec::new()),
        })
    }

    pub fn mode(&self) -> LeadershipMode {
        self.mode
    }

    pub fn rules(&self) -> &LeadershipRules {
        &self.rules
    }

    pub fn rule_for(&self, topic: &str) -> Option<&LeadershipRule> {
        self.rules.rule_for(topic)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn spawn(&self, task: impl std::future::Future<Output = ()> + Send + 'static) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let handle = runtime.spawn(task);
            let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
            tasks.retain(|t| !t.is_finished());
            tasks.push(handle);
        }
    }

    /// Listen to the cluster; sweep every interval (Redis, transport).
    pub fn start(self: &Arc<Self>) {
        if let Some(cluster) = &self.cluster {
            let weak = Arc::downgrade(self);
            cluster.on_message(Arc::new(move |message: &ClusterMessage| {
                if let Some(leadership) = weak.upgrade() {
                    leadership.receive(message);
                }
            }));
        }
        if self.mode != LeadershipMode::Memory {
            let weak = Arc::downgrade(self);
            let interval = self.interval_ms;
            self.spawn(async move {
                let mut every = tokio::time::interval(Duration::from_millis(interval));
                every.tick().await;
                loop {
                    every.tick().await;
                    let Some(leadership) = weak.upgrade() else { return };
                    leadership.sweep().await;
                }
            });
        }
    }

    /// Stop sweeping; this instance's members leave at once (an orderly stop hands over).
    pub async fn stop(self: &Arc<Self>) {
        for task in self.tasks.lock().unwrap_or_else(|e| e.into_inner()).drain(..) {
            task.abort();
        }
        let joined: Vec<(String, Vec<String>)> = self.lock().joined.iter().map(|(id, topics)| (id.clone(), topics.keys().cloned().collect())).collect();
        for (id, topics) in joined {
            for topic in topics {
                self.leave(&id, &topic, false).await;
            }
        }
    }

    /// Who leads `topic`: as the store says (memory, Redis) or as this instance works it out (transport).
    pub async fn leader(&self, topic: &str) -> Option<TopicLeader> {
        if let (LeadershipMode::Redis, Some(redis)) = (self.mode, &self.redis) {
            if let Some(read) = redis.step(topic, "read", now_ms(), Vec::new()).await {
                return read.leader.map(|l| TopicLeader { connection_id: l.connection_id, principal: l.principal, term: read.term });
            }
        }
        let state = self.lock();
        let (term, leader) = match self.mode {
            LeadershipMode::Memory => state.boards.get(topic).map(|b| (b.term, b.leader.clone())).unwrap_or((0, None)),
            _ => state.known.get(topic).map(|k| (k.term, k.leader.clone())).unwrap_or((0, None)),
        };
        leader.map(|l| TopicLeader { connection_id: l.connection_id, principal: l.principal, term })
    }

    /// A connection subscribed to a led topic: its place, and the leader for
    /// its reply (`{ connectionId, principal?, term, you }` or `null`).
    pub async fn join(self: &Arc<Self>, id: &str, principal: Option<String>, topic: &str, eligible: bool) -> Value {
        let now = now_ms();
        {
            let mut state = self.lock();
            let fresh = state.joined.entry(id.to_string()).or_default().insert(topic.to_string(), principal.clone()).is_none();
            if fresh {
                *state.local_count.entry(topic.to_string()).or_default() += 1;
            }
        }
        let joiner = Joiner { connection_id: id.to_string(), principal: principal.clone(), eligible, instance: self.tag.clone() };
        match self.mode {
            LeadershipMode::Redis => {
                let args = vec![id.to_string(), principal.clone().unwrap_or_default(), if eligible { "1" } else { "0" }.to_string(), self.tag.clone()];
                if let Some(outcome) = self.redis.as_ref().expect("redis mode").step(topic, "join", now, args).await {
                    self.settled(topic, &outcome, Some(id));
                }
            }
            LeadershipMode::Memory => {
                let outcome = self.lock().boards.entry(topic.to_string()).or_default().join(&joiner, now as f64, None);
                self.accept(topic, outcome.term, outcome.leader, Some(id));
            }
            LeadershipMode::Transport => {
                self.lock().boards.entry(topic.to_string()).or_default().join(&joiner, now as f64, Some(now as f64));
                self.recompute(topic, Some(id));
                self.broadcast(&[topic.to_string()], false);
            }
        }
        let state = self.lock();
        let known = state.known.get(topic);
        wire_leader(known.and_then(|k| k.leader.as_ref()), known.map(|k| k.term).unwrap_or(0), id)
    }

    /// A connection leaves a led topic: unsubscribed or revoked
    /// (`disconnected` false), or gone (true: a leader with `graceMs` keeps
    /// its place).
    pub async fn leave(self: &Arc<Self>, id: &str, topic: &str, disconnected: bool) {
        let now = now_ms();
        let principal = {
            let mut state = self.lock();
            let Some(topics) = state.joined.get_mut(id) else { return };
            let Some(principal) = topics.remove(topic) else { return };
            if topics.is_empty() {
                state.joined.remove(id);
            }
            match state.local_count.get_mut(topic) {
                Some(n) if *n > 1 => *n -= 1,
                _ => {
                    state.local_count.remove(topic);
                }
            }
            if let Some(waiting) = state.waiting.get_mut(topic) {
                waiting.remove(id);
                if waiting.is_empty() {
                    state.waiting.remove(topic);
                }
            }
            principal
        };
        let leads = self.lock().known.get(topic).and_then(|k| k.leader.as_ref()).is_some_and(|l| l.connection_id == id);
        let hold = match (disconnected, self.rule_for(topic)) {
            (true, Some(rule)) => grace_hold(leads, principal.as_deref(), rule.grace_ms, now as f64),
            _ => None,
        };
        if let Some(until) = hold {
            self.expire_at(topic, until);
        }
        match self.mode {
            LeadershipMode::Redis => {
                let args = vec![id.to_string(), hold.map(|h| format!("{}", h as u64)).unwrap_or_default()];
                if let Some(outcome) = self.redis.as_ref().expect("redis mode").step(topic, "leave", now, args).await {
                    self.settled(topic, &outcome, None);
                }
                // Redis keeps the state for whoever joins next; this instance's copy goes with its last member.
                let mut state = self.lock();
                if !state.local_count.contains_key(topic) && !state.held.contains(topic) {
                    state.copies.remove(topic);
                }
            }
            LeadershipMode::Memory => {
                let outcome = self.lock().boards.entry(topic.to_string()).or_default().leave(id, hold, now as f64);
                self.accept(topic, outcome.term, outcome.leader, None);
                self.drop_kept_state_at(topic);
            }
            LeadershipMode::Transport => {
                {
                    let mut state = self.lock();
                    let board = state.boards.entry(topic.to_string()).or_default();
                    if let Some(at) = board.members.iter().position(|m| m.connection_id == id) {
                        match hold {
                            Some(until) => board.members[at].held_until = Some(until),
                            None => {
                                board.members.remove(at);
                            }
                        }
                    }
                }
                self.recompute(topic, None);
                self.broadcast(&[topic.to_string()], false);
            }
        }
    }

    /// Every led topic of a closed connection.
    pub fn disconnected(self: &Arc<Self>, id: &str) {
        let topics: Vec<String> = self.lock().joined.get(id).map(|t| t.keys().cloned().collect()).unwrap_or_default();
        for topic in topics {
            let (this, id) = (Arc::clone(self), id.to_string());
            self.spawn(async move { this.leave(&id, &topic, true).await });
        }
    }

    /// Revoked subscriptions leave their topics (no grace).
    pub fn revoked(self: &Arc<Self>, id: &str, patterns: &[String]) {
        for topic in patterns {
            if self.lock().joined.get(id).is_some_and(|t| t.contains_key(topic)) {
                let (this, id, topic) = (Arc::clone(self), id.to_string(), topic.clone());
                self.spawn(async move { this.leave(&id, &topic, false).await });
            }
        }
    }

    /// At `until`, a held place runs out: reap it now rather than at the next sweep.
    fn expire_at(self: &Arc<Self>, topic: &str, until: f64) {
        self.lock().held.insert(topic.to_string());
        let this = Arc::clone(self);
        let topic = topic.to_string();
        let wait = (until as u64).saturating_sub(now_ms()) + 1;
        self.spawn(async move {
            tokio::time::sleep(Duration::from_millis(wait)).await;
            this.reap(&topic, Vec::new()).await;
            this.lock().held.remove(&topic);
        });
    }

    /// A Redis step's outcome: taken here, and a change it made told to the other instances.
    fn settled(&self, topic: &str, outcome: &Outcome, exclude: Option<&str>) {
        if outcome.changed {
            if let Some(cluster) = self.cluster.clone() {
                let mut message = Map::new();
                message.insert("op".into(), Value::String("leader".into()));
                message.insert("from".into(), Value::String(self.tag.clone()));
                message.insert("subject".into(), Value::String(topic.to_string()));
                message.insert("term".into(), Value::Number(outcome.term.to_string()));
                if let Some(leader) = &outcome.leader {
                    message.insert("leader".into(), leader_json(leader));
                }
                self.spawn(async move { cluster.send(message).await });
            }
        }
        self.accept(topic, outcome.term, outcome.leader.clone(), exclude);
    }

    /// A leader as stores report it: a higher term than this instance knew is
    /// told to its exact subscribers and to `leader_changes`; older is ignored.
    fn accept(&self, topic: &str, term: u64, leader: Option<LeaderId>, exclude: Option<&str>) {
        let previous = {
            let mut state = self.lock();
            let previous = state.known.get(topic).map(|k| (k.term, k.leader.clone()));
            if previous.as_ref().is_some_and(|(t, _)| term <= *t) {
                return;
            }
            state.known.insert(topic.to_string(), Known { term, leader: leader.clone() });
            previous
        };
        if previous.is_none() && leader.is_none() {
            return;
        }
        gatecast_core::dp_debug!(
            "[leadership] topic={topic} leader={} term={term}",
            leader.as_ref().map(|l| l.connection_id.as_str()).unwrap_or("-")
        );
        // A new leader is asked for the state subscribers here still wait for.
        if leader.is_some() && self.lock().waiting.contains_key(topic) {
            self.ask_leader(topic);
        }
        let Some(plane) = self.plane.upgrade() else { return };
        plane.push_to_exact_subscribers(topic, exclude, |recipient| {
            let mut frame = Map::new();
            frame.insert("topic".into(), Value::String(topic.to_string()));
            frame.insert("action".into(), Value::String("leader".into()));
            frame.insert("leader".into(), wire_leader(leader.as_ref(), term, recipient));
            Value::Object(frame).to_string()
        });
        let as_topic_leader = |l: &LeaderId, term: u64| TopicLeader { connection_id: l.connection_id.clone(), principal: l.principal.clone(), term };
        plane.leader_changed(LeaderChange {
            topic: topic.to_string(),
            leader: leader.as_ref().map(|l| as_topic_leader(l, term)),
            previous: previous.and_then(|(t, l)| l.map(|l| as_topic_leader(&l, t))),
        });
    }

    // ── Transport-only ───────────────────────────────────────────────────

    /// A topic's members, here and as the others last told (transport).
    fn members_of(state: &State, topic: &str) -> Vec<Member> {
        let mut members: Vec<Member> = state.boards.get(topic).map(|b| b.members.clone()).unwrap_or_default();
        for view in state.remote.values() {
            if let Some((remote, _)) = view.topics.get(topic) {
                members.extend(remote.iter().cloned());
            }
        }
        members
    }

    /// Work out the leader again; a change takes the highest term seen, plus one.
    fn recompute(&self, topic: &str, exclude: Option<&str>) {
        self.keep_copy(topic);
        let next = {
            let state = self.lock();
            let mut members: Vec<Member> = state.boards.get(topic).map(|b| b.members.clone()).unwrap_or_default();
            for view in state.remote.values() {
                if let Some((remote, _)) = view.topics.get(topic) {
                    members.extend(remote.iter().cloned());
                }
            }
            let next = pick_leader(&members, now_ms() as f64).map(|m| LeaderId { connection_id: m.connection_id.clone(), principal: m.principal.clone() });
            let known = state.known.get(topic);
            if next.as_ref().map(|l| &l.connection_id) == known.and_then(|k| k.leader.as_ref()).map(|l| &l.connection_id) {
                return;
            }
            let mut seen = known.map(|k| k.term).unwrap_or(0);
            for view in state.remote.values() {
                seen = seen.max(view.topics.get(topic).map(|(_, t)| *t).unwrap_or(0));
            }
            (next, seen + 1)
        };
        self.accept(topic, next.1, next.0, exclude);
    }

    /// Tell the others this instance's members of `topics` (`full`: of every topic it has).
    fn broadcast(&self, topics: &[String], full: bool) {
        if self.mode != LeadershipMode::Transport {
            return;
        }
        let Some(cluster) = self.cluster.clone() else { return };
        let (out, round) = {
            let mut state = self.lock();
            let mut out: Vec<TopicMembers> = Vec::new();
            for topic in topics {
                let mut members = state.boards.get(topic).map(|b| b.members.clone()).unwrap_or_default();
                if full && members.is_empty() {
                    continue;
                }
                members.sort_by(gatecast_core::leadership::compare_members);
                let term = state.known.get(topic).map(|k| k.term).unwrap_or(0);
                out.push((topic.clone(), members.iter().map(member_wire).collect(), term));
            }
            state.round += 1;
            (out, state.round)
        };
        // In parts small enough for any transport (Postgres NOTIFY stops at 8000 bytes).
        let messages = members_messages(&self.tag, full, &out, round, MEMBERS_MESSAGE_MAX_BYTES);
        self.spawn(async move {
            for message in messages {
                cluster.send(message).await;
            }
        });
    }

    fn receive(self: &Arc<Self>, message: &ClusterMessage) {
        match (message.op.as_str(), self.mode) {
            ("state.changed", _) => {
                let Some(Value::String(topic)) = message.fields.get("subject") else { return };
                let Some(term) = as_f64(message.fields.get("term")) else { return };
                self.state_changed(topic, term as u64);
            }
            ("state.request", LeadershipMode::Transport) => self.answer_request(message),
            ("state.wanted", _) => {
                let (Some(Value::String(topic)), Some(Value::String(leader))) = (message.fields.get("subject"), message.fields.get("leader")) else {
                    return;
                };
                self.push_state_wanted(topic, leader);
            }
            ("leader", LeadershipMode::Redis) => {
                let Some(Value::String(topic)) = message.fields.get("subject") else { return };
                let Some(term) = as_f64(message.fields.get("term")) else { return };
                let leader = match message.fields.get("leader") {
                    None => None,
                    Some(Value::Object(l)) => match l.get("connectionId") {
                        Some(Value::String(c)) => Some(LeaderId {
                            connection_id: c.clone(),
                            principal: match l.get("principal") {
                                Some(Value::String(p)) => Some(p.clone()),
                                _ => None,
                            },
                        }),
                        _ => return,
                    },
                    Some(_) => return,
                };
                self.accept(topic, term as u64, leader, None);
            }
            ("members", LeadershipMode::Transport) => {
                let Some(Value::Object(topics)) = message.fields.get("topics") else { return };
                let full = matches!(message.fields.get("full"), Some(Value::Bool(true)));
                let affected: Vec<String> = {
                    let mut state = self.lock();
                    state.remote.entry(message.from.clone()).or_insert_with(|| RemoteView { heard: 0, topics: HashMap::new() }).heard = now_ms();
                    // One of several parts: applied once every part of its round is here.
                    let merged;
                    let topics = match message.fields.get("parts") {
                        None => topics,
                        Some(parts) => {
                            let (Some(round), Some(part), Some(parts)) = (as_f64(message.fields.get("round")), as_f64(message.fields.get("part")), as_f64(Some(parts)))
                            else {
                                return;
                            };
                            if part.fract() != 0.0 || parts.fract() != 0.0 || part < 0.0 || part >= parts || parts > 10_000.0 {
                                return;
                            }
                            let (round, part, parts) = (round as u64, part as u64, parts as u64);
                            let pending = state.parts.entry(message.from.clone()).or_insert_with(|| Pending { round, parts, got: Default::default() });
                            if pending.round != round || pending.parts != parts {
                                *pending = Pending { round, parts, got: Default::default() };
                            }
                            pending.got.insert(part, topics.clone());
                            if (pending.got.len() as u64) < parts {
                                return;
                            }
                            let pending = state.parts.remove(&message.from).expect("pending parts");
                            merged = merge_member_parts(&pending.got.values().collect::<Vec<_>>());
                            &merged
                        }
                    };
                    let view = state.remote.entry(message.from.clone()).or_insert_with(|| RemoteView { heard: 0, topics: HashMap::new() });
                    let mut affected: Vec<String> = if full { view.topics.keys().cloned().collect() } else { Vec::new() };
                    if full {
                        view.topics.clear();
                    }
                    for (topic, value) in topics {
                        let Value::Object(entry) = value else { continue };
                        let Some(Value::Array(list)) = entry.get("members") else { continue };
                        let members: Vec<Member> = list.iter().filter_map(|m| member_from_wire(m, &message.from)).collect();
                        let term = as_f64(entry.get("term")).unwrap_or(0.0) as u64;
                        if members.is_empty() {
                            view.topics.remove(topic);
                        } else {
                            view.topics.insert(topic.clone(), (members, term));
                        }
                        affected.push(topic.clone());
                    }
                    affected
                };
                for topic in affected {
                    self.recompute(&topic, None);
                }
            }
            _ => {}
        }
    }

    // ── The topic state ──────────────────────────────────────────────────

    /// A topic's state as joiners are served it: memory, the board; Redis,
    /// Redis (this instance's copy when Redis fails); transport, this
    /// instance's copy — or, without one, the copy of the instance holding
    /// it, moved here (`state.request`; `None` when none answers within
    /// [`TRANSFER_WAIT_MS`]). `joiner`: the member asking, not counted as one
    /// that could hold it. ⇄ TypeScript `Leadership.stateFor`.
    pub async fn state_for(&self, topic: &str, joiner: Option<&str>) -> Option<TopicState> {
        let rule = self.rule_for(topic)?.state?;
        match self.mode {
            LeadershipMode::Memory => return self.lock().boards.get_mut(topic)?.get_state(now_ms() as f64),
            LeadershipMode::Redis => {
                let args = vec!["getstate".to_string(), now_ms().to_string(), LEADERSHIP_KEY_TTL_MS.to_string()];
                if let Some(reply) = self.redis.as_ref().expect("redis mode").run(topic, args).await {
                    return gatecast_core::json::parse(&reply).as_ref().and_then(TopicState::from_lua);
                }
            }
            LeadershipMode::Transport => {}
        }
        let others = {
            let state = self.lock();
            if let Some(copy) = state.copies.get(topic) {
                return Some(copy.state.clone());
            }
            if self.mode != LeadershipMode::Transport {
                return None;
            }
            Self::members_of(&state, topic).iter().filter(|m| Some(m.connection_id.as_str()) != joiner).count()
        };
        if !transfer_wanted(others, rule.keep_ms) {
            return None;
        }
        self.fetch_state(topic, false).await
    }

    // ── Moving the state between instances (transport only) ──────────────

    /// Ask the instance holding `topic`'s state for it: one `state.request`
    /// per topic at a time (joiners share it; `fresh`, a new one — the state
    /// changed since). The state, or `None` after [`TRANSFER_WAIT_MS`].
    /// ⇄ TypeScript `Leadership.fetchState`.
    async fn fetch_state(&self, topic: &str, fresh: bool) -> Option<TopicState> {
        let cluster = self.cluster.clone()?;
        let reply_url = cluster.reply_url()?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (id, shared) = {
            let mut state = self.lock();
            let (id, shared) = state.transfers.request(topic, &gatecast_core::by_reference::new_ref_id(), now_ms(), fresh);
            state.fetches.entry(id.clone()).or_default().push(tx);
            (id, shared)
        };
        if !shared {
            // The wait: when it is over, whoever still waits gets none.
            let (weak, waited) = (self.plane.clone(), id.clone());
            self.spawn(async move {
                tokio::time::sleep(Duration::from_millis(TRANSFER_WAIT_MS)).await;
                let Some(plane) = weak.upgrade() else { return };
                if let Some(leadership) = plane.leadership() {
                    let mut state = leadership.lock();
                    if state.transfers.timeout(&waited) {
                        gatecast_core::dp_debug!("[leadership] state.request {waited}: no answer");
                    }
                    state.fetches.remove(&waited);
                }
            });
            gatecast_core::dp_debug!("[leadership] topic={topic} state.request {id}");
            let mut message = Map::new();
            message.insert("op".into(), Value::String("state.request".into()));
            message.insert("from".into(), Value::String(self.tag.clone()));
            message.insert("subject".into(), Value::String(topic.to_string()));
            message.insert("requestId".into(), Value::String(id));
            message.insert("replyUrl".into(), Value::String(reply_url));
            self.spawn(async move { cluster.send(message).await });
        }
        tokio::time::timeout(Duration::from_millis(TRANSFER_WAIT_MS + 1000), rx).await.ok()?.ok()?
    }

    /// Another instance asks for a topic's state: answered only by one
    /// holding a copy, to the asker's own address. ⇄ TypeScript `answerRequest`.
    fn answer_request(&self, message: &ClusterMessage) {
        let (Some(Value::String(topic)), Some(Value::String(request_id)), Some(Value::String(reply_url))) =
            (message.fields.get("subject"), message.fields.get("requestId"), message.fields.get("replyUrl"))
        else {
            return;
        };
        let Some(state) = self.lock().copies.get(topic).map(|c| c.state.clone()) else { return };
        let Some(cluster) = self.cluster.clone() else { return };
        if !reply_url_allowed(reply_url, cluster.base_known(&message.from).as_deref()) {
            gatecast_core::dp_debug!("[leadership] topic={topic} state.request from {}: reply URL not under its base, ignored", message.from);
            return;
        }
        gatecast_core::dp_debug!("[leadership] topic={topic} answering state.request {request_id} from {}", message.from);
        let headers = vec![
            ("content-type", "application/octet-stream".to_string()),
            ("gatecast-covers", state.covers.clone()),
            ("gatecast-term", state.term.to_string()),
            (TRANSFER_REQUEST_HEADER, request_id.clone()),
        ];
        let body = gatecast_core::base64::decode(&state.data).unwrap_or_default();
        let (url, topic, request_id) = (reply_url.clone(), topic.clone(), request_id.clone());
        self.spawn(async move {
            let status = cluster.post(&url, &headers, body, Duration::from_millis(TRANSFER_WAIT_MS)).await;
            gatecast_core::dp_debug!("[leadership] topic={topic} state.request {request_id} answered: {status:?}");
        });
    }

    /// The largest answer `request_id` may carry (its topic's `maxBytes`), or
    /// `None` when it is not pending.
    pub fn transfer_limit(&self, request_id: &str) -> Option<u64> {
        let topic = self.lock().transfers.topic_of(request_id, now_ms())?.to_string();
        self.rule_for(&topic)?.state.map(|s| s.max_bytes)
    }

    /// An answer to this instance's `state.request`: accepted once, while its
    /// joiners wait. The state is kept here (unless a newer copy arrived) and
    /// handed to them. False: unknown, already answered or too late.
    /// ⇄ TypeScript `acceptTransfer`.
    pub fn accept_transfer(&self, request_id: &str, covers: &str, term: u64, bytes: &[u8]) -> bool {
        let topic;
        let waiters;
        let state = TopicState { data: gatecast_core::base64::encode(bytes), covers: covers.to_string(), term };
        {
            let mut guard = self.lock();
            let Some(found) = guard.transfers.answer(request_id, now_ms()) else {
                guard.fetches.remove(request_id);
                return false;
            };
            topic = found;
            waiters = guard.fetches.remove(request_id).unwrap_or_default();
            if let Some(rule) = self.rule_for(&topic).and_then(|r| r.state) {
                let newer = guard.copies.get(&topic).is_some_and(|c| c.state.term >= term);
                if !newer {
                    if let Some(task) = guard.copies.remove(&topic).and_then(|c| c.keep_task) {
                        task.abort();
                    }
                    guard.copies.insert(topic.clone(), Copy { state: state.clone(), keep_ms: rule.keep_ms, keep_task: None });
                }
            }
        }
        self.keep_copy(&topic);
        gatecast_core::dp_debug!("[leadership] topic={topic} state.request {request_id}: got {} bytes", bytes.len());
        for waiter in waiters {
            let _ = waiter.send(Some(state.clone()));
        }
        true
    }

    /// `ControlPlane::topic_state`: the bytes, what they cover and the setter's term.
    pub async fn topic_state(&self, topic: &str) -> Option<TopicStateValue> {
        let state = self.state_for(topic, None).await?;
        Some(TopicStateValue { bytes: gatecast_core::base64::decode(&state.data).unwrap_or_default(), covers: state.covers, term: state.term })
    }

    /// The leader sets the topic's state (`data` base64; `bytes` its decoded
    /// size): refused past `maxBytes`, or by the store's fence (only the
    /// current leader, naming its current term). On success this instance
    /// keeps a copy, the others are told, and waiting subscribers get it.
    /// ⇄ TypeScript `Leadership.setState`.
    pub async fn set_state(self: &Arc<Self>, id: &str, topic: &str, term: u64, covers: &str, data: &str, bytes: usize) -> SetStateResult {
        let Some(rule) = self.rule_for(topic).and_then(|r| r.state) else { return SetStateResult::Invalid };
        if bytes as u64 > rule.max_bytes {
            return SetStateResult::TooLarge;
        }
        let now = now_ms();
        let answer = match self.mode {
            LeadershipMode::Memory => self.lock().boards.entry(topic.to_string()).or_default().set_state(id, term, covers, data, rule.keep_ms, now as f64),
            _ => {
                let mut answer = None;
                if let (LeadershipMode::Redis, Some(redis)) = (self.mode, &self.redis) {
                    let args = vec![
                        "state".to_string(),
                        now.to_string(),
                        LEADERSHIP_KEY_TTL_MS.to_string(),
                        id.to_string(),
                        term.to_string(),
                        covers.to_string(),
                        data.to_string(),
                        number_text(rule.keep_ms),
                    ];
                    if let Some(reply) = redis.run(topic, args).await {
                        answer = gatecast_core::json::parse(&reply).as_ref().and_then(StateAnswer::from_lua);
                    }
                }
                // Transport only (or Redis down): fenced by what this instance knows.
                let answer = answer.unwrap_or_else(|| {
                    let state = self.lock();
                    let known = state.known.get(topic);
                    let leads = known.and_then(|k| k.leader.as_ref()).is_some_and(|l| l.connection_id == id);
                    match known {
                        Some(k) if leads && k.term == term => StateAnswer { ok: true, term, leader: None },
                        _ => StateAnswer { ok: false, term: known.map(|k| k.term).unwrap_or(0), leader: known.and_then(|k| k.leader.clone()) },
                    }
                });
                if answer.ok {
                    {
                        let mut state = self.lock();
                        if let Some(previous) = state.copies.remove(topic) {
                            if let Some(task) = previous.keep_task {
                                task.abort();
                            }
                        }
                        let copy = Copy { state: TopicState { data: data.to_string(), covers: covers.to_string(), term }, keep_ms: rule.keep_ms, keep_task: None };
                        state.copies.insert(topic.to_string(), copy);
                    }
                    if let Some(cluster) = self.cluster.clone() {
                        let mut message = Map::new();
                        message.insert("op".into(), Value::String("state.changed".into()));
                        message.insert("from".into(), Value::String(self.tag.clone()));
                        message.insert("subject".into(), Value::String(topic.to_string()));
                        message.insert("term".into(), Value::Number(term.to_string()));
                        message.insert("covers".into(), Value::String(covers.to_string()));
                        self.spawn(async move { cluster.send(message).await });
                    }
                }
                answer
            }
        };
        if !answer.ok {
            return SetStateResult::NotLeader { term: answer.term, leader: answer.leader };
        }
        self.lock().wanted.remove(topic);
        self.deliver_waiting(topic, &TopicState { data: data.to_string(), covers: covers.to_string(), term });
        SetStateResult::Ok { term }
    }

    /// A joiner was told `state: null`, or a state followed by a gap
    /// (`join_waits`): it waits for the next state, and the leader — unless it
    /// is the joiner — is asked for one (`stateWanted`, once per term until a
    /// state is set). ⇄ TypeScript `Leadership.awaitState`.
    pub fn await_state(self: &Arc<Self>, id: &str, topic: &str) {
        self.lock().waiting.entry(topic.to_string()).or_default().insert(id.to_string());
        self.ask_leader(topic);
    }

    /// Ask the topic's leader for its state, when a subscriber other than the leader waits.
    fn ask_leader(&self, topic: &str) {
        let (leader, term, local) = {
            let state = self.lock();
            let Some(known) = state.known.get(topic) else { return };
            let Some(leader) = known.leader.as_ref().map(|l| l.connection_id.clone()) else { return };
            let Some(waiting) = state.waiting.get(topic) else { return };
            if waiting.iter().all(|id| *id == leader) {
                return;
            }
            let local = state.joined.get(&leader).is_some_and(|t| t.contains_key(topic));
            (leader, known.term, local)
        };
        if local {
            self.push_state_wanted(topic, &leader);
            return;
        }
        {
            let mut state = self.lock();
            if state.wanted.get(topic) == Some(&term) {
                return;
            }
            state.wanted.insert(topic.to_string(), term);
        }
        if let Some(cluster) = self.cluster.clone() {
            let mut message = Map::new();
            message.insert("op".into(), Value::String("state.wanted".into()));
            message.insert("from".into(), Value::String(self.tag.clone()));
            message.insert("subject".into(), Value::String(topic.to_string()));
            message.insert("leader".into(), Value::String(leader));
            self.spawn(async move { cluster.send(message).await });
        }
    }

    /// Tell the leader's connection, when it is here, that its state is
    /// wanted: once per term until a state is set. Asked even when a copy is
    /// kept: a subscriber whose state was followed by a gap needs a newer one.
    fn push_state_wanted(&self, topic: &str, leader: &str) {
        {
            let mut state = self.lock();
            if !state.joined.get(leader).is_some_and(|t| t.contains_key(topic)) {
                return;
            }
            let Some(term) = state.known.get(topic).filter(|k| k.leader.as_ref().is_some_and(|l| l.connection_id == leader)).map(|k| k.term) else {
                return;
            };
            if state.wanted.get(topic) == Some(&term) {
                return;
            }
            state.wanted.insert(topic.to_string(), term);
        }
        gatecast_core::dp_debug!("[leadership] topic={topic} stateWanted leader={leader}");
        if let Some(plane) = self.plane.upgrade() {
            plane.push(leader, state_wanted_frame(topic).as_bytes());
        }
    }

    /// Waiting subscribers here receive `state`, and wait no more.
    fn deliver_waiting(&self, topic: &str, state: &TopicState) {
        let Some(waiting) = self.lock().waiting.remove(topic) else { return };
        let Some(plane) = self.plane.upgrade() else { return };
        let frame = state_frame(topic, Some(state));
        for id in waiting {
            plane.push(&id, frame.as_bytes());
        }
    }

    /// Another instance's leader set the state: an older copy here is
    /// dropped; with Redis, waiting subscribers here get it.
    fn state_changed(self: &Arc<Self>, topic: &str, term: u64) {
        let waiting = {
            let mut state = self.lock();
            if state.copies.get(topic).is_some_and(|c| c.state.term <= term) {
                if let Some(task) = state.copies.remove(topic).and_then(|c| c.keep_task) {
                    task.abort();
                }
            }
            state.wanted.remove(topic);
            state.waiting.contains_key(topic)
        };
        if self.mode == LeadershipMode::Redis && waiting {
            let (this, topic) = (Arc::clone(self), topic.to_string());
            self.spawn(async move {
                if let Some(state) = this.state_for(&topic, None).await {
                    this.deliver_waiting(&topic, &state);
                }
            });
        }
        // Transport: subscribers waiting here get it from the instance holding it.
        if self.mode == LeadershipMode::Transport && waiting {
            let (this, topic) = (Arc::clone(self), topic.to_string());
            self.spawn(async move {
                if let Some(state) = this.fetch_state(&topic, true).await {
                    this.deliver_waiting(&topic, &state);
                }
            });
        }
    }

    /// Transport mode: this instance's copy stays while the topic has members
    /// anywhere; once it has none, it is kept for `keepMs`, then dropped.
    fn keep_copy(&self, topic: &str) {
        let mut state = self.lock();
        if !state.copies.contains_key(topic) {
            return;
        }
        let anywhere = state.boards.get(topic).is_some_and(|b| !b.members.is_empty())
            || state.remote.values().any(|v| v.topics.get(topic).is_some_and(|(m, _)| !m.is_empty()));
        let copy = state.copies.get_mut(topic).expect("a copy");
        if anywhere {
            if let Some(task) = copy.keep_task.take() {
                task.abort();
            }
            return;
        }
        if copy.keep_ms <= 0.0 {
            state.copies.remove(topic);
            return;
        }
        if copy.keep_task.is_some() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let (weak, topic_name, wait, term) = (self.plane.clone(), topic.to_string(), copy.keep_ms as u64, copy.state.term);
        let handle = runtime.spawn(async move {
            tokio::time::sleep(Duration::from_millis(wait)).await;
            let Some(plane) = weak.upgrade() else { return };
            if let Some(leadership) = plane.leadership() {
                let mut state = leadership.lock();
                if state.copies.get(&topic_name).is_some_and(|c| c.state.term == term && c.keep_task.is_some()) {
                    state.copies.remove(&topic_name);
                }
            }
        });
        copy.keep_task = Some(handle);
    }

    /// Memory mode: a state kept after the last member left is dropped when its keep runs out.
    fn drop_kept_state_at(&self, topic: &str) {
        let Some(until) = self.lock().boards.get(topic).and_then(|b| b.state.as_ref()).and_then(|s| s.until) else { return };
        let wait = (until as u64).saturating_sub(now_ms()) + 1;
        let (weak, topic) = (self.plane.clone(), topic.to_string());
        self.spawn(async move {
            tokio::time::sleep(Duration::from_millis(wait)).await;
            let Some(plane) = weak.upgrade() else { return };
            if let Some(leadership) = plane.leadership() {
                if let Some(board) = leadership.lock().boards.get_mut(&topic) {
                    board.get_state(now_ms() as f64);
                }
            }
        });
    }

    // ── The sweep ────────────────────────────────────────────────────────

    async fn reap(&self, topic: &str, gone: Vec<String>) {
        let now = now_ms();
        match self.mode {
            LeadershipMode::Redis => {
                if let Some(outcome) = self.redis.as_ref().expect("redis mode").step(topic, "reap", now, gone).await {
                    self.settled(topic, &outcome, None);
                }
            }
            LeadershipMode::Memory => {
                let outcome = self.lock().boards.entry(topic.to_string()).or_default().reap(&gone, now as f64);
                self.accept(topic, outcome.term, outcome.leader, None);
                self.drop_kept_state_at(topic);
            }
            LeadershipMode::Transport => {
                if let Some(board) = self.lock().boards.get_mut(topic) {
                    board.members.retain(|m| member_live(m, now as f64));
                }
                self.recompute(topic, None);
                self.broadcast(&[topic.to_string()], false);
            }
        }
    }

    /// Every interval: transport, forget silent instances and tell the others; Redis, reap gone instances.
    async fn sweep(&self) {
        let now = now_ms();
        match self.mode {
            LeadershipMode::Transport => {
                let (silent, changed, mine) = {
                    let mut state = self.lock();
                    let silent: Vec<String> = state
                        .remote
                        .iter()
                        .filter(|(_, view)| now.saturating_sub(view.heard) >= self.lease_ms)
                        .flat_map(|(_, view)| view.topics.keys().cloned().collect::<Vec<_>>())
                        .collect();
                    let lease = self.lease_ms;
                    state.remote.retain(|_, view| now.saturating_sub(view.heard) < lease);
                    let mut changed = Vec::new();
                    for (topic, board) in state.boards.iter_mut() {
                        let before = board.members.len();
                        board.members.retain(|m| member_live(m, now as f64));
                        if board.members.len() != before {
                            changed.push(topic.clone());
                        }
                    }
                    state.boards.retain(|_, board| !board.members.is_empty());
                    let mine: Vec<String> = state.boards.keys().cloned().collect();
                    (silent, changed, mine)
                };
                for topic in silent.iter().chain(changed.iter()) {
                    self.recompute(topic, None);
                }
                self.broadcast(&mine, true);
            }
            LeadershipMode::Redis => {
                let topics: Vec<String> = {
                    let state = self.lock();
                    let mut topics: HashSet<String> = state.held.clone();
                    for joined in state.joined.values() {
                        topics.extend(joined.keys().cloned());
                    }
                    topics.into_iter().collect()
                };
                let redis = self.redis.as_ref().expect("redis mode");
                for topic in topics {
                    let args = vec!["instances".to_string(), now.to_string(), LEADERSHIP_KEY_TTL_MS.to_string()];
                    let Some(reply) = redis.run(&topic, args).await else { continue };
                    let instances: Vec<String> = match gatecast_core::json::parse(&reply) {
                        Some(Value::Array(list)) => list
                            .into_iter()
                            .filter_map(|v| match v {
                                Value::String(s) => Some(s),
                                _ => None,
                            })
                            .collect(),
                        _ => continue,
                    };
                    let gone = match &self.cluster {
                        Some(cluster) => cluster.gone_by_lease(&instances).await.unwrap_or_default(),
                        None => Vec::new(),
                    };
                    self.reap(&topic, gone).await;
                }
            }
            LeadershipMode::Memory => {}
        }
    }
}

/// Whether `rule` lets a member lead without the publish decision.
pub fn eligible_without_decision(rule: &LeadershipRule) -> bool {
    rule.eligible == Eligible::All
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: Option<&Value>) -> String {
        match value {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.clone(),
            _ => String::new(),
        }
    }

    /// The Lua script answers every Redis board of the fixture as the state
    /// machine does (live; set LEADERSHIP_REDIS_URL). ⇄ TypeScript
    /// `leadership-redis-live.test.ts`.
    #[tokio::test]
    async fn the_lua_script_answers_every_redis_board_as_the_state_machine_does() {
        let Ok(url) = std::env::var("LEADERSHIP_REDIS_URL") else { return };
        let lists = RedisLists::new(&url).unwrap();
        // Read here, not embedded: the published crate has no packages/ beside it.
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../packages/gatecast/test/fixtures/leadership.json");
        let fixture = gatecast_core::json::parse(&std::fs::read_to_string(path).unwrap()).unwrap();
        let Some(Value::Array(boards)) = fixture.as_object().unwrap().get("boards") else { panic!("no boards") };
        let Some(Value::Array(state_boards)) = fixture.as_object().unwrap().get("stateBoards") else { panic!("no stateBoards") };
        let redis_boards = boards.iter().filter(|b| matches!(b.as_object().unwrap().get("redis"), Some(Value::Bool(true))));
        let mut replayed = 0;
        for scenario in redis_boards.chain(state_boards.iter()) {
            let scenario = scenario.as_object().unwrap();
            replayed += 1;
            let name = text(scenario.get("name"));
            let keys = redis_keys(&format!("gctest-{}", gatecast_core::messaging::random_connection_id()), "doc.1");
            let Some(Value::Array(steps)) = scenario.get("steps") else { panic!("no steps") };
            for (n, step) in steps.iter().enumerate() {
                let step = step.as_object().unwrap();
                let now = match step.get("now") {
                    None => "0".to_string(),
                    now => text(now),
                };
                let op = text(step.get("op"));
                let mut args = vec![op.clone(), now, LEADERSHIP_KEY_TTL_MS.to_string()];
                match op.as_str() {
                    "join" => {
                        let m = step.get("member").unwrap().as_object().unwrap();
                        args.push(text(m.get("connectionId")));
                        args.push(text(m.get("principal")));
                        args.push(if matches!(m.get("eligible"), Some(Value::Bool(true))) { "1" } else { "0" }.into());
                        args.push(text(m.get("instance")));
                    }
                    "leave" => {
                        args.push(text(step.get("connectionId")));
                        args.push(text(step.get("holdUntil")));
                    }
                    "reap" => {
                        let Some(Value::Array(dead)) = step.get("dead") else { panic!("no dead") };
                        args.extend(dead.iter().map(|d| text(Some(d))));
                    }
                    "setState" => {
                        args[0] = "state".into();
                        for field in ["connectionId", "term", "covers", "data", "keepMs"] {
                            args.push(text(step.get(field)));
                        }
                    }
                    "getState" => args[0] = "getstate".into(),
                    _ => {}
                }
                let reply = lists.eval_text(LEADERSHIP_LUA, &keys, &args).await.unwrap();
                let leader_of = |l: Option<&Value>| {
                    l.map(|l| {
                        let l = l.as_object().unwrap();
                        (text(l.get("connectionId")), l.get("principal").map(|p| text(Some(p))))
                    })
                };
                if op == "getState" {
                    let got = TopicState::from_lua(&gatecast_core::json::parse(&reply).unwrap()).map(|s| (s.data, s.covers, s.term.to_string()));
                    let want = match step.get("state") {
                        Some(Value::Object(s)) => Some((text(s.get("data")), text(s.get("covers")), text(s.get("term")))),
                        _ => None,
                    };
                    assert_eq!(got, want, "{name}, step {n}");
                    continue;
                }
                if op == "setState" {
                    let got = StateAnswer::from_lua(&gatecast_core::json::parse(&reply).unwrap()).unwrap();
                    let want = step.get("answer").unwrap().as_object().unwrap();
                    assert_eq!(got.ok, matches!(want.get("ok"), Some(Value::Bool(true))), "{name}, step {n}");
                    assert_eq!(got.term.to_string(), text(want.get("term")), "{name}, step {n}");
                    assert_eq!(got.leader.map(|l| (l.connection_id, l.principal)), leader_of(want.get("leader")), "{name}, step {n}");
                    continue;
                }
                let got = Outcome::from_lua(&gatecast_core::json::parse(&reply).unwrap()).unwrap();
                let want = step.get("outcome").unwrap().as_object().unwrap();
                assert_eq!(got.changed, matches!(want.get("changed"), Some(Value::Bool(true))), "{name}, step {n}");
                assert_eq!(got.term.to_string(), text(want.get("term")), "{name}, step {n}");
                let leader = want.get("leader").map(|l| {
                    let l = l.as_object().unwrap();
                    (text(l.get("connectionId")), l.get("principal").map(|p| text(Some(p))))
                });
                assert_eq!(got.leader.map(|l| (l.connection_id, l.principal)), leader, "{name}, step {n}");
            }
        }
        assert!(replayed > state_boards.len(), "the state boards were replayed");
    }
}
