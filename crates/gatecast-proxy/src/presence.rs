//! Presence (docs/PRESENCE.md): who is subscribed to a topic, cluster-wide,
//! and the small data each has set. Every exact subscriber of a topic a rule
//! names is a member; it is sent the full list when it subscribes and the
//! changes after that. The rules are `gatecast_core::presence`.
//!
//! Each instance owns its own connections' membership and data. With the
//! transport active it tells the others its members of a topic when they
//! change (`presence` cluster messages, in parts small enough for any
//! transport) and all of them every interval; an instance not heard from for
//! the lease is dropped, and its members leave. Without one, memory. Nothing
//! is kept in Redis. ⇄ TypeScript `presence.ts`.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use gatecast_core::cluster::ClusterMessage;
use gatecast_core::json::{Map, Value};
use gatecast_core::leadership::{members_messages, merge_member_parts, TopicMembers, MEMBERS_MESSAGE_MAX_BYTES};
use gatecast_core::presence::{
    presence_change_frame, presence_changes, presence_data_error, presence_list_frame, presence_member_from_wire, presence_rule_for, sort_presence, PresenceMember,
    PresenceRule,
};

use crate::cluster::Cluster;
use crate::control::ControlPlane;

/// Where members are kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceMode {
    /// One instance.
    Memory,
    /// Shared by the transport.
    Transport,
}

struct Pending {
    round: u64,
    parts: u64,
    got: BTreeMap<u64, Map>,
}

struct RemoteView {
    heard: u64,
    topics: HashMap<String, Vec<PresenceMember>>,
}

#[derive(Default)]
struct State {
    /// This instance's members, per topic, by connection id.
    local: HashMap<String, HashMap<String, PresenceMember>>,
    remote: HashMap<String, RemoteView>,
    /// Each topic's members as this instance's members were last told.
    told: HashMap<String, Vec<PresenceMember>>,
    parts: HashMap<String, Pending>,
    round: u64,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn as_f64(value: Option<&Value>) -> Option<f64> {
    match value {
        Some(Value::Number(n)) => n.parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

/// Presence for one gateway. ⇄ TypeScript `Presence`.
pub struct Presence {
    rules: Vec<PresenceRule>,
    tag: String,
    mode: PresenceMode,
    plane: Weak<ControlPlane>,
    cluster: Option<Arc<Cluster>>,
    interval_ms: u64,
    lease_ms: u64,
    state: Mutex<State>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for Presence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Presence").field("mode", &self.mode).field("rules", &self.rules.len()).finish()
    }
}

impl Presence {
    /// Transport-only when the plane has a transport, else memory.
    pub fn new(plane: &Arc<ControlPlane>, rules: Vec<PresenceRule>, cluster: Arc<Cluster>) -> Arc<Self> {
        let mode = if plane.transport_name().is_some() { PresenceMode::Transport } else { PresenceMode::Memory };
        Arc::new(Presence {
            rules,
            tag: cluster.tag().to_string(),
            mode,
            plane: Arc::downgrade(plane),
            interval_ms: cluster.interval_ms(),
            lease_ms: cluster.lease_ms(),
            cluster: Some(cluster),
            state: Mutex::new(State::default()),
            tasks: Mutex::new(Vec::new()),
        })
    }

    pub fn mode(&self) -> PresenceMode {
        self.mode
    }

    pub fn rules(&self) -> &[PresenceRule] {
        &self.rules
    }

    pub fn rule_for(&self, topic: &str) -> Option<&PresenceRule> {
        presence_rule_for(&self.rules, topic)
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

    /// Listen to the cluster and send the full list every interval (transport).
    pub fn start(self: &Arc<Self>) {
        if self.mode != PresenceMode::Transport {
            return;
        }
        if let Some(cluster) = &self.cluster {
            let weak = Arc::downgrade(self);
            cluster.on_message(Arc::new(move |message: &ClusterMessage| {
                if let Some(presence) = weak.upgrade() {
                    presence.receive(message);
                }
            }));
        }
        let weak = Arc::downgrade(self);
        let interval = self.interval_ms;
        self.spawn(async move {
            let mut every = tokio::time::interval(Duration::from_millis(interval));
            every.tick().await;
            loop {
                every.tick().await;
                let Some(presence) = weak.upgrade() else { return };
                presence.sweep();
            }
        });
    }

    /// Stop; the others are told at once that this instance's members left.
    pub async fn stop(self: &Arc<Self>) {
        for task in self.tasks.lock().unwrap_or_else(|e| e.into_inner()).drain(..) {
            task.abort();
        }
        let topics: Vec<String> = {
            let mut state = self.lock();
            let topics = state.local.keys().cloned().collect();
            state.local.clear();
            topics
        };
        if let (Some(cluster), PresenceMode::Transport) = (self.cluster.clone(), self.mode) {
            for message in self.messages(&topics, false) {
                cluster.send(message).await;
            }
        }
    }

    fn members_in(state: &State, topic: &str) -> Vec<PresenceMember> {
        let mut all: Vec<PresenceMember> = state.local.get(topic).map(|m| m.values().cloned().collect()).unwrap_or_default();
        for view in state.remote.values() {
            if let Some(members) = view.topics.get(topic) {
                for member in members {
                    if !all.iter().any(|m| m.connection_id == member.connection_id) {
                        all.push(member.clone());
                    }
                }
            }
        }
        sort_presence(&mut all);
        all
    }

    /// `topic`'s members, cluster-wide, in order. ⇄ TypeScript `members`.
    pub fn members(&self, topic: &str) -> Vec<PresenceMember> {
        Self::members_in(&self.lock(), topic)
    }

    /// A connection subscribed to exactly `topic`: it joins, is sent the list, and the others are told.
    pub fn join(&self, id: &str, principal: Option<String>, topic: &str) {
        let list = {
            let mut state = self.lock();
            let members = state.local.entry(topic.to_string()).or_default();
            if members.contains_key(id) {
                Some(presence_list_frame(topic, &Self::members_in(&state, topic)))
            } else {
                members.insert(id.to_string(), PresenceMember { connection_id: id.to_string(), principal, since: now_ms() as f64, data: None });
                None
            }
        };
        if let Some(list) = list {
            self.push(&[id.to_string()], &list);
            return;
        }
        self.changed(topic, Some(id));
        let list = presence_list_frame(topic, self.lock().told.get(topic).map(Vec::as_slice).unwrap_or(&[]));
        self.push(&[id.to_string()], &list);
        self.broadcast(&[topic.to_string()], false);
    }

    /// A connection stopped reading `topic` (unsubscribed, revoked, gone).
    pub fn leave(&self, id: &str, topic: &str) {
        {
            let mut state = self.lock();
            let Some(members) = state.local.get_mut(topic) else { return };
            if members.remove(id).is_none() {
                return;
            }
            if members.is_empty() {
                state.local.remove(topic);
            }
        }
        self.changed(topic, None);
        self.broadcast(&[topic.to_string()], false);
    }

    pub fn disconnected(&self, id: &str) {
        let topics: Vec<String> = self.lock().local.iter().filter(|(_, m)| m.contains_key(id)).map(|(t, _)| t.clone()).collect();
        for topic in topics {
            self.leave(id, &topic);
        }
    }

    pub fn revoked(&self, id: &str, patterns: &[String]) {
        for topic in patterns {
            self.leave(id, topic);
        }
    }

    /// A member sets its data (`null` clears it). The caller has decided
    /// whether it may (the rule's `data`); this checks membership and size.
    pub fn set(&self, id: &str, topic: &str, data: Option<&Value>) -> Result<(), &'static str> {
        let Some(rule) = self.rule_for(topic) else { return Err("not_member") };
        {
            let mut state = self.lock();
            let Some(member) = state.local.get_mut(topic).and_then(|m| m.get_mut(id)) else { return Err("not_member") };
            if let Some(error) = presence_data_error(data, rule.max_data_bytes) {
                return Err(error);
            }
            member.data = data.filter(|d| !matches!(d, Value::Null)).cloned();
        }
        self.changed(topic, None);
        self.broadcast(&[topic.to_string()], false);
        Ok(())
    }

    fn push(&self, ids: &[String], frame: &str) {
        if let Some(plane) = self.plane.upgrade() {
            plane.push_to_connections(ids, frame);
        }
    }

    /// Work out `topic`'s members again and tell this instance's members what
    /// changed — except `joiner`, which is sent the full list instead.
    fn changed(&self, topic: &str, joiner: Option<&str>) {
        let (frame, recipients) = {
            let mut state = self.lock();
            let now = Self::members_in(&state, topic);
            let frame = presence_change_frame(topic, &presence_changes(state.told.get(topic).map(Vec::as_slice).unwrap_or(&[]), &now));
            if now.is_empty() {
                state.told.remove(topic);
            } else {
                state.told.insert(topic.to_string(), now);
            }
            let recipients: Vec<String> = state.local.get(topic).map(|m| m.keys().filter(|id| Some(id.as_str()) != joiner).cloned().collect()).unwrap_or_default();
            (frame, recipients)
        };
        if let Some(frame) = frame {
            gatecast_core::dp_debug!("[presence] topic={topic} changed");
            self.push(&recipients, &frame);
        }
    }

    /// This instance's members of `topics` as `presence` cluster messages.
    fn messages(&self, topics: &[String], full: bool) -> Vec<Map> {
        let (out, round) = {
            let mut state = self.lock();
            let out: Vec<TopicMembers> = topics
                .iter()
                .map(|topic| {
                    let mut members: Vec<PresenceMember> = state.local.get(topic).map(|m| m.values().cloned().collect()).unwrap_or_default();
                    sort_presence(&mut members);
                    (topic.clone(), members.iter().map(PresenceMember::to_value).collect(), 0)
                })
                .collect();
            state.round += 1;
            (out, state.round)
        };
        members_messages(&self.tag, full, &out, round, MEMBERS_MESSAGE_MAX_BYTES)
            .into_iter()
            .map(|mut message| {
                message.insert("op".into(), Value::String("presence".into()));
                message
            })
            .collect()
    }

    /// Tell the others this instance's members of `topics` (`full`: of every topic it has).
    fn broadcast(&self, topics: &[String], full: bool) {
        if self.mode != PresenceMode::Transport {
            return;
        }
        let Some(cluster) = self.cluster.clone() else { return };
        let messages = self.messages(topics, full);
        self.spawn(async move {
            for message in messages {
                cluster.send(message).await;
            }
        });
    }

    fn receive(&self, message: &ClusterMessage) {
        if message.op != "presence" || message.from == self.tag {
            return;
        }
        let Some(Value::Object(topics)) = message.fields.get("topics") else { return };
        let full = matches!(message.fields.get("full"), Some(Value::Bool(true)));
        let affected: Vec<String> = {
            let mut state = self.lock();
            state.remote.entry(message.from.clone()).or_insert_with(|| RemoteView { heard: 0, topics: HashMap::new() }).heard = now_ms();
            let merged;
            let topics = match message.fields.get("parts") {
                None => topics,
                Some(parts) => {
                    let (Some(round), Some(part), Some(parts)) = (as_f64(message.fields.get("round")), as_f64(message.fields.get("part")), as_f64(Some(parts))) else {
                        return;
                    };
                    if part.fract() != 0.0 || parts.fract() != 0.0 || part < 0.0 || part >= parts || parts > 10_000.0 {
                        return;
                    }
                    let (round, part, parts) = (round as u64, part as u64, parts as u64);
                    let pending = state.parts.entry(message.from.clone()).or_insert_with(|| Pending { round, parts, got: BTreeMap::new() });
                    if pending.round != round || pending.parts != parts {
                        *pending = Pending { round, parts, got: BTreeMap::new() };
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
            let rules = &self.rules;
            let view = state.remote.get_mut(&message.from).expect("a view");
            let mut affected: Vec<String> = if full { view.topics.keys().cloned().collect() } else { Vec::new() };
            if full {
                view.topics.clear();
            }
            for (topic, value) in topics {
                let Value::Object(entry) = value else { continue };
                let Some(Value::Array(list)) = entry.get("members") else { continue };
                if presence_rule_for(rules, topic).is_none() {
                    continue;
                }
                let members: Vec<PresenceMember> = list.iter().filter_map(presence_member_from_wire).collect();
                if members.is_empty() {
                    view.topics.remove(topic);
                } else {
                    view.topics.insert(topic.clone(), members);
                }
                if !affected.contains(topic) {
                    affected.push(topic.clone());
                }
            }
            affected
        };
        for topic in affected {
            self.changed(&topic, None);
        }
    }

    /// Every interval: instances unheard for the lease are gone; this one's full list goes out.
    fn sweep(&self) {
        let now = now_ms();
        let gone: Vec<String> = {
            let mut state = self.lock();
            let stale: Vec<String> = state.remote.iter().filter(|(_, v)| now.saturating_sub(v.heard) >= self.lease_ms).map(|(t, _)| t.clone()).collect();
            let mut topics = Vec::new();
            for tag in stale {
                state.parts.remove(&tag);
                if let Some(view) = state.remote.remove(&tag) {
                    topics.extend(view.topics.into_keys());
                }
            }
            topics
        };
        for topic in gone {
            self.changed(&topic, None);
        }
        let topics: Vec<String> = self.lock().local.keys().cloned().collect();
        self.broadcast(&topics, true);
    }
}
