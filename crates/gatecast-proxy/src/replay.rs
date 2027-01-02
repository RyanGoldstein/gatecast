//! Replay: recorded messages per topic, so a client that reconnects receives
//! what it missed — or is told it missed too much (docs/REPLAY.md).
//! TypeScript's `replay.ts`: the same policy, ids, store keys and entry format,
//! so a mixed fleet shares one Redis store.
//!
//! Memory always; Redis too when the app configures one — written in order by
//! one background writer, read first, every step bounded at one second. Any
//! Redis failure falls back to memory, and a resume memory cannot answer
//! exactly is a gap, never an incomplete replay.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use gatecast_core::json::{Map, Value};
use gatecast_core::replay::{is_ephemeral, limits_for, replay_rules, ReplayLimits, ReplayRule, MAX_PATTERN_TOPICS, PATTERN_CLOCK_MARGIN_MS};
use gatecast_core::route::Route;

use crate::pubsub::redis::RedisLists;

/// How long Redis is left alone after a failure before it is tried again.
const REDIS_RETRY: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct Entry {
    id: String,
    at: u64,
    frame: String,
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn base36(mut n: u64) -> String {
    const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if n == 0 {
        return "0".into();
    }
    let mut out = Vec::new();
    while n > 0 {
        out.push(DIGITS[(n % 36) as usize]);
        n /= 36;
    }
    out.reverse();
    String::from_utf8(out).expect("ascii")
}

/// The store entry, as TypeScript writes it: `{"id","at","frame"}`, in that order.
fn entry_json(entry: &Entry) -> String {
    let mut map = Map::new();
    map.insert("id".into(), Value::String(entry.id.clone()));
    map.insert("at".into(), Value::Number(entry.at.to_string()));
    map.insert("frame".into(), Value::String(entry.frame.clone()));
    Value::Object(map).to_string()
}

fn entry_from(raw: &str) -> Option<Entry> {
    let value = gatecast_core::json::parse(raw)?;
    let object = value.as_object()?;
    match (object.get("id"), object.get("at"), object.get("frame")) {
        (Some(Value::String(id)), Some(Value::Number(at)), Some(Value::String(frame))) => {
            Some(Entry { id: id.clone(), at: at.parse::<f64>().ok()? as u64, frame: frame.clone() })
        }
        _ => None,
    }
}

struct Redis {
    lists: Arc<RedisLists>,
    key_base: String,
    down_until: Mutex<Option<Instant>>,
    writer: OnceLock<tokio::sync::mpsc::UnboundedSender<(String, String, ReplayLimits)>>,
}

impl Redis {
    fn up(&self) -> bool {
        self.down_until.lock().map(|d| d.is_none_or(|until| Instant::now() >= until)).unwrap_or(false)
    }

    fn down(&self) {
        if let Ok(mut d) = self.down_until.lock() {
            *d = Some(Instant::now() + REDIS_RETRY);
        }
    }

    fn key(&self, topic: &str) -> String {
        format!("{}:replay:{topic}", self.key_base)
    }
}

/// Who waits on each of this instance's `replay.request`s.
type Waiters = HashMap<String, tokio::sync::oneshot::Sender<Vec<String>>>;

/// One topic's recorded entries, oldest first, and their ids.
type Recorded = (VecDeque<Entry>, HashSet<String>);

/// The gateway's replay: its policy and its store.
pub struct Replay {
    rules: Vec<ReplayRule>,
    resuming: HashSet<String>,
    tag: String,
    seq: AtomicU32,
    memory: Mutex<HashMap<String, Recorded>>,
    redis: Option<Arc<Redis>>,
    /// Since when memory has seen every message recorded anywhere: this
    /// store's start (TypeScript's `startedAt`), or the last time messages from another instance may
    /// have been missed ([`note_hole`](Self::note_hole)).
    whole_from: AtomicU64,
    /// This instance's `replay.request`s (docs/REPLAY.md, across instances),
    /// and who waits on each.
    asks: Mutex<(gatecast_core::peer::ReplayAskBook, Waiters)>,
    /// Per topic, the time of the newest message trimmed by count — a pattern
    /// resume of a new topic from before it is a gap.
    dropped_at: Mutex<HashMap<String, u64>>,
    /// When this store started: `whole_from` later than it means a hole was
    /// noted. TypeScript's `startedAt`.
    started_at: u64,
    /// Topics memory has trimmed a message of (by count or by age): a joiner
    /// of a state with an empty `covers` is then a gap. TypeScript's `trimmedTopics`.
    trimmed: Mutex<HashSet<String>>,
}

impl std::fmt::Debug for Replay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Replay").field("rules", &self.rules.len()).field("redis", &self.redis.is_some()).finish()
    }
}

impl Replay {
    /// From the routes, in the router's precedence: their `replay` settings as
    /// one policy. `None` when no route turns replay on. `redis`: the app's
    /// Redis URL and key prefix, when it has one.
    pub fn from_routes(routes: &[Route], instance_id: &str, redis: Option<(&str, Option<&str>)>) -> Option<Arc<Replay>> {
        let mut rules = Vec::new();
        let mut resuming = HashSet::new();
        for route in routes {
            let route_rules = replay_rules(route.replay.as_ref());
            if !route_rules.is_empty() {
                resuming.insert(route.name.clone());
            }
            rules.extend(route_rules);
        }
        if rules.is_empty() {
            return None;
        }
        let started_at = now_ms();
        let tag: String = instance_id.chars().filter(|c| c.is_ascii_alphanumeric()).take(6).collect::<String>().to_ascii_lowercase();
        let redis = redis.and_then(|(url, prefix)| {
            RedisLists::new(url).ok().map(|lists| {
                Arc::new(Redis {
                    lists: Arc::new(lists),
                    key_base: gatecast_core::broadcast::redis_key_base(prefix),
                    down_until: Mutex::new(None),
                    writer: OnceLock::new(),
                })
            })
        });
        Some(Arc::new(Replay {
            rules,
            resuming,
            tag: if tag.is_empty() { "gc".into() } else { tag },
            seq: AtomicU32::new(0),
            memory: Mutex::new(HashMap::new()),
            redis,
            whole_from: AtomicU64::new(started_at),
            asks: Mutex::new((gatecast_core::peer::ReplayAskBook::default(), HashMap::new())),
            dropped_at: Mutex::new(HashMap::new()),
            started_at,
            trimmed: Mutex::new(HashSet::new()),
        }))
    }

    /// Connect to Redis now (start-up), so the first messages' writes do not
    /// wait for a connection — the window in which another instance's resume
    /// can miss them is one write, not a connect. Needs a Tokio runtime; a
    /// no-op without Redis or outside one.
    pub fn warm(&self) {
        let (Some(redis), Ok(runtime)) = (self.redis.as_ref(), tokio::runtime::Handle::try_current()) else { return };
        let redis = Arc::clone(redis);
        runtime.spawn(async move {
            if redis.lists.ping().await.is_err() {
                redis.down();
            }
        });
    }

    /// How many messages replay keeps for `topic`, or `None` when it does not record it.
    pub fn max_messages(&self, topic: &str) -> Option<usize> {
        limits_for(&self.rules, topic).map(|l| l.max_messages)
    }

    /// Memory may have missed messages recorded elsewhere from now on back —
    /// a peer connection lost without `bye`, or a peer's queue overflowed —
    /// so it answers no resume from before now. ⇄ TypeScript `noteHole`.
    pub fn note_hole(&self) {
        self.whole_from.store(now_ms(), Ordering::Relaxed);
    }

    /// Since when memory has seen every message (ms since the epoch).
    pub fn whole_from(&self) -> u64 {
        self.whole_from.load(Ordering::Relaxed)
    }

    /// Whether the app's Redis backs this store (then no instance asks the others).
    pub fn has_redis(&self) -> bool {
        self.redis.is_some()
    }

    /// May connections on this route resume?
    pub fn resumes(&self, route: &str) -> bool {
        self.resuming.contains(route)
    }

    /// A fresh id: time, a sequence, this instance. Opaque to clients.
    fn next_id(&self) -> String {
        let seq = (self.seq.fetch_add(1, Ordering::Relaxed) + 1) % 1_679_616;
        format!("{}-{}-{}", base36(now_ms()), base36(u64::from(seq)), self.tag)
    }

    /// Record `message` (already carrying its `topic`) when the policy says so:
    /// returns it with an `id` appended — or as it was. A message that already
    /// has a string id keeps it (it came from another instance) and goes to
    /// memory only: the instance that gave the id wrote it to Redis.
    pub fn record(&self, topic: &str, mut message: Map) -> Map {
        // Ephemeral: delivered, never recorded — and so without an id (⇄ TypeScript `recordForReplay`).
        if is_ephemeral(&message) {
            message.shift_remove("id");
            return message;
        }
        let Some(limits) = limits_for(&self.rules, topic) else { return message };
        let fresh = !matches!(message.get("id"), Some(Value::String(_)));
        if fresh {
            message.insert("id".into(), Value::String(self.next_id()));
        }
        let Some(Value::String(id)) = message.get("id").cloned() else { return message };
        let frame = Value::Object(message.clone()).to_string();
        let at = now_ms();
        {
            let mut memory = self.memory.lock().expect("replay lock");
            let (list, seen) = memory.entry(topic.to_string()).or_default();
            if !seen.insert(id.clone()) {
                return message;
            }
            list.push_back(Entry { id: id.clone(), at, frame: frame.clone() });
            self.noting(topic, trim(list, seen, limits, at), None);
        }
        if let Some(redis) = self.redis.as_ref().filter(|_| fresh) {
            if redis.up() {
                let writer = redis.writer.get_or_init(|| spawn_writer(Arc::clone(redis)));
                let _ = writer.send((redis.key(topic), entry_json(&Entry { id, at, frame }), limits));
            }
        }
        message
    }

    /// The recorded frames after `since`, oldest first — `None` when that
    /// cannot be answered exactly (a gap). `directed`: the transport delivers
    /// to this instance only while its own clients subscribe, so memory may
    /// hold `since` and still miss what came after — only Redis answers.
    /// ⇄ TypeScript `ReplayStore.since`.
    pub async fn since(&self, topic: &str, since: &str, directed: bool) -> Option<Vec<String>> {
        let limits = limits_for(&self.rules, topic)?;
        let now = now_ms();
        let after = |entries: &mut dyn Iterator<Item = &Entry>| -> Option<Vec<String>> {
            let list: Vec<&Entry> = entries.collect();
            let at = list.iter().position(|entry| entry.id == since)?;
            Some(list[at + 1..].iter().filter(|e| now.saturating_sub(e.at) <= limits.max_age_ms).map(|e| e.frame.clone()).collect())
        };
        if let Some(redis) = self.redis.as_ref().filter(|r| r.up()) {
            match redis.lists.range(&redis.key(topic)).await {
                Ok(raw) => {
                    let entries: Vec<Entry> = raw.iter().filter_map(|r| entry_from(r)).collect();
                    if let Some(frames) = after(&mut entries.iter()) {
                        return Some(frames);
                    }
                }
                Err(_) => redis.down(),
            }
        }
        if directed {
            return None;
        }
        self.memory_since(topic, since)
    }

    /// [`since`](Self::since) from memory alone: only when memory holds
    /// `since` and has missed nothing since it was recorded (`whole_from`).
    /// What a holder answers another instance's `replay.request` with.
    pub fn memory_since(&self, topic: &str, since: &str) -> Option<Vec<String>> {
        let limits = limits_for(&self.rules, topic)?;
        let now = now_ms();
        let whole_from = self.whole_from();
        let mut memory = self.memory.lock().expect("replay lock");
        let (list, seen) = memory.get_mut(topic)?;
        self.noting(topic, trim(list, seen, limits, now), None);
        let at = list.iter().position(|entry| entry.id == since)?;
        if list[at].at < whole_from {
            return None;
        }
        Some(list.iter().skip(at + 1).filter(|e| now.saturating_sub(e.at) <= limits.max_age_ms).map(|e| e.frame.clone()).collect())
    }

    // ── Across instances, without Redis (docs/REPLAY.md) ─────────────────

    /// Ask the other instances for what followed `since` on `topic`: one
    /// `replay.request` on the cluster, answered to `reply_url` by an instance
    /// whose memory holds it. The frames, or `None` (a gap) after
    /// [`REPLAY_REQUEST_WAIT_MS`](gatecast_core::peer::REPLAY_REQUEST_WAIT_MS).
    pub(crate) async fn ask_others(&self, cluster: &crate::cluster::Cluster, topic: &str, since: &str, reply_url: &str) -> Option<Vec<String>> {
        let id = gatecast_core::by_reference::new_ref_id();
        let (tx, rx) = tokio::sync::oneshot::channel();
        {
            let mut asks = self.asks.lock().expect("replay lock");
            let now = now_ms();
            asks.0.ask(&id, topic, since, now);
            let book = &asks.0;
            let waiting: HashSet<String> = asks.1.keys().filter(|id| book.waiting(id, now)).cloned().collect();
            asks.1.retain(|id, _| waiting.contains(id));
            asks.1.insert(id.clone(), tx);
        }
        crate::telemetry::record_replay_remote_request();
        gatecast_core::dp_debug!("[replay] topic={topic} replay.request {id}");
        cluster.send(gatecast_core::peer::replay_request_message(cluster.tag(), topic, since, &id, reply_url)).await;
        let wait = Duration::from_millis(gatecast_core::peer::REPLAY_REQUEST_WAIT_MS);
        match tokio::time::timeout(wait, rx).await {
            Ok(Ok(frames)) => Some(frames),
            _ => {
                let mut asks = self.asks.lock().expect("replay lock");
                asks.0.timeout(&id);
                asks.1.remove(&id);
                drop(asks);
                gatecast_core::dp_debug!("[replay] topic={topic} replay.request {id}: no answer");
                crate::telemetry::record_replay_remote_gap();
                None
            }
        }
    }

    /// Whether `request_id` is one of this instance's, still waited on.
    pub fn answer_waiting(&self, request_id: &str) -> bool {
        self.asks.lock().expect("replay lock").0.waiting(request_id, now_ms())
    }

    /// An answer to this instance's `replay.request`: accepted once, in time.
    /// False: unknown, already answered or too late.
    pub fn accept_answer(&self, request_id: &str, frames: Vec<String>) -> bool {
        let waiter = {
            let mut asks = self.asks.lock().expect("replay lock");
            if asks.0.answer(request_id, now_ms()).is_none() {
                asks.1.remove(request_id);
                return false;
            }
            asks.1.remove(request_id)
        };
        crate::telemetry::record_replay_remote_answer("received");
        gatecast_core::dp_debug!("[replay] replay.request {request_id}: {} frames", frames.len());
        if let Some(waiter) = waiter {
            let _ = waiter.send(frames);
        }
        true
    }

    /// Resume a pattern subscription (docs/REPLAY.md): each topic the client
    /// names from its id, as [`since`](Self::since); and every other matching
    /// topic from the subscription's `at` (less the clock margin), from memory.
    /// `None` — a gap — when any part cannot be answered exactly: a known id
    /// gone, a topic that does not match, too many topics, a `directed`
    /// transport, or memory younger than `at`. ⇄ TypeScript `replayPatternSince`.
    pub async fn pattern_since(&self, pattern: &str, topics: &[(String, String)], at: u64, directed: bool) -> Option<Vec<String>> {
        if topics.len() > MAX_PATTERN_TOPICS {
            return None;
        }
        let mut frames = Vec::new();
        for (topic, id) in topics {
            if limits_for(&self.rules, topic).is_none() || !gatecast_core::glob::topic_match(pattern, topic) {
                return None;
            }
            frames.extend(self.since(topic, id, directed).await?);
        }
        let known: HashSet<&str> = topics.iter().map(|(topic, _)| topic.as_str()).collect();
        frames.extend(self.new_topics_since(pattern, &known, at.saturating_sub(PATTERN_CLOCK_MARGIN_MS), directed)?);
        Some(frames)
    }

    /// Note what a trim of `topic` dropped: the count-trim time (in
    /// `dropped_at`, or the map given when the caller holds its lock) and that
    /// the topic was trimmed at all.
    fn noting(&self, topic: &str, trimmed: Trimmed, dropped_at: Option<&mut HashMap<String, u64>>) {
        if let Some(dropped) = trimmed.by_count {
            match dropped_at {
                Some(map) => {
                    map.insert(topic.to_string(), dropped);
                }
                None => {
                    self.dropped_at.lock().expect("replay lock").insert(topic.to_string(), dropped);
                }
            }
        }
        if trimmed.any {
            self.trimmed.lock().expect("replay lock").insert(topic.to_string());
        }
    }

    /// Every frame still held for `topic`, oldest first — for a joiner of a
    /// state whose `covers` is empty; `None` (a gap) when an older message was
    /// trimmed. Redis first: there, a list at `max_messages` may have been
    /// trimmed, and so may one this instance's memory trimmed. Memory answers
    /// only when it can vouch for the whole topic: not through a directed
    /// transport, and not after a hole was noted. ⇄ TypeScript `ReplayStore.held`.
    pub async fn held(&self, topic: &str, directed: bool) -> Option<Vec<String>> {
        use gatecast_core::replay::replay_after_covers;
        let limits = limits_for(&self.rules, topic)?;
        let now = now_ms();
        if let Some(redis) = self.redis.as_ref().filter(|r| r.up()) {
            match redis.lists.range(&redis.key(topic)).await {
                Ok(raw) => {
                    let entries: Vec<Entry> = raw.iter().filter_map(|r| entry_from(r)).collect();
                    let trimmed = entries.len() >= limits.max_messages || self.trimmed.lock().expect("replay lock").contains(topic);
                    return replay_after_covers(&held_entries(&entries), "", trimmed, now, limits.max_age_ms);
                }
                Err(_) => redis.down(),
            }
        }
        if directed {
            return None;
        }
        let hole = self.whole_from() > self.started_at;
        let mut memory = self.memory.lock().expect("replay lock");
        let entries: Vec<Entry> = match memory.get_mut(topic) {
            Some((list, seen)) => {
                self.noting(topic, trim(list, seen, limits, now), None);
                list.iter().cloned().collect()
            }
            None => Vec::new(),
        };
        drop(memory);
        let trimmed = hole || self.trimmed.lock().expect("replay lock").contains(topic);
        replay_after_covers(&held_entries(&entries), "", trimmed, now, limits.max_age_ms)
    }

    /// The recorded frames after a topic state's `covers`: as
    /// [`since`](Self::since), except that an empty `covers` (the state was
    /// set before any message) is answered with everything still held
    /// ([`held`](Self::held)). ⇄ TypeScript `replayAfterCoversOf`.
    pub async fn after_covers(&self, topic: &str, covers: &str, directed: bool) -> Option<Vec<String>> {
        if covers.is_empty() {
            return self.held(topic, directed).await;
        }
        self.since(topic, covers, directed).await
    }

    /// The frames of topics matching `pattern` and not in `known`, recorded at
    /// or after `cutoff`, oldest first per topic; `None` when memory cannot
    /// vouch for that. ⇄ TypeScript `newTopicsSince`.
    fn new_topics_since(&self, pattern: &str, known: &HashSet<&str>, cutoff: u64, directed: bool) -> Option<Vec<String>> {
        let now = now_ms();
        if directed || cutoff < self.whole_from() {
            return None;
        }
        // Aged out under the shortest retention: a topic may be gone from memory entirely.
        let shortest = self.rules.iter().filter_map(|rule| rule.limits.map(|l| l.max_age_ms)).min()?;
        if now.saturating_sub(cutoff) > shortest {
            return None;
        }
        let mut frames = Vec::new();
        let mut memory = self.memory.lock().expect("replay lock");
        let mut dropped_at = self.dropped_at.lock().expect("replay lock");
        for (topic, (list, seen)) in memory.iter_mut() {
            if known.contains(topic.as_str()) || !gatecast_core::glob::topic_match(pattern, topic) {
                continue;
            }
            let Some(limits) = limits_for(&self.rules, topic) else { continue };
            self.noting(topic, trim(list, seen, limits, now), Some(&mut *dropped_at));
            if dropped_at.get(topic).is_some_and(|dropped| *dropped >= cutoff) {
                return None;
            }
            frames.extend(list.iter().filter(|entry| entry.at >= cutoff).map(|entry| entry.frame.clone()));
        }
        Some(frames)
    }
}

/// `entries` as the rules read them.
fn held_entries(entries: &[Entry]) -> Vec<gatecast_core::replay::HeldEntry<'_>> {
    entries.iter().map(|e| gatecast_core::replay::HeldEntry { id: &e.id, at: e.at, frame: &e.frame }).collect()
}

/// What [`trim`] dropped.
struct Trimmed {
    /// The time of the newest entry trimmed by count, if any (TypeScript's `droppedAt`).
    by_count: Option<u64>,
    /// Whether any entry was trimmed, by count or by age.
    any: bool,
}

/// Trim by count, then by age.
fn trim(list: &mut VecDeque<Entry>, seen: &mut HashSet<String>, limits: ReplayLimits, now: u64) -> Trimmed {
    let mut trimmed = Trimmed { by_count: None, any: false };
    while list.len() > limits.max_messages {
        if let Some(gone) = list.pop_front() {
            trimmed.by_count = Some(gone.at);
            trimmed.any = true;
            seen.remove(&gone.id);
        }
    }
    while list.front().is_some_and(|e| now.saturating_sub(e.at) > limits.max_age_ms) {
        if let Some(gone) = list.pop_front() {
            trimmed.any = true;
            seen.remove(&gone.id);
        }
    }
    trimmed
}

/// One writer per store, so Redis holds the messages in the order they were published.
fn spawn_writer(redis: Arc<Redis>) -> tokio::sync::mpsc::UnboundedSender<(String, String, ReplayLimits)> {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(String, String, ReplayLimits)>();
    tokio::spawn(async move {
        while let Some((key, value, limits)) = rx.recv().await {
            if !redis.up() {
                continue;
            }
            if redis.lists.push(&key, &value, limits.max_messages, limits.max_age_ms).await.is_err() {
                redis.down();
            }
        }
    });
    tx
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    fn replay() -> Arc<Replay> {
        let mut route = Route::new("all", gatecast_core::route::ShouldHandle::path("/"));
        route.replay = gatecast_core::json::parse(r#"{"maxMessages":10}"#);
        Replay::from_routes(&[route], "test", None).unwrap()
    }

    fn record(replay: &Replay, topic: &str, n: u64) -> String {
        let message = gatecast_core::json::parse(&format!(r#"{{"topic":"{topic}","n":{n}}}"#)).unwrap().as_object().unwrap().clone();
        match replay.record(topic, message).get("id") {
            Some(Value::String(id)) => id.clone(),
            _ => panic!("not recorded"),
        }
    }

    #[tokio::test]
    async fn memory_answers_only_from_an_entry_recorded_since_it_was_last_WHOLE() {
        let replay = replay();
        // A store whole for long enough that a pattern resume may reach back.
        replay.whole_from.store(0, Ordering::Relaxed);
        let first = record(&replay, "room.a", 1);
        record(&replay, "room.a", 2);
        assert_eq!(replay.since("room.a", &first, false).await.map(|f| f.len()), Some(1));
        assert_eq!(replay.memory_since("room.a", &first).map(|f| f.len()), Some(1));
        let at = now_ms();
        assert!(replay.pattern_since("room.*", &[], at, false).await.is_some());

        // Messages from elsewhere may have been missed: nothing from before is vouched for.
        std::thread::sleep(Duration::from_millis(3));
        replay.note_hole();
        assert!(replay.since("room.a", &first, false).await.is_none());
        assert!(replay.memory_since("room.a", &first).is_none());
        assert!(replay.pattern_since("room.*", &[], at, false).await.is_none(), "new topics from before the hole");

        // Recorded after it: answered again.
        let third = record(&replay, "room.a", 3);
        record(&replay, "room.a", 4);
        assert_eq!(replay.memory_since("room.a", &third).map(|f| f.len()), Some(1));
        assert!(!replay.has_redis());
    }
}
