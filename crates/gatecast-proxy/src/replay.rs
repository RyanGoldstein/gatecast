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
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use gatecast_core::json::{Map, Value};
use gatecast_core::replay::{limits_for, replay_rules, ReplayLimits, ReplayRule};
use gatecast_core::route::Route;

use crate::pubsub::redis::RedisLists;

/// How long Redis is left alone after a failure before it is tried again.
const REDIS_RETRY: Duration = Duration::from_secs(30);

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
            trim(list, seen, limits, at);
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
    /// cannot be answered exactly (a gap).
    pub async fn since(&self, topic: &str, since: &str) -> Option<Vec<String>> {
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
        let mut memory = self.memory.lock().expect("replay lock");
        let (list, seen) = memory.get_mut(topic)?;
        trim(list, seen, limits, now);
        after(&mut list.iter())
    }
}

fn trim(list: &mut VecDeque<Entry>, seen: &mut HashSet<String>, limits: ReplayLimits, now: u64) {
    while list.len() > limits.max_messages {
        if let Some(gone) = list.pop_front() {
            seen.remove(&gone.id);
        }
    }
    while list.front().is_some_and(|e| now.saturating_sub(e.at) > limits.max_age_ms) {
        if let Some(gone) = list.pop_front() {
            seen.remove(&gone.id);
        }
    }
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
