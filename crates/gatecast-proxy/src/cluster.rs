//! The cluster (docs/CLUSTER.md): instances announcing themselves over the
//! pub-sub transport (or finding each other by gossip, docs/GOSSIP.md), a
//! registry of where each is reached, and forwarding a pod-addressed control
//! URL to the instance it names.
//!
//! The rules are `gatecast_core::cluster`'s; this runs them. ⇄ TypeScript
//! `cluster.ts`.

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use gatecast_core::cluster::{decode_cluster, hello_message, instance_tag, ClusterMessage, ClusterRegistry, CLUSTER_TOPIC, HELLO_INTERVAL_MS, HOP_HEADER, LEASE_MS};
use http::{Request, Response, StatusCode};
use http_body_util::BodyExt;
use gatecast_core::json::{Map, Value};

use crate::control::ControlPlane;
use crate::pubsub::redis::RedisLists;
use crate::{ProxyBody, UpstreamBody};

/// How long Redis is left alone after a failure.
const REDIS_RETRY: Duration = Duration::from_secs(30);

/// The Redis key an instance's lease is kept at. ⇄ TypeScript `leaseKey`.
pub fn lease_key(key_base: &str, tag: &str) -> String {
    format!("{key_base}:inst:{tag}")
}

/// A handler for cluster messages other than `hello` (later steps add them).
pub type ClusterListener = Arc<dyn Fn(&ClusterMessage) + Send + Sync>;

struct Lease {
    lists: RedisLists,
    key_base: String,
    down_until: Mutex<Option<std::time::Instant>>,
}

impl Lease {
    fn up(&self) -> bool {
        let mut down = self.down_until.lock().unwrap_or_else(|e| e.into_inner());
        match *down {
            Some(until) if std::time::Instant::now() < until => false,
            Some(_) => {
                *down = None;
                true
            }
            None => true,
        }
    }

    fn down(&self) {
        *self.down_until.lock().unwrap_or_else(|e| e.into_inner()) = Some(std::time::Instant::now() + REDIS_RETRY);
    }
}

/// This instance's place in the cluster. ⇄ TypeScript `Cluster`.
pub struct Cluster {
    tag: String,
    instance_id: String,
    connection_id: String,
    base: Option<String>,
    registry: Arc<Mutex<ClusterRegistry>>,
    lease: Option<Lease>,
    /// Gossip (docs/GOSSIP.md), when configured.
    gossip: std::sync::OnceLock<Arc<crate::gossip::Gossip>>,
    plane: Weak<ControlPlane>,
    listeners: Mutex<Vec<ClusterListener>>,
    client: std::sync::OnceLock<crate::HttpClient>,
    timer: Mutex<Option<tokio::task::JoinHandle<()>>>,
    interval_ms: std::sync::atomic::AtomicU64,
    lease_ms: std::sync::atomic::AtomicU64,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster").field("tag", &self.tag).field("base", &self.base).finish()
    }
}

impl Cluster {
    /// `base`: where other instances reach this one (`callback_base_url`,
    /// with the callback surface's port). `redis`: the app's Redis, for leases.
    pub(crate) fn new(plane: Weak<ControlPlane>, instance_id: &str, base: Option<&str>, redis: Option<(&str, Option<&str>)>) -> Self {
        let tag = instance_tag(instance_id);
        let base = base.map(|b| b.trim_end_matches('/').to_string());
        let lease = redis.and_then(|(url, prefix)| match RedisLists::new(url) {
            Ok(lists) => Some(Lease { lists, key_base: gatecast_core::broadcast::redis_key_base(prefix), down_until: Mutex::new(None) }),
            Err(why) => {
                gatecast_core::dp_error!("gatecast: cluster: Redis lease unavailable: {why}");
                None
            }
        });
        Cluster {
            registry: Arc::new(Mutex::new(ClusterRegistry::new(&tag, base.as_deref()))),
            gossip: std::sync::OnceLock::new(),
            connection_id: format!("cluster:{instance_id}"),
            instance_id: instance_id.to_string(),
            tag,
            base,
            lease,
            plane,
            listeners: Mutex::new(Vec::new()),
            client: std::sync::OnceLock::new(),
            timer: Mutex::new(None),
            interval_ms: std::sync::atomic::AtomicU64::new(HELLO_INTERVAL_MS),
            lease_ms: std::sync::atomic::AtomicU64::new(LEASE_MS),
        }
    }

    /// How often to announce and renew the lease, and how long an instance
    /// lasts unheard (defaults 5000 and 15000 ms; shorter in tests). Before `start`.
    pub fn set_timing(&self, interval_ms: u64, lease_ms: u64) {
        self.interval_ms.store(interval_ms.max(1), std::sync::atomic::Ordering::Relaxed);
        self.lease_ms.store(lease_ms.max(1), std::sync::atomic::Ordering::Relaxed);
        self.registry.lock().unwrap_or_else(|e| e.into_inner()).set_lease_ms(lease_ms.max(1));
    }

    pub fn interval_ms(&self) -> u64 {
        self.interval_ms.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn lease_ms(&self) -> u64 {
        self.lease_ms.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The transport is attached: messages cross instances.
    pub fn active(&self) -> bool {
        self.plane.upgrade().is_some_and(|plane| plane.transport_name().is_some())
    }

    /// Turn gossip on (docs/GOSSIP.md) and bind its socket, before `start`
    /// (so a port in use fails startup): membership by SWIM over UDP instead
    /// of the transport's `hello`. The Redis lease stays. The port bound.
    pub async fn enable_gossip(&self, settings: gatecast_core::gossip::GossipSettings) -> Result<u16, String> {
        let gossip = self.gossip.get_or_init(|| {
            Arc::new(crate::gossip::Gossip::new(&self.tag, self.base.as_deref(), settings, Arc::clone(&self.registry)))
        });
        gossip.bind().await
    }

    /// Gossip, when enabled.
    pub fn gossip(&self) -> Option<&Arc<crate::gossip::Gossip>> {
        self.gossip.get()
    }

    /// Other instances hear of this one: over the transport (`hello`), or by
    /// gossip — then with no transport at all. ⇄ TypeScript `Cluster.announced`.
    pub fn announced(&self) -> bool {
        self.gossip.get().is_some() || self.active()
    }

    /// Of `tags`, the instances whose Redis lease is gone; `None` when that
    /// cannot be known (no Redis, or it failed) — then nobody is gone.
    pub async fn gone_by_lease(&self, tags: &[String]) -> Option<Vec<String>> {
        let lease = self.lease.as_ref().filter(|l| l.up())?;
        let mut gone = Vec::new();
        for tag in tags {
            if *tag == self.tag {
                continue;
            }
            match lease.lists.get(&lease_key(&lease.key_base, tag)).await {
                Ok(None) => gone.push(tag.clone()),
                Ok(Some(_)) => {}
                Err(_) => {
                    lease.down();
                    return None;
                }
            }
        }
        Some(gone)
    }

    /// This instance's routing tag.
    pub fn tag(&self) -> &str {
        &self.tag
    }

    /// The pseudo-connection a directed transport delivers cluster messages to.
    pub fn connection_id(&self) -> &str {
        &self.connection_id
    }

    /// Where other instances reach this one.
    pub fn base(&self) -> Option<&str> {
        self.base.as_deref()
    }

    /// The registry, now.
    pub fn base_known(&self, tag: &str) -> Option<String> {
        self.registry.lock().unwrap_or_else(|e| e.into_inner()).base_of(tag, now_ms())
    }

    /// Every live instance other than this one.
    pub fn others(&self) -> Vec<String> {
        self.registry.lock().unwrap_or_else(|e| e.into_inner()).others(now_ms())
    }

    /// Observe cluster messages from other instances.
    pub fn on_message(&self, listener: ClusterListener) {
        self.listeners.lock().unwrap_or_else(|e| e.into_inner()).push(listener);
    }

    /// A message on `$gatecast.cluster`, from the transport or a directed callback.
    pub fn receive(&self, value: &Value) {
        let Some(message) = decode_cluster(value) else {
            gatecast_core::dp_debug!("[cluster] dropped a malformed cluster message");
            return;
        };
        if message.from == self.tag {
            return;
        }
        if message.op == "hello" {
            self.registry.lock().unwrap_or_else(|e| e.into_inner()).heard(&message.from, message.base(), now_ms());
            return;
        }
        let listeners = self.listeners.lock().unwrap_or_else(|e| e.into_inner()).clone();
        for listener in listeners {
            listener(&message);
        }
    }

    /// Send a cluster message to every other instance.
    pub async fn send(&self, message: Map) {
        if let Some(plane) = self.plane.upgrade() {
            plane.transport_publish(CLUSTER_TOPIC, message).await;
        }
    }

    /// Where `tag` is reached: the registry, then its Redis lease.
    pub async fn base_of(&self, tag: &str) -> Option<String> {
        if let Some(base) = self.base_known(tag) {
            return Some(base);
        }
        let lease = self.lease.as_ref().filter(|l| l.up())?;
        match lease.lists.get(&lease_key(&lease.key_base, tag)).await {
            Ok(value) => value.filter(|base| !base.is_empty()),
            Err(_) => {
                lease.down();
                None
            }
        }
    }

    /// `hello` (not with gossip, which announces instead), the lease, and forgetting the silent.
    async fn announce(&self) {
        self.registry.lock().unwrap_or_else(|e| e.into_inner()).expire(now_ms());
        if self.gossip.get().is_none() {
            self.send(hello_message(&self.tag, self.base.as_deref())).await;
        }
        // Every instance keeps a lease, with its address or none: leadership
        // reaps the members of an instance whose lease is gone.
        if let Some(lease) = self.lease.as_ref().filter(|l| l.up()) {
            let base = self.base.as_deref().unwrap_or("");
            if lease.lists.set_px(&lease_key(&lease.key_base, &self.tag), base, self.lease_ms()).await.is_err() {
                lease.down();
            }
        }
    }

    /// Called once the transport has started: subscribe (directed), join by
    /// gossip when enabled, announce now and every `HELLO_INTERVAL_MS`.
    pub async fn start(self: &Arc<Self>) {
        if let Some(gossip) = self.gossip.get() {
            let peer = self.plane.upgrade().and_then(|plane| plane.peer());
            if let Err(why) = gossip.start(peer).await {
                gatecast_core::dp_error!("gatecast: {why}");
            }
        }
        if let Some(plane) = self.plane.upgrade() {
            if plane.transport_directed() {
                match self.subscriber_ref(&plane) {
                    Some(subscriber) => plane.transport_subscribe(CLUSTER_TOPIC, subscriber).await,
                    None => gatecast_core::dp_error!(
                        "gatecast: cluster: a directed transport needs callback_base_url to reach this instance; other instances will not hear from it"
                    ),
                }
            }
        }
        self.announce().await;
        let weak = Arc::downgrade(self);
        let handle = tokio::spawn(async move {
            let Some(interval) = weak.upgrade().map(|c| c.interval_ms()) else { return };
            let mut every = tokio::time::interval(Duration::from_millis(interval));
            every.tick().await;
            loop {
                every.tick().await;
                let Some(cluster) = weak.upgrade() else { return };
                cluster.announce().await;
            }
        });
        *self.timer.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    /// Stop announcing, leave gossip, and give the lease up.
    pub async fn stop(&self) {
        if let Some(handle) = self.timer.lock().unwrap_or_else(|e| e.into_inner()).take() {
            handle.abort();
        }
        if let Some(gossip) = self.gossip.get() {
            gossip.stop(true).await;
        }
        if let Some(lease) = self.lease.as_ref().filter(|l| l.up()) {
            let _ = lease.lists.del(&lease_key(&lease.key_base, &self.tag)).await;
        }
    }

    /// Where another instance answers this one directly (docs/LEADERSHIP.md,
    /// a state transfer): its cluster callback URL, pod-addressed. `None`
    /// without a base — nobody can reach it. ⇄ TypeScript `Cluster.replyUrl`.
    pub fn reply_url(&self) -> Option<String> {
        let base = self.base.as_deref()?;
        let plane = self.plane.upgrade()?;
        Some(plane.routed_callback_url(base, &self.connection_id, &self.tag))
    }

    /// POST `body` to `url` (another instance) with `headers`, within
    /// `timeout`: its status, or `None` when it could not be reached.
    pub async fn post(&self, url: &str, headers: &[(&str, String)], body: Vec<u8>, timeout: Duration) -> Option<StatusCode> {
        let client = self.client.get_or_init(|| crate::upstream_client(None, None));
        let uri = url.parse::<http::Uri>().ok()?;
        let mut builder = Request::builder().method(http::Method::POST).uri(uri);
        for (name, value) in headers {
            builder = builder.header(*name, value.as_str());
        }
        let body: UpstreamBody = http_body_util::Full::new(bytes::Bytes::from(body)).map_err(|never| match never {}).boxed();
        let request = builder.body(body).ok()?;
        let answer = tokio::time::timeout(timeout, client.request(request)).await.ok()?.ok()?;
        let status = answer.status();
        let _ = tokio::time::timeout(timeout, answer.into_body().collect()).await;
        Some(status)
    }

    fn subscriber_ref(&self, plane: &ControlPlane) -> Option<crate::pubsub::SubscriberRef> {
        let base = self.base.as_deref()?;
        Some(crate::pubsub::SubscriberRef {
            connection_id: self.connection_id.clone(),
            callback_url: plane.plain_callback_url(base, &self.connection_id),
            principal_id: None,
            instance_id: self.instance_id.clone(),
        })
    }

    /// Forward `req` to `url` (another instance), streaming both ways, marked
    /// as one hop. An unreachable instance answers 502.
    pub async fn forward(&self, parts: &http::request::Parts, body: UpstreamBody, url: &str) -> Response<ProxyBody> {
        let client = self.client.get_or_init(|| crate::upstream_client(None, None));
        let Ok(uri) = url.parse::<http::Uri>() else {
            return crate::error_response(StatusCode::BAD_GATEWAY, "Instance unreachable");
        };
        let mut builder = Request::builder().method(parts.method.clone()).uri(uri);
        for (name, value) in &parts.headers {
            if is_hop_by_hop(name.as_str()) {
                continue;
            }
            builder = builder.header(name, value);
        }
        builder = builder.header(HOP_HEADER, "1");
        let Ok(request) = builder.body(body) else {
            return crate::error_response(StatusCode::BAD_GATEWAY, "Instance unreachable");
        };
        gatecast_core::dp_debug!("[cluster] forwarding {} {}", parts.method, url);
        match client.request(request).await {
            Ok(answer) => {
                let (mut head, body) = answer.into_parts();
                let names: Vec<http::HeaderName> = head.headers.keys().filter(|n| is_hop_by_hop(n.as_str())).cloned().collect();
                for name in names {
                    head.headers.remove(name);
                }
                Response::from_parts(head, body.boxed())
            }
            Err(err) => {
                gatecast_core::dp_debug!("[cluster] forward failed: {err}");
                crate::error_response(StatusCode::BAD_GATEWAY, "Instance unreachable")
            }
        }
    }
}

/// Hop-by-hop headers, never forwarded.
fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "te" | "trailer" | "upgrade" | "host"
    )
}

/// A cluster message delivered by a directed transport to this instance's
/// own callback, as JSON with its `topic`.
pub(crate) fn directed_body(body: &[u8]) -> Option<Value> {
    let Value::Object(mut object) = gatecast_core::json::parse(std::str::from_utf8(body).ok()?)? else { return None };
    match object.shift_remove("topic") {
        Some(Value::String(topic)) if topic == CLUSTER_TOPIC => Some(Value::Object(object)),
        _ => None,
    }
}

