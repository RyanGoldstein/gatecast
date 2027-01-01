//! Cross-instance pub-sub transports — TypeScript's `PubSubPlugin`.
//!
//! The pub-sub core (topic registry, client actions, local fan-out, the publish
//! endpoint) is the control plane. A transport supplies only what reaches OTHER
//! instances: where a locally published message goes, and how one arriving
//! from elsewhere is handed back in ([`TransportContext::deliver`]).
//!
//! All twelve of TypeScript's: `redis`, `elasticsearch` and `peer` (instances
//! connected to each other, no broker: docs/PEER-TRANSPORT.md) always; the rest each
//! behind a cargo feature, OFF by default, so the napi addon — which links
//! this crate — never grows by a broker client.
//! A broadcast transport speaks `gatecast_core::broadcast`, the same bytes as the
//! TypeScript plugin, so a mixed fleet shares one broker.
//!
//! ⚠ Both speak the TypeScript plugins' wire format exactly (channel names,
//! envelope, document shape and ids), so a fleet mixing TypeScript and Rust
//! pods during a rollout delivers across both — pinned by gatecast's
//! `test/cross-runtime/pubsub.parity.test.ts`.
//!
//! Every hook is fire-and-forget, as in TypeScript: a slow broker must never
//! hold up the client's reply.

use std::sync::{Arc, Weak};


use crate::control::ControlPlane;

#[cfg(feature = "transport-amqp")]
pub mod amqp;
pub mod elasticsearch;
pub mod file_config;
#[cfg(feature = "transport-gcp")]
pub mod gcp;
#[cfg(any(feature = "transport-gcp", feature = "transport-sns"))]
pub(crate) mod rest;
#[cfg(feature = "transport-kafka")]
pub mod kafka;
#[cfg(feature = "transport-kinesis")]
pub mod kinesis;
#[cfg(feature = "transport-mqtt")]
pub mod mqtt;
#[cfg(feature = "transport-multicast")]
pub mod multicast;
#[cfg(feature = "transport-nats")]
pub mod nats;
pub mod peer;
#[cfg(feature = "transport-postgres")]
pub mod postgres;
pub mod redis;
#[cfg(feature = "transport-sns")]
pub mod sns;

/// A subscriber, as a transport sees it — TypeScript's `SubscriberRef`.
///
/// `callback_url` is the point of it: it addresses the specific process
/// holding the connection (HMAC secrets and connection state are
/// per-instance), so a directed transport delivers straight there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscriberRef {
    pub connection_id: String,
    pub callback_url: String,
    pub principal_id: Option<String>,
    pub instance_id: String,
}

/// Where a transport delivers what it receives.
#[derive(Clone)]
enum Sink {
    /// This crate's control plane (gatecast-server, `start_server`).
    Plane(Weak<ControlPlane>),
    /// Anything else — the TypeScript server, through the native addon.
    Callback { deliver: Deliver, publish_path: String },
}

/// A callback sink's delivery: `(topic, message)` → recipients, when known.
pub type Deliver = Arc<dyn Fn(&str, gatecast_core::json::Map) -> usize + Send + Sync>;

/// What a transport may reach — TypeScript's `PubSubPluginContext`.
#[derive(Clone)]
pub struct TransportContext {
    /// Unique to this process; a broadcast transport drops its own echo by it.
    pub instance_id: String,
    sink: Sink,
}

impl TransportContext {
    pub(crate) fn new(instance_id: String, plane: Weak<ControlPlane>) -> Self {
        TransportContext { instance_id, sink: Sink::Plane(plane) }
    }

    /// A context that delivers to `deliver` instead of a control plane — how a
    /// transport runs inside a TypeScript server (the native addon's
    /// `NativePubSub`): the same transports, the same wire format.
    pub fn with_callback(instance_id: String, publish_path: String, deliver: Deliver) -> Self {
        TransportContext { instance_id, sink: Sink::Callback { deliver, publish_path } }
    }

    /// The publish endpoint's path (`{prefix}/publish`) — TypeScript's
    /// `ctx.publishPath`.
    pub fn publish_path(&self) -> String {
        match &self.sink {
            Sink::Plane(plane) => plane
                .upgrade()
                .map(|p| p.publish_path())
                .unwrap_or_else(|| format!("{}/publish", gatecast_core::surfaces::DEFAULT_PREFIX)),
            Sink::Callback { publish_path, .. } => publish_path.clone(),
        }
    }

    /// This crate's control plane, when the context delivers to one.
    pub(crate) fn plane(&self) -> Option<Arc<ControlPlane>> {
        match &self.sink {
            Sink::Plane(plane) => plane.upgrade(),
            Sink::Callback { .. } => None,
        }
    }

    /// Fan a message received from elsewhere out to local subscribers and
    /// topic handlers — TypeScript's `publishToSubscribers`. Returns the
    /// recipient count; 0 once the server has gone (or when the callback
    /// cannot know it).
    pub fn deliver(&self, topic: &str, message: gatecast_core::json::Map) -> usize {
        match &self.sink {
            Sink::Plane(plane) => plane.upgrade().map(|plane| plane.deliver_external(topic, message)).unwrap_or(0),
            Sink::Callback { deliver, .. } => deliver(topic, message),
        }
    }
}

/// A cross-instance transport. Every method but `name` and `publish` is
/// optional, as in TypeScript.
#[async_trait::async_trait]
pub trait PubSubTransport: Send + Sync {
    fn name(&self) -> &str;

    /// Once, after the server is listening: open broker connections.
    async fn start(&self, _ctx: &TransportContext) -> Result<(), String> {
        Ok(())
    }

    /// Once, on shutdown.
    async fn stop(&self, _ctx: &TransportContext) {}

    /// A message published on THIS instance — local fan-out has already
    /// happened. Carries it to subscribers on other instances.
    async fn publish(&self, topic: &str, message: &gatecast_core::json::Map, ctx: &TransportContext);

    /// A *directed* transport: an instance receives only what its own clients
    /// subscribed to, so replay's memory cannot vouch for a topic it never
    /// heard of (docs/REPLAY.md). ⇄ TypeScript `PubSubPlugin.directed`.
    fn directed(&self) -> bool {
        false
    }

    /// A local client subscribed. Only a directed transport needs it.
    async fn on_subscribe(
        &self,
        _topic: &str,
        _subscriber: &SubscriberRef,
        _ctx: &TransportContext,
    ) {
    }

    /// A local client unsubscribed — or had the subscription revoked.
    async fn on_unsubscribe(
        &self,
        _topic: &str,
        _subscriber: &SubscriberRef,
        _ctx: &TransportContext,
    ) {
    }

    /// A connection closed, whatever it was subscribed to.
    async fn on_connection_closed(&self, _subscriber: &SubscriberRef, _ctx: &TransportContext) {}

    /// An inbound body on the publish endpoint — TypeScript's `decode`. Only a
    /// transport that DELIVERS through that endpoint (SNS) needs it.
    async fn decode(&self, _body: &[u8], _headers: &::http::HeaderMap, _url_topic: &str, _ctx: &TransportContext) -> Decoded {
        Decoded::NotDecoded
    }

    /// The peer transport's listener, when this is it: the server hands it
    /// connections arriving at `{callbackPrefix}/peer` (docs/PEER-TRANSPORT.md).
    fn peer(&self) -> Option<peer::PeerHandle> {
        None
    }
}

/// What a transport made of a publish-endpoint body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decoded {
    /// Not this transport's: the endpoint parses the body itself.
    NotDecoded,
    /// Consumed by the transport (a subscription handshake): answered
    /// `200 {"ok":true}`, nothing published — TypeScript's `null`.
    Handled,
    /// Publish this instead.
    Message {
        topic: String,
        /// The message, JSON.
        body: Vec<u8>,
        /// The transport authenticated the sender (a verified SNS signature),
        /// which stands in for internal provenance — SNS delivers from AWS's
        /// public address space, so the network cannot vouch for it.
        verified: bool,
    },
    /// Refused: answered 400 with this error.
    Refused(String),
}

/// A transport attached to a control plane, with its context.
#[derive(Clone)]
pub(crate) struct Attached {
    pub transport: Arc<dyn PubSubTransport>,
    pub ctx: TransportContext,
}

/// Which transport to run — TypeScript's `pubsub` option.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Selection {
    /// The first configured transport in TypeScript's priority order.
    #[default]
    Automatic,
    /// None: cross-instance delivery off (`pubsub: false`).
    Disabled,
    /// This one, configured or not — a misconfiguration fails loudly.
    Named(String),
}

/// `redis` — TypeScript's `RedisPubSubConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RedisConfig {
    /// **Activates the transport.**
    pub url: Option<String>,
    /// Channel prefix; default `proxy:connections`.
    pub key_prefix: Option<String>,
}

/// `sns` — TypeScript's `SnsConfig`. Feature `transport-sns`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SnsConfig {
    /// **Activates the transport** (with `endpoint_url`).
    pub topic_arn: Option<String>,
    /// Public base URL SNS delivers to; the publish path and `/sns` are appended.
    pub endpoint_url: Option<String>,
    /// Verify every delivery's signature. Default **true** — an unverified
    /// delivery is an unauthenticated publish.
    pub verify_signatures: Option<bool>,
    /// AWS region; `None` uses the SDK's own resolution (as TypeScript).
    pub region: Option<String>,
    /// AWS API endpoint override (LocalStack, tests).
    pub aws_endpoint: Option<String>,
}

/// `multicast` — TypeScript's `MulticastConfig`. Feature `transport-multicast`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MulticastConfig {
    /// **Activates the transport.** IPv6 selects udp6. Default 239.255.42.99.
    pub address: Option<String>,
    /// Activate on the defaults without naming an address.
    pub enabled: Option<bool>,
    pub port: Option<u16>,
    /// Local interface address, for multi-homed hosts.
    pub interface_address: Option<String>,
    /// Hop limit; default 1 (the local segment).
    pub ttl: Option<u32>,
    /// Deliver to other processes on this host; default true.
    pub loopback: Option<bool>,
    /// Refuse datagrams above this; default 1400.
    pub max_bytes: Option<usize>,
    /// Shared secret: datagrams are HMAC-signed, unsigned ones discarded.
    pub secret: Option<String>,
}

/// `nats` — TypeScript's `NatsConfig`. Feature `transport-nats`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NatsConfig {
    /// Comma-separated server URLs. **Activates the transport.**
    pub servers: Option<String>,
    pub token: Option<String>,
    pub user: Option<String>,
    pub pass: Option<String>,
    /// Default `proxy.pubsub`.
    pub subject_prefix: Option<String>,
}

/// `kafka` — TypeScript's `KafkaConfig`. Feature `transport-kafka`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KafkaConfig {
    /// Comma-separated brokers. **Activates the transport.**
    pub brokers: Option<String>,
    /// Default `proxy.pubsub`.
    pub topic: Option<String>,
    pub ssl: Option<bool>,
    /// `plain`, `scram-sha-256` or `scram-sha-512`.
    pub sasl_mechanism: Option<String>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
    /// Default `gatecast`.
    pub group_prefix: Option<String>,
}

/// `mqtt` — TypeScript's `MqttConfig`. Feature `transport-mqtt`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MqttConfig {
    /// Broker URL (`mqtt://`, `mqtts://`). **Activates the transport.**
    pub url: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    /// 0, 1 or 2; anything else 0.
    pub qos: Option<u8>,
    /// Default `proxy/pubsub`.
    pub subject_prefix: Option<String>,
    /// TLS beyond the default (`mqtts://` with the system roots): a CA that
    /// REPLACES the roots, and a client certificate — what AWS IoT Core and a
    /// broker requiring mutual TLS ask for. Needs an `mqtts://` url.
    pub tls: Option<MqttTls>,
    /// The client id's prefix; the instance id is appended (two replicas
    /// sharing one id would evict each other). Default `gatecast`. AWS IoT
    /// Core: what the policy's `iot:Connect` allows.
    pub client_id_prefix: Option<String>,
}

/// [`MqttConfig::tls`]: each value inline PEM or a file path (`tls::read_pem`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MqttTls {
    pub ca: Option<String>,
    pub cert: Option<String>,
    pub key: Option<String>,
}

/// `amqp` — TypeScript's `AmqpConfig`. Feature `transport-amqp`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AmqpConfig {
    /// Broker URL. **Activates the transport.**
    pub url: Option<String>,
    /// Topic exchange; default `proxy.pubsub`.
    pub exchange: Option<String>,
    /// Routing-key namespace; default `proxy.pubsub`.
    pub subject_prefix: Option<String>,
}

/// `gcp-pubsub` — TypeScript's `GcpPubSubConfig`. Feature `transport-gcp`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcpPubSubConfig {
    /// Topic name. **Activates the transport.**
    pub topic: Option<String>,
    /// Falls back to Application Default Credentials' project.
    pub project_id: Option<String>,
    /// Default `gatecast`.
    pub subscription_prefix: Option<String>,
    /// The Pub/Sub emulator (`host:port`, plaintext, no auth) — what
    /// TypeScript's SDK reads from `PUBSUB_EMULATOR_HOST`.
    pub emulator_host: Option<String>,
}

/// `kinesis` — TypeScript's `KinesisConfig`. Feature `transport-kinesis`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KinesisConfig {
    /// **Activates the transport.**
    pub stream_name: Option<String>,
    /// Default 1000.
    pub poll_interval_ms: Option<u64>,
    /// Default 60000.
    pub shard_refresh_ms: Option<u64>,
    pub region: Option<String>,
    /// AWS API endpoint override (LocalStack, tests).
    pub aws_endpoint: Option<String>,
}

/// `postgres` — TypeScript's `PostgresPubSubConfig`. Feature `transport-postgres`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PostgresConfig {
    /// Connection string. **Activates the transport.**
    pub url: Option<String>,
    /// Default `proxy_pubsub`.
    pub channel: Option<String>,
}

/// Every transport's configuration plus the selection — the host application's
/// `pubsubConfig()` and `PUBSUB_PLUGIN`, typed. The host builds it; this
/// library reads no environment.
#[derive(Debug, Clone, Default)]
pub struct PubSubConfig {
    pub select: Selection,
    pub redis: RedisConfig,
    pub elasticsearch: elasticsearch::ElasticsearchConfig,
    pub sns: SnsConfig,
    pub multicast: MulticastConfig,
    pub nats: NatsConfig,
    pub kafka: KafkaConfig,
    pub mqtt: MqttConfig,
    pub amqp: AmqpConfig,
    pub gcp_pubsub: GcpPubSubConfig,
    pub kinesis: KinesisConfig,
    pub postgres: PostgresConfig,
    /// `peer` — never chosen automatically: only `select: Named("peer")`.
    pub peer: gatecast_core::peer::PeerConfig,
}

fn present(v: &Option<String>) -> bool {
    v.as_deref().is_some_and(|v| !v.trim().is_empty())
}

/// Every transport, in TypeScript's priority order (`priority` ascending):
/// the order AUTOMATIC selection walks. `peer` is last and never configured
/// automatically — it is chosen by name only.
pub const TRANSPORTS: [&str; 12] = [
    "sns", "redis", "elasticsearch", "nats", "kafka", "mqtt", "amqp", "gcp-pubsub", "kinesis", "postgres",
    "multicast", "peer",
];

/// Whether this build carries a transport — each broker client is behind a
/// cargo feature, OFF by default, so the napi addon never grows by one.
// With no feature on, every arm is a constant — the match reads better than a
// `matches!` that would change shape per build.
#[allow(clippy::match_like_matches_macro)]
pub fn compiled(name: &str) -> bool {
    match name {
        "redis" | "elasticsearch" | "peer" => true,
        "sns" => cfg!(feature = "transport-sns"),
        "multicast" => cfg!(feature = "transport-multicast"),
        "nats" => cfg!(feature = "transport-nats"),
        "kafka" => cfg!(feature = "transport-kafka"),
        "mqtt" => cfg!(feature = "transport-mqtt"),
        "amqp" => cfg!(feature = "transport-amqp"),
        "gcp-pubsub" => cfg!(feature = "transport-gcp"),
        "kinesis" => cfg!(feature = "transport-kinesis"),
        "postgres" => cfg!(feature = "transport-postgres"),
        _ => false,
    }
}

fn feature_for(name: &str) -> &'static str {
    match name {
        "sns" => "transport-sns",
        "multicast" => "transport-multicast",
        "nats" => "transport-nats",
        "kafka" => "transport-kafka",
        "mqtt" => "transport-mqtt",
        "amqp" => "transport-amqp",
        "gcp-pubsub" => "transport-gcp",
        "kinesis" => "transport-kinesis",
        _ => "transport-postgres",
    }
}

impl PubSubConfig {
    /// Each transport's `canActivate`, by name, in priority order.
    pub fn configured(&self) -> Vec<(&'static str, bool)> {
        TRANSPORTS
            .iter()
            .map(|&name| {
                let on = match name {
                    "sns" => present(&self.sns.topic_arn) && present(&self.sns.endpoint_url),
                    "redis" => present(&self.redis.url),
                    "elasticsearch" => present(&self.elasticsearch.url),
                    "nats" => present(&self.nats.servers),
                    "kafka" => present(&self.kafka.brokers),
                    "mqtt" => present(&self.mqtt.url),
                    "amqp" => present(&self.amqp.url),
                    "gcp-pubsub" => present(&self.gcp_pubsub.topic),
                    "kinesis" => present(&self.kinesis.stream_name),
                    "postgres" => present(&self.postgres.url),
                    // Chosen by name only (`PUBSUB_PLUGIN=peer`).
                    "peer" => false,
                    _ => present(&self.multicast.address) || self.multicast.enabled == Some(true),
                };
                (name, on)
            })
            .collect()
    }
}

/// Which transport a configuration selects — TypeScript's `selectPlugins`.
/// `configured` is `(name, canActivate)` in priority order. A transport this
/// BUILD lacks is an error naming its feature, never a different transport.
pub fn select(selection: &Selection, configured: &[(&str, bool)]) -> Result<Option<String>, String> {
    let available = |name: &str| -> Result<Option<String>, String> {
        if !TRANSPORTS.contains(&name) {
            return Err(format!("Unknown pub-sub plugin \"{name}\". Available: {}.", TRANSPORTS.join(", ")));
        }
        if !compiled(name) {
            return Err(format!(
                "pub-sub transport {name:?} is not compiled into this build — enable the gatecast-proxy feature `{}`",
                feature_for(name)
            ));
        }
        Ok(Some(name.to_string()))
    };
    match selection {
        Selection::Disabled => Ok(None),
        Selection::Named(name) => available(name),
        Selection::Automatic => match configured.iter().find(|(_, on)| *on) {
            None => Ok(None),
            Some((name, _)) => available(name),
        },
    }
}

/// Build the selected transport. `Ok(None)`: none selected.
pub fn build(config: &PubSubConfig) -> Result<Option<Arc<dyn PubSubTransport>>, String> {
    let need = |v: &Option<String>, what: &str| -> Result<String, String> {
        v.as_deref().filter(|u| !u.trim().is_empty()).map(str::to_string).ok_or(format!("the {what}"))
    };
    let transport: Arc<dyn PubSubTransport> = match select(&config.select, &config.configured())?.as_deref() {
        None => return Ok(None),
        Some("redis") => Arc::new(redis::RedisTransport::new(
            &need(&config.redis.url, "redis transport is selected but has no url")?,
            config.redis.key_prefix.as_deref(),
        )?),
        Some("elasticsearch") => Arc::new(elasticsearch::ElasticsearchTransport::new(config.elasticsearch.clone())?),
        Some("peer") => Arc::new(peer::PeerTransport::new(config.peer.clone())?),
        #[cfg(feature = "transport-sns")]
        Some("sns") => Arc::new(sns::SnsTransport::new(config.sns.clone())?),
        #[cfg(feature = "transport-multicast")]
        Some("multicast") => Arc::new(multicast::MulticastTransport::new(config.multicast.clone())?),
        #[cfg(feature = "transport-nats")]
        Some("nats") => Arc::new(nats::NatsTransport::new(config.nats.clone())?),
        #[cfg(feature = "transport-kafka")]
        Some("kafka") => Arc::new(kafka::KafkaTransport::new(config.kafka.clone())?),
        #[cfg(feature = "transport-mqtt")]
        Some("mqtt") => Arc::new(mqtt::MqttTransport::new(config.mqtt.clone())?),
        #[cfg(feature = "transport-amqp")]
        Some("amqp") => Arc::new(amqp::AmqpTransport::new(config.amqp.clone())?),
        #[cfg(feature = "transport-gcp")]
        Some("gcp-pubsub") => Arc::new(gcp::GcpTransport::new(config.gcp_pubsub.clone())?),
        #[cfg(feature = "transport-kinesis")]
        Some("kinesis") => Arc::new(kinesis::KinesisTransport::new(config.kinesis.clone())?),
        #[cfg(feature = "transport-postgres")]
        Some("postgres") => Arc::new(postgres::PostgresTransport::new(config.postgres.clone())?),
        Some(other) => return Err(format!("pub-sub transport {other:?} is not available in this build")),
    };
    Ok(Some(transport))
}

/// The AWS SDK configuration both AWS transports load.
#[cfg(any(feature = "transport-kinesis", feature = "transport-sns"))]
pub(crate) async fn kinesis_or_sns_config(region: &Option<String>, endpoint: &Option<String>) -> aws_config::SdkConfig {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(region) = region {
        loader = loader.region(aws_config::Region::new(region.clone()));
    }
    if let Some(endpoint) = endpoint {
        loader = loader.endpoint_url(endpoint.clone());
    }
    loader.load().await
}

#[cfg(any(
    feature = "transport-multicast",
    feature = "transport-nats",
    feature = "transport-kafka",
    feature = "transport-mqtt",
    feature = "transport-amqp",
    feature = "transport-gcp",
    feature = "transport-kinesis",
    feature = "transport-postgres"
))]
/// Log a broadcast message that could not be delivered — TypeScript's
/// `deliverBroadcast` log lines (an echo is silent).
pub(crate) fn deliver_broadcast(ctx: &TransportContext, transport: &str, raw: &[u8], fallback: Option<&str>) -> Option<usize> {
    use gatecast_core::broadcast::{decode_broadcast, Undeliverable};
    match decode_broadcast(raw, &ctx.instance_id, fallback) {
        Ok((topic, message)) => Some(ctx.deliver(&topic, message)),
        Err(Undeliverable::Echo) => None,
        Err(Undeliverable::Invalid) => {
            gatecast_core::dp_error!("gatecast-proxy [{transport}]: received invalid JSON, dropping");
            None
        }
        Err(Undeliverable::NoTopic) => {
            gatecast_core::dp_error!("gatecast-proxy [{transport}]: received message with no topic, dropping");
            None
        }
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    #[test]
    fn selection_follows_TypeScript_priority_and_refuses_what_this_build_lacks() {
        let named = |n: &str| Selection::Named(n.into());
        assert_eq!(select(&Selection::Disabled, &[("redis", true)]), Ok(None));
        assert_eq!(select(&Selection::Automatic, &[("redis", true), ("elasticsearch", true)]), Ok(Some("redis".into())));
        assert_eq!(select(&Selection::Automatic, &[("redis", false)]), Ok(None));
        assert_eq!(select(&named("elasticsearch"), &[("redis", true)]), Ok(Some("elasticsearch".into())));
        assert!(select(&named("rabbit"), &[]).unwrap_err().contains("Unknown pub-sub plugin \"rabbit\""));
        // SNS outranks redis, as in TypeScript — chosen if built, an error naming
        // the feature if not, but NEVER silently swapped for redis.
        let sns_first = select(&Selection::Automatic, &[("sns", true), ("redis", true)]);
        if compiled("sns") {
            assert_eq!(sns_first, Ok(Some("sns".into())));
        } else {
            assert!(sns_first.unwrap_err().contains("transport-sns"));
        }
    }

    #[test]
    fn the_priority_order_is_TypeScripts() {
        // sns 10, redis 20, elasticsearch 25, nats 30, kafka 40, mqtt 50,
        // amqp 60, gcp-pubsub 70, kinesis 80, postgres 90, multicast 200, peer
        // last (named only).
        assert_eq!(
            TRANSPORTS,
            ["sns", "redis", "elasticsearch", "nats", "kafka", "mqtt", "amqp", "gcp-pubsub", "kinesis", "postgres", "multicast", "peer"]
        );
        let mut config = PubSubConfig::default();
        config.multicast.enabled = Some(true);
        config.postgres.url = Some("postgres://x".into());
        let on: Vec<&str> = config.configured().into_iter().filter(|(_, on)| *on).map(|(n, _)| n).collect();
        assert_eq!(on, ["postgres", "multicast"], "multicast is last, whatever else is configured");
    }

    #[test]
    fn build_activates_on_a_url_and_treats_empty_as_unset() {
        let mut config = PubSubConfig::default();
        assert!(build(&config).unwrap().is_none());
        config.redis.url = Some("".into());
        assert!(build(&config).unwrap().is_none());
        config.redis.url = Some("redis://r:6379".into());
        assert_eq!(build(&config).unwrap().unwrap().name(), "redis");
        config.select = Selection::Named("elasticsearch".into());
        assert!(build(&config).is_err(), "named but unconfigured fails loudly");
        config.elasticsearch.url = Some("http://es:9200".into());
        assert_eq!(build(&config).unwrap().unwrap().name(), "elasticsearch");
    }

    #[test]
    fn peer_is_chosen_by_name_only_and_refused_when_misconfigured() {
        let mut config = PubSubConfig::default();
        config.peer.urls = vec!["http://10.0.0.2:3000".into()];
        config.peer.secret = Some("0123456789abcdef-secret".into());
        assert!(build(&config).unwrap().is_none(), "never automatic");
        config.select = Selection::Named("peer".into());
        let built = build(&config).unwrap().unwrap();
        assert_eq!(built.name(), "peer");
        assert!(!built.directed());
        assert!(built.peer().is_some());
        config.peer.secret = Some("short".into());
        assert!(build(&config).err().unwrap().contains("secret"));
        config.peer.secret = Some("0123456789abcdef-secret".into());
        config.peer.urls.clear();
        assert!(build(&config).is_err(), "nowhere to find peers");
    }
}
