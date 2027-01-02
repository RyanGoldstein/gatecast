//! The `pubsub` configuration as JSON — TypeScript's `pubsubConfig` shape
//! (camelCase), plus the few Rust-only overrides the SDKs would otherwise read
//! from the environment. Shared by `gatecast-server`'s config file and the
//! native addon's `NativePubSub`, so both read it one way.

use serde::Deserialize;

/// `pubsub` — `{ plugin?, redis?: {url, keyPrefix}, elasticsearch?: {...} }`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PubSubFileConfig {
    /// A transport name, `"false"` for none; absent selects automatically.
    #[serde(default)]
    pub plugin: Option<String>,
    #[serde(default)]
    pub redis: Option<RedisFileConfig>,
    #[serde(default)]
    pub elasticsearch: Option<ElasticsearchFileConfig>,
    #[serde(default)]
    pub sns: Option<SnsFileConfig>,
    #[serde(default)]
    pub multicast: Option<MulticastFileConfig>,
    #[serde(default)]
    pub nats: Option<NatsFileConfig>,
    #[serde(default)]
    pub kafka: Option<KafkaFileConfig>,
    #[serde(default)]
    pub mqtt: Option<MqttFileConfig>,
    #[serde(default)]
    pub amqp: Option<AmqpFileConfig>,
    #[serde(default, rename = "gcp-pubsub")]
    pub gcp_pubsub: Option<GcpFileConfig>,
    #[serde(default)]
    pub kinesis: Option<KinesisFileConfig>,
    #[serde(default)]
    pub postgres: Option<PostgresFileConfig>,
    #[serde(default)]
    pub peer: Option<PeerFileConfig>,
}

/// `peer` (docs/PEER-TRANSPORT.md) — TypeScript's `PeerConfig`: `urls` a list or one
/// comma-separated string.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PeerFileConfig {
    pub dns: Option<String>,
    pub urls: Option<StringOrList>,
    pub secret: Option<String>,
    pub resolve_interval_ms: Option<u64>,
    pub cidrs: Option<String>,
    pub queue_messages: Option<u64>,
    pub queue_bytes: Option<u64>,
}

/// One string (comma-separated) or a list of them.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum StringOrList {
    One(String),
    List(Vec<String>),
}

impl StringOrList {
    fn urls(self) -> Vec<String> {
        match self {
            StringOrList::One(raw) => gatecast_core::peer::peer_urls_from_str(&raw),
            StringOrList::List(list) => gatecast_core::peer::peer_urls(&list),
        }
    }
}

// Each as TypeScript's plugin config interface spells it (camelCase), plus
// the few Rust-only overrides the SDKs would otherwise read from the
// environment (`region`, `awsEndpoint`, `emulatorHost`).

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SnsFileConfig {
    pub topic_arn: Option<String>,
    pub endpoint_url: Option<String>,
    pub verify_signatures: Option<bool>,
    pub region: Option<String>,
    pub aws_endpoint: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MulticastFileConfig {
    pub address: Option<String>,
    pub enabled: Option<bool>,
    pub port: Option<u16>,
    pub interface_address: Option<String>,
    pub ttl: Option<u32>,
    pub loopback: Option<bool>,
    pub max_bytes: Option<usize>,
    pub secret: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct NatsFileConfig {
    pub servers: Option<String>,
    pub token: Option<String>,
    pub user: Option<String>,
    pub pass: Option<String>,
    pub subject_prefix: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KafkaFileConfig {
    pub brokers: Option<String>,
    pub topic: Option<String>,
    pub ssl: Option<bool>,
    pub sasl_mechanism: Option<String>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
    pub group_prefix: Option<String>,
    /// Accepted for TypeScript's `BroadcastConfig` shape; this transport
    /// does not use it there either.
    #[allow(dead_code)]
    pub subject_prefix: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MqttFileConfig {
    pub url: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub qos: Option<u8>,
    pub subject_prefix: Option<String>,
    pub tls: Option<MqttTlsFileConfig>,
    pub client_id_prefix: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqttTlsFileConfig {
    pub ca: Option<String>,
    pub cert: Option<String>,
    pub key: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AmqpFileConfig {
    pub url: Option<String>,
    pub exchange: Option<String>,
    pub subject_prefix: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GcpFileConfig {
    pub topic: Option<String>,
    pub project_id: Option<String>,
    pub subscription_prefix: Option<String>,
    pub emulator_host: Option<String>,
    /// Accepted for TypeScript's `BroadcastConfig` shape; this transport
    /// does not use it there either.
    #[allow(dead_code)]
    pub subject_prefix: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KinesisFileConfig {
    pub stream_name: Option<String>,
    pub poll_interval_ms: Option<u64>,
    pub shard_refresh_ms: Option<u64>,
    pub region: Option<String>,
    pub aws_endpoint: Option<String>,
    /// Accepted for TypeScript's `BroadcastConfig` shape; this transport
    /// does not use it there either.
    #[allow(dead_code)]
    pub subject_prefix: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PostgresFileConfig {
    pub url: Option<String>,
    pub channel: Option<String>,
    /// Accepted for TypeScript's `BroadcastConfig` shape; this transport
    /// does not use it there either.
    #[allow(dead_code)]
    pub subject_prefix: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RedisFileConfig {
    pub url: Option<String>,
    pub key_prefix: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ElasticsearchFileConfig {
    pub url: Option<String>,
    pub index: Option<String>,
    pub api_key: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub ttl_seconds: Option<u64>,
    pub max_subscribers: Option<u64>,
    pub callback_headers: Option<std::collections::BTreeMap<String, String>>,
}

impl PubSubFileConfig {
    /// The typed configuration gatecast-proxy takes.
    pub fn into_config(self) -> crate::pubsub::PubSubConfig {
        use crate::pubsub::{PubSubConfig, RedisConfig, Selection};
        let redis = self.redis.unwrap_or_default();
        let es = self.elasticsearch.unwrap_or_default();
        PubSubConfig {
            select: match self.plugin.as_deref().map(str::trim) {
                None | Some("") => Selection::Automatic,
                Some("false") => Selection::Disabled,
                Some(name) => Selection::Named(name.to_string()),
            },
            redis: RedisConfig { url: redis.url, key_prefix: redis.key_prefix },
            elasticsearch: crate::pubsub::elasticsearch::ElasticsearchConfig {
                url: es.url,
                index: es.index,
                api_key: es.api_key,
                username: es.username,
                password: es.password,
                ttl_seconds: es.ttl_seconds,
                max_subscribers: es.max_subscribers,
                callback_headers: es.callback_headers.unwrap_or_default().into_iter().collect(),
            },
            sns: self.sns.map(|c| crate::pubsub::SnsConfig {
                topic_arn: c.topic_arn,
                endpoint_url: c.endpoint_url,
                verify_signatures: c.verify_signatures,
                region: c.region,
                aws_endpoint: c.aws_endpoint,
            }).unwrap_or_default(),
            multicast: self.multicast.map(|c| crate::pubsub::MulticastConfig {
                address: c.address,
                enabled: c.enabled,
                port: c.port,
                interface_address: c.interface_address,
                ttl: c.ttl,
                loopback: c.loopback,
                max_bytes: c.max_bytes,
                secret: c.secret,
            }).unwrap_or_default(),
            nats: self.nats.map(|c| crate::pubsub::NatsConfig {
                servers: c.servers,
                token: c.token,
                user: c.user,
                pass: c.pass,
                subject_prefix: c.subject_prefix,
            }).unwrap_or_default(),
            kafka: self.kafka.map(|c| crate::pubsub::KafkaConfig {
                brokers: c.brokers,
                topic: c.topic,
                ssl: c.ssl,
                sasl_mechanism: c.sasl_mechanism,
                sasl_username: c.sasl_username,
                sasl_password: c.sasl_password,
                group_prefix: c.group_prefix,
            }).unwrap_or_default(),
            mqtt: self.mqtt.map(|c| crate::pubsub::MqttConfig {
                url: c.url,
                username: c.username,
                password: c.password,
                qos: c.qos,
                subject_prefix: c.subject_prefix,
                tls: c.tls.map(|t| crate::pubsub::MqttTls { ca: t.ca, cert: t.cert, key: t.key }),
                client_id_prefix: c.client_id_prefix,
            }).unwrap_or_default(),
            amqp: self.amqp.map(|c| crate::pubsub::AmqpConfig { url: c.url, exchange: c.exchange, subject_prefix: c.subject_prefix }).unwrap_or_default(),
            gcp_pubsub: self.gcp_pubsub.map(|c| crate::pubsub::GcpPubSubConfig {
                topic: c.topic,
                project_id: c.project_id,
                subscription_prefix: c.subscription_prefix,
                emulator_host: c.emulator_host,
            }).unwrap_or_default(),
            kinesis: self.kinesis.map(|c| crate::pubsub::KinesisConfig {
                stream_name: c.stream_name,
                poll_interval_ms: c.poll_interval_ms,
                shard_refresh_ms: c.shard_refresh_ms,
                region: c.region,
                aws_endpoint: c.aws_endpoint,
            }).unwrap_or_default(),
            postgres: self.postgres.map(|c| crate::pubsub::PostgresConfig { url: c.url, channel: c.channel }).unwrap_or_default(),
            peer: self.peer.map(|c| gatecast_core::peer::PeerConfig {
                dns: c.dns,
                urls: c.urls.map(StringOrList::urls).unwrap_or_default(),
                secret: c.secret,
                resolve_interval_ms: c.resolve_interval_ms,
                cidrs: c.cidrs,
                queue_messages: c.queue_messages,
                queue_bytes: c.queue_bytes,
                gossip: false,
            }).unwrap_or_default(),
        }
    }
}

impl PubSubFileConfig {
    /// From JSON text (`pubsubConfig`, or the config file's `pubsub` block).
    pub fn from_json(json: &str) -> Result<Self, String> {
        serde_json::from_str(json).map_err(|e| format!("pubsub configuration: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_urls_are_a_list_or_one_comma_separated_string() {
        let one = PubSubFileConfig::from_json(r#"{"plugin":"peer","peer":{"urls":"http://a:1, http://b:2","secret":"s","queueMessages":5}}"#)
            .unwrap()
            .into_config();
        assert_eq!(one.peer.urls, ["http://a:1", "http://b:2"]);
        assert_eq!(one.peer.queue_messages, Some(5));
        let list = PubSubFileConfig::from_json(r#"{"peer":{"urls":["http://a:1","http://b:2"],"dns":"http://gc:3000","resolveIntervalMs":50,"cidrs":"loopback","queueBytes":9}}"#)
            .unwrap()
            .into_config();
        assert_eq!(list.peer.urls, ["http://a:1", "http://b:2"]);
        assert_eq!(list.peer.dns.as_deref(), Some("http://gc:3000"));
        assert_eq!(list.peer.resolve_interval_ms, Some(50));
        assert!(PubSubFileConfig::from_json(r#"{"peer":{"url":"x"}}"#).is_err(), "unknown fields are refused");
    }
}
