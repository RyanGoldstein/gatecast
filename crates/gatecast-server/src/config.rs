//! `gatecast-server`'s configuration: one typed JSON document.
//!
//! ## ⚠ Why this replaced 21 environment variables
//!
//! `gatecast` reads no environment at all — it takes typed config, and
//! `the host application` is the single place a variable is read and parsed. `gatecast-server`
//! broke that rule by reading its own 21, which meant the same deployment had
//! two unrelated configuration systems and two places for a value to be wrong.
//!
//! One document, supplied with `--config`, restores the symmetry: whatever
//! builds the config (the host application, a chart, a person) owns the reading, and the
//! server owns nothing but the shape it will accept.
//!
//! ## What is gained beyond consistency
//!
//! - **Malformed configuration fails at parse**, naming the field, rather than
//!   at the first request that happens to need it.
//! - **A config can be diffed, reviewed and version-controlled**, which a set
//!   of `extraEnv` entries spread across a chart cannot.
//! - ⚠ **Nesting.** `JWT_*` and `JWKS_*` were one flat namespace pretending to
//!   be two groups; here they are two groups, and a typo lands in the wrong
//!   object instead of being silently ignored.

use serde::Deserialize;

/// The whole document.
///
/// ⚠ `deny_unknown_fields` throughout. A misspelled key must be an error, not a
/// silently ignored default — that is how `PUBSUB_PLUGIN=""` once disabled every
/// transport while reading as configured.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// TCP port for HTTP/1.1 and HTTP/2.
    #[serde(default = "default_port")]
    pub port: u16,
    /// `host:port` — the fallback for a route naming no backend.
    pub backend: String,
    /// Named backends a route may select.
    #[serde(default)]
    pub backends: std::collections::HashMap<String, String>,
    /// Routes, in the same shape `gatecast_core::config::parse_routes` accepts.
    #[serde(default)]
    pub routes: Vec<serde_json::Value>,
    #[serde(default)]
    pub paths: PathConfig,
    #[serde(default)]
    pub control: ControlConfig,
    #[serde(default)]
    pub provenance: ProvenanceConfig,
    /// Authentication. Absent means a route declaring `auth` is refused.
    #[serde(default)]
    pub oidc: Option<OidcConfig>,
    #[serde(default)]
    pub websocket: WebSocketConfig,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    #[serde(default)]
    pub drain: DrainConfig,
    /// Origins allowed to open a realtime connection — gatecast's
    /// `allowedOrigins`. Empty: any origin.
    #[serde(default, rename = "allowedOrigins")]
    pub allowed_origins: Vec<String>,
    /// Refuse a realtime request with NO Origin header — `originRequired`.
    #[serde(default, rename = "originRequired")]
    pub origin_required: bool,
    /// Direct browser-to-browser messaging — gatecast's `peerMesh`.
    #[serde(default, rename = "peerMesh")]
    pub peer_mesh: Option<PeerMeshFileConfig>,
    /// A STUN listener — gatecast's `stun`.
    #[serde(default)]
    pub stun: Option<StunFileConfig>,
    /// Webhook intake — TypeScript's `webhooks`:
    /// `{ path, topic, headers?, maxBodyBytes?, allowCidrs? }`.
    #[serde(default)]
    pub webhooks: Option<serde_json::Value>,
    /// The cross-instance transport — `PUBSUB_PLUGIN` and each transport's
    /// own settings, as the host application's `pubsubConfig()` shapes them.
    #[serde(default)]
    pub pubsub: Option<PubSubFileConfig>,
    /// Where other pods reach this one — gatecast's `callbackBaseUrl`.
    #[serde(default, rename = "callbackBaseUrl")]
    pub callback_base_url: Option<String>,
    /// What a connection keeps from its handshake — `connectionMetadata`.
    #[serde(default, rename = "connectionMetadata")]
    pub connection_metadata: ConnectionMetadataConfig,
    #[serde(default)]
    pub mtls: MtlsFileConfig,
    /// The `signed` auth method — TypeScript's `SignedConfig`.
    #[serde(default)]
    pub signed: Option<SignedFileConfig>,
}

/// `signed` — Ed25519 public keys (JWKs) and the rules tokens must meet.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SignedFileConfig {
    pub keys: Vec<serde_json::Value>,
    pub audience: String,
    #[serde(default)]
    pub max_lifetime_sec: Option<u64>,
    #[serde(default)]
    pub leeway_sec: Option<u64>,
}

/// `connectionMetadata` — `{ headers: [...] }`, an allowlist.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionMetadataConfig {
    #[serde(default)]
    pub headers: Vec<String>,
}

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
    pub fn into_config(self) -> gatecast_proxy::pubsub::PubSubConfig {
        use gatecast_proxy::pubsub::{PubSubConfig, RedisConfig, Selection};
        let redis = self.redis.unwrap_or_default();
        let es = self.elasticsearch.unwrap_or_default();
        PubSubConfig {
            select: match self.plugin.as_deref().map(str::trim) {
                None | Some("") => Selection::Automatic,
                Some("false") => Selection::Disabled,
                Some(name) => Selection::Named(name.to_string()),
            },
            redis: RedisConfig { url: redis.url, key_prefix: redis.key_prefix },
            elasticsearch: gatecast_proxy::pubsub::elasticsearch::ElasticsearchConfig {
                url: es.url,
                index: es.index,
                api_key: es.api_key,
                username: es.username,
                password: es.password,
                ttl_seconds: es.ttl_seconds,
                max_subscribers: es.max_subscribers,
                callback_headers: es.callback_headers.unwrap_or_default().into_iter().collect(),
            },
            sns: self.sns.map(|c| gatecast_proxy::pubsub::SnsConfig {
                topic_arn: c.topic_arn,
                endpoint_url: c.endpoint_url,
                verify_signatures: c.verify_signatures,
                region: c.region,
                aws_endpoint: c.aws_endpoint,
            }).unwrap_or_default(),
            multicast: self.multicast.map(|c| gatecast_proxy::pubsub::MulticastConfig {
                address: c.address,
                enabled: c.enabled,
                port: c.port,
                interface_address: c.interface_address,
                ttl: c.ttl,
                loopback: c.loopback,
                max_bytes: c.max_bytes,
                secret: c.secret,
            }).unwrap_or_default(),
            nats: self.nats.map(|c| gatecast_proxy::pubsub::NatsConfig {
                servers: c.servers,
                token: c.token,
                user: c.user,
                pass: c.pass,
                subject_prefix: c.subject_prefix,
            }).unwrap_or_default(),
            kafka: self.kafka.map(|c| gatecast_proxy::pubsub::KafkaConfig {
                brokers: c.brokers,
                topic: c.topic,
                ssl: c.ssl,
                sasl_mechanism: c.sasl_mechanism,
                sasl_username: c.sasl_username,
                sasl_password: c.sasl_password,
                group_prefix: c.group_prefix,
            }).unwrap_or_default(),
            mqtt: self.mqtt.map(|c| gatecast_proxy::pubsub::MqttConfig {
                url: c.url,
                username: c.username,
                password: c.password,
                qos: c.qos,
                subject_prefix: c.subject_prefix,
            }).unwrap_or_default(),
            amqp: self.amqp.map(|c| gatecast_proxy::pubsub::AmqpConfig { url: c.url, exchange: c.exchange, subject_prefix: c.subject_prefix }).unwrap_or_default(),
            gcp_pubsub: self.gcp_pubsub.map(|c| gatecast_proxy::pubsub::GcpPubSubConfig {
                topic: c.topic,
                project_id: c.project_id,
                subscription_prefix: c.subscription_prefix,
                emulator_host: c.emulator_host,
            }).unwrap_or_default(),
            kinesis: self.kinesis.map(|c| gatecast_proxy::pubsub::KinesisConfig {
                stream_name: c.stream_name,
                poll_interval_ms: c.poll_interval_ms,
                shard_refresh_ms: c.shard_refresh_ms,
                region: c.region,
                aws_endpoint: c.aws_endpoint,
            }).unwrap_or_default(),
            postgres: self.postgres.map(|c| gatecast_proxy::pubsub::PostgresConfig { url: c.url, channel: c.channel }).unwrap_or_default(),
        }
    }
}

/// `peerMesh` — see gatecast's `PeerMeshOptions`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PeerMeshFileConfig {
    /// As a browser's RTCConfiguration takes them: `[{ "urls": "stun:…" }]`.
    #[serde(default)]
    pub ice_servers: Vec<serde_json::Value>,
    /// `all` (default) or `lan`.
    #[serde(default)]
    pub candidates: Option<String>,
    #[serde(default)]
    pub max_signal_bytes: Option<usize>,
}

/// `stun` — RFC 5389 Binding responses on UDP.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StunFileConfig {
    pub port: u16,
    /// Bind address. Default `0.0.0.0`.
    #[serde(default)]
    pub host: Option<String>,
}

fn default_port() -> u16 {
    3000
}

/// ⚠ `Default` is written by hand, not derived.
///
/// `#[derive(Default)]` and `#[serde(default = "...")]` disagree, and the
/// disagreement is invisible: the serde attribute applies when the FIELD is
/// missing from a present object, while `Default::default()` runs when the
/// whole object is absent. Derived, `disabled_status` would be `0` for any
/// config omitting `paths` — a refused path answering with status 0 rather
/// than 404. Caught by `the_DEFAULTS_match_what_the_environment_variables_used_to_mean`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PathConfig {
    /// ⚠ A COMPLETE inventory once non-empty — anything unlisted is refused,
    /// the proxy's own control endpoints included.
    #[serde(default)]
    pub allow: Vec<String>,
    /// Beats `allow`. The kill switch.
    #[serde(default)]
    pub deny: Vec<String>,
    #[serde(default)]
    pub require_auth: Vec<String>,
    #[serde(default)]
    pub public: Vec<String>,
    /// Status for a refused path. 404 by default, so a disabled path looks
    /// absent rather than advertising that it exists and is withheld.
    #[serde(default = "default_disabled_status")]
    pub disabled_status: u16,
}

impl Default for PathConfig {
    fn default() -> Self {
        PathConfig {
            allow: Vec::new(),
            deny: Vec::new(),
            require_auth: Vec::new(),
            public: Vec::new(),
            disabled_status: default_disabled_status(),
        }
    }
}

fn default_disabled_status() -> u16 {
    404
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ControlConfig {
    #[serde(default = "default_control_prefix")]
    pub prefix: String,
    /// Which control endpoints this listener hosts.
    #[serde(default)]
    pub endpoints: Vec<String>,
    /// Server-wide auth scheme for routes naming none.
    #[serde(default)]
    pub default_auth: Option<String>,
    /// Path to gatecast's built browser client, served at `{prefix}/client`
    /// as TypeScript does. Absent: that endpoint 404s.
    #[serde(default, rename = "clientBundle")]
    pub client_bundle: Option<String>,
    /// Path to the shared-worker bundle, served at `{prefix}/worker`.
    #[serde(default, rename = "workerBundle")]
    pub worker_bundle: Option<String>,
    /// How this listener's surface authenticates its control endpoints —
    /// TypeScript's surface `auth`, e.g. `["internal"]`. Required; empty
    /// leaves them to each endpoint's own checks.
    #[serde(default)]
    pub auth: Vec<String>,
}

impl Default for ControlConfig {
    fn default() -> Self {
        ControlConfig {
            prefix: default_control_prefix(),
            endpoints: Vec::new(),
            default_auth: None,
            client_bundle: None,
            worker_bundle: None,
            auth: Vec::new(),
        }
    }
}

fn default_control_prefix() -> String {
    gatecast_core::surfaces::DEFAULT_PREFIX.to_string()
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProvenanceConfig {
    /// Peer networks treated as internal. `private` expands to loopback +
    /// RFC1918. Empty trusts nothing.
    #[serde(default)]
    pub internal_cidrs: Vec<String>,
    /// ⚠ A whole-surface statement: this listener is unreachable from the
    /// public internet. Set it only for a listener the outside world cannot
    /// reach — every caller that can reach it may then publish to any topic.
    #[serde(default)]
    pub surface_trusted: bool,
    /// The `internal` method's header naming the user an internal caller acts
    /// for. Default `x-internal-principal`.
    #[serde(default)]
    pub principal_header: Option<String>,
    /// ...and the one carrying JSON claims. Default `x-internal-claims`.
    #[serde(default)]
    pub claims_header: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OidcConfig {
    /// ⚠ HTTPS, or loopback for local development. Keys fetched over plain
    /// HTTP can be substituted by anyone on the path.
    pub jwks_uri: String,
    /// ⚠ Unset accepts ANY issuer whose key is in this JWKS. Warned at startup.
    #[serde(default)]
    pub issuer: Option<String>,
    #[serde(default)]
    pub audience: Option<String>,
    #[serde(default = "default_user_claim")]
    pub user_claim: String,
    #[serde(default = "default_leeway")]
    pub leeway_secs: u64,
    /// Credential transports. ⚠ Excludes `query` by default: a token in a URL
    /// reaches access logs, browser history and Referer headers.
    #[serde(default)]
    pub token_sources: Vec<String>,
    #[serde(default)]
    pub cookie_name: Option<String>,
    #[serde(default)]
    pub query_param: Option<String>,
    #[serde(default)]
    pub header_name: Option<String>,
    #[serde(default)]
    pub subprotocol_prefix: Option<String>,
    #[serde(default)]
    pub jwks: JwksConfig,
}

fn default_user_claim() -> String {
    "uid".to_string()
}

fn default_leeway() -> u64 {
    60
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct JwksConfig {
    /// How long a fetched key set stays fresh. `jose`'s default.
    #[serde(default = "default_cache_max_age")]
    pub cache_max_age_secs: u64,
    /// ⚠ The amplification guard: the shortest interval between fetches
    /// triggered by an unknown `kid`. Unknown kids are free for an attacker to
    /// generate and need no valid signature.
    #[serde(default = "default_cooldown")]
    pub cooldown_secs: u64,
}

impl Default for JwksConfig {
    fn default() -> Self {
        JwksConfig {
            cache_max_age_secs: default_cache_max_age(),
            cooldown_secs: default_cooldown(),
        }
    }
}

fn default_cache_max_age() -> u64 {
    600
}

fn default_cooldown() -> u64 {
    30
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WebSocketConfig {
    /// ⚠ Far stricter than the TypeScript pipeline, whose `ws` default is
    /// 100 MiB. A frame cap is the only thing between one connection and the
    /// process's memory.
    #[serde(default = "default_max_frame")]
    pub max_frame_bytes: usize,
    #[serde(default = "default_max_message")]
    pub max_message_bytes: usize,
}

impl Default for WebSocketConfig {
    fn default() -> Self {
        WebSocketConfig {
            max_frame_bytes: default_max_frame(),
            max_message_bytes: default_max_message(),
        }
    }
}

fn default_max_frame() -> usize {
    1 << 20
}

fn default_max_message() -> usize {
    8 << 20
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TlsConfig {
    /// PEM certificate chain.
    pub cert: String,
    /// PEM private key (PKCS#8).
    pub key: String,
    /// UDP port for HTTP/3 over QUIC.
    #[serde(default)]
    pub http3_port: Option<u16>,
    /// TLS on the TCP listener too (default `true`). `false`: the material
    /// secures only HTTP/3, and TCP stays plaintext — for a TCP listener behind
    /// a load balancer that terminates TLS. Needs `http3Port`; refuses
    /// `clientCa`/`clientCert` (client certificates are checked on TCP only).
    #[serde(default = "tls_tcp_default")]
    pub tcp: bool,
    /// Seconds clients may cache the HTTP/3 advertisement.
    #[serde(default = "default_alt_svc_max_age")]
    #[cfg_attr(not(feature = "http3"), allow(dead_code))]
    pub alt_svc_max_age: u32,
    /// CAs that may issue client certificates (PEM or paths) — turns on mTLS.
    #[serde(default)]
    pub client_ca: Vec<String>,
    /// `none` | `optional` | `required`. Default: optional with a CA, else none.
    #[serde(default)]
    pub client_cert: Option<String>,
}

fn tls_tcp_default() -> bool {
    true
}

/// `mtls` — the auth method's settings (TypeScript's `MtlsConfig`).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MtlsFileConfig {
    /// Header carrying a forwarded certificate — honoured on a trusted surface only.
    #[serde(default)]
    pub header: Option<String>,
    #[serde(default)]
    pub allowed_subjects: Vec<String>,
    #[serde(default)]
    pub allowed_issuers: Vec<String>,
    /// `cn` (default) | `san` | `fingerprint`.
    #[serde(default)]
    pub principal_from: Option<String>,
}

fn default_alt_svc_max_age() -> u32 {
    86_400
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DrainConfig {
    /// ⚠ Milliseconds to keep ACCEPTING after the shutdown signal, while the
    /// orchestrator stops routing here. Zero refuses connections routed
    /// microseconds before the signal — 502s caused by stopping too promptly.
    #[serde(default = "default_pre_stop_ms")]
    pub pre_stop_ms: u64,
    /// Then how long to wait for in-flight connections.
    #[serde(default = "default_drain_ms")]
    pub timeout_ms: u64,
}

impl Default for DrainConfig {
    fn default() -> Self {
        DrainConfig {
            pre_stop_ms: default_pre_stop_ms(),
            timeout_ms: default_drain_ms(),
        }
    }
}

fn default_pre_stop_ms() -> u64 {
    5_000
}

fn default_drain_ms() -> u64 {
    15_000
}

impl ServerConfig {
    /// Read and parse a config file.
    ///
    /// ⚠ Every failure names the FILE and the reason. A server that said only
    /// "invalid config" would leave an operator diffing JSON by eye.
    pub fn load(path: &str) -> Result<Self, String> {
        let text =
            std::fs::read_to_string(path).map_err(|err| format!("cannot read {path}: {err}"))?;
        serde_json::from_str(&text).map_err(|err| format!("{path}: {err}"))
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    #[test]
    fn a_minimal_config_needs_only_a_backend() {
        let config: ServerConfig = serde_json::from_str(r#"{"backend":"127.0.0.1:8080"}"#).unwrap();
        assert_eq!(config.backend, "127.0.0.1:8080");
        assert_eq!(config.port, 3000);
        assert!(config.oidc.is_none(), "no auth unless configured");
    }

    #[test]
    fn an_UNKNOWN_field_is_an_error_not_a_shrug() {
        // A misspelled key silently ignored is how a security setting comes to
        // be "configured" and inert at the same time.
        let err = serde_json::from_str::<ServerConfig>(r#"{"backend":"x","surfaceTrusted":true}"#)
            .unwrap_err();
        assert!(err.to_string().contains("surfaceTrusted"), "{err}");
    }

    #[test]
    fn peerMesh_and_stun_parse_and_a_typo_inside_them_is_caught() {
        let config: ServerConfig = serde_json::from_str(
            r#"{"backend":"x","peerMesh":{"iceServers":[{"urls":"stun:s:3478"}],"candidates":"lan"},"stun":{"port":3478}}"#,
        )
        .unwrap();
        let mesh = config.peer_mesh.unwrap();
        assert_eq!(mesh.candidates.as_deref(), Some("lan"));
        assert_eq!(mesh.ice_servers.len(), 1);
        assert_eq!(config.stun.unwrap().port, 3478);
        assert!(serde_json::from_str::<ServerConfig>(
            r#"{"backend":"x","peerMesh":{"candidate":"lan"}}"#
        )
        .is_err());
        assert!(
            serde_json::from_str::<ServerConfig>(r#"{"backend":"x","stun":{"prot":3478}}"#)
                .is_err()
        );
    }

    #[test]
    fn a_typo_inside_a_GROUP_is_caught_too() {
        let err = serde_json::from_str::<ServerConfig>(
            r#"{"backend":"x","provenance":{"surfaceTrused":true}}"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("surfaceTrused"), "{err}");
    }

    #[test]
    fn the_DEFAULTS_match_what_the_environment_variables_used_to_mean() {
        // ⚠ Asserting the defaults themselves: this migration must not quietly
        // change behaviour for a deployment that set nothing.
        let config: ServerConfig = serde_json::from_str(r#"{"backend":"x"}"#).unwrap();
        assert_eq!(config.paths.disabled_status, 404);
        assert_eq!(config.control.prefix, "/_");
        assert_eq!(config.websocket.max_frame_bytes, 1 << 20);
        assert_eq!(config.websocket.max_message_bytes, 8 << 20);
        assert!(
            !config.provenance.surface_trusted,
            "nothing is trusted by default"
        );
        assert!(config.provenance.internal_cidrs.is_empty());
        // Drain defaults must fit inside a 30s grace period.
        assert!(config.drain.pre_stop_ms + config.drain.timeout_ms < 30_000);
        assert!(
            config.drain.pre_stop_ms > 0,
            "zero pre-stop is what causes the 502s"
        );
    }

    #[test]
    fn oidc_defaults_match_jose() {
        let config: ServerConfig =
            serde_json::from_str(r#"{"backend":"x","oidc":{"jwksUri":"https://idp/jwks"}}"#)
                .unwrap();
        let oidc = config.oidc.unwrap();
        assert_eq!(oidc.user_claim, "uid");
        assert_eq!(oidc.leeway_secs, 60);
        assert_eq!(oidc.jwks.cache_max_age_secs, 600, "jose cacheMaxAge");
        assert_eq!(oidc.jwks.cooldown_secs, 30, "jose cooldownDuration");
    }

    #[test]
    fn a_missing_file_says_which_file() {
        let err = ServerConfig::load("/nonexistent/proxy.json").unwrap_err();
        assert!(err.contains("/nonexistent/proxy.json"), "{err}");
    }
}
