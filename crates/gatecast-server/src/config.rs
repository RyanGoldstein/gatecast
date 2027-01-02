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
    /// Timeouts (`docs/LIMITS.md` §4) — TypeScript's `timeouts`.
    #[serde(default)]
    pub timeouts: TimeoutsConfig,
    /// Largest request head — TypeScript's `maxHeaderBytes`. Default 16 KiB.
    #[serde(default, rename = "maxHeaderBytes")]
    pub max_header_bytes: Option<usize>,
    /// HTTP/2 with prior knowledge on plaintext — TypeScript's `h2c`. Default false.
    #[serde(default)]
    pub h2c: bool,
    /// Start each printed line with the time (ISO 8601, UTC) — TypeScript's
    /// `logTimestamps`. Default false.
    #[serde(default, rename = "logTimestamps")]
    pub log_timestamps: bool,
    /// Write the debug lines (`GATECAST <pid>: …`) — TypeScript's
    /// `NODE_DEBUG=gatecast`, which this server also honours. Default false.
    #[serde(default)]
    pub debug: bool,
    /// Request/response over a connection — TypeScript's `rpc`.
    #[serde(default)]
    pub rpc: RpcFileConfig,
    /// Rate limits and connection caps (`docs/LIMITS.md` §2, §3) —
    /// TypeScript's `limits`, checked by `gatecast_core::rate_limit::limits_from_json`.
    #[serde(default)]
    pub limits: Option<serde_json::Value>,
    /// Server-wide IP lists (`docs/LIMITS.md` §6) — TypeScript's `allowCidrs`.
    #[serde(default, rename = "allowCidrs")]
    pub allow_cidrs: Vec<String>,
    /// TypeScript's `denyCidrs`.
    #[serde(default, rename = "denyCidrs")]
    pub deny_cidrs: Vec<String>,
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
    /// The cluster (docs/CLUSTER.md) — gatecast's `cluster`: `true`, `false` or
    /// `"auto"` (default: on only when a route uses a feature that needs it).
    #[serde(default, deserialize_with = "cluster_setting")]
    pub cluster: gatecast_core::cluster::ClusterSetting,
    /// The cluster's timing — gatecast's `clusterTiming`:
    /// `{ intervalMs?, leaseMs? }` (defaults 5000 and 15000; shorter in tests).
    #[serde(default, rename = "clusterTiming")]
    pub cluster_timing: Option<ClusterTimingConfig>,
    /// Gossip (docs/GOSSIP.md) — gatecast's `gossip`: the cluster's membership
    /// and failure detection by SWIM over unicast UDP,
    /// `{ port?, seeds, secret?, cidrs?, intervalMs? }`. Off unless set; it
    /// needs the cluster (`"cluster": false` with it is refused).
    #[serde(default)]
    pub gossip: Option<GossipFileConfig>,
    /// What a connection keeps from its handshake — `connectionMetadata`.
    #[serde(default, rename = "connectionMetadata")]
    pub connection_metadata: ConnectionMetadataConfig,
    #[serde(default)]
    pub mtls: MtlsFileConfig,
    /// The `signed` auth method — TypeScript's `SignedConfig`.
    #[serde(default)]
    pub signed: Option<SignedFileConfig>,
    /// The session handoff endpoint (`docs/SESSION.md`) — TypeScript's `session`.
    #[serde(default)]
    pub session: Option<serde_json::Value>,
    /// The web origins the deployment's browsers load from —
    /// TypeScript's `site` (`docs/SESSION.md`, "Presets"): what a route's
    /// `browser`, `sessionMint` and `mount` build on.
    #[serde(default)]
    pub site: Option<SiteFileConfig>,
    /// This deployment's version: the OpenTelemetry `service.version` and,
    /// with `versionHeader`, a header on every response. TypeScript's `version`.
    #[serde(default)]
    pub version: Option<String>,
    /// The response header carrying `version`. Default: none.
    #[serde(default, rename = "versionHeader")]
    pub version_header: Option<String>,
    /// Headers set on every response — TypeScript's `responseHeaders`.
    #[serde(default, rename = "responseHeaders")]
    pub response_headers: std::collections::BTreeMap<String, String>,
    /// Who the client is behind trusted proxies (`docs/LIMITS.md` §1) —
    /// TypeScript's `clientAddress`.
    #[serde(default, rename = "clientAddress")]
    pub client_address: ClientAddressFileConfig,
    /// Removed from the front of the path hooks and backends see —
    /// TypeScript's `stripPrefix`.
    #[serde(default, rename = "stripPrefix")]
    pub strip_prefix: Option<String>,
    /// How the proxy presents itself to backends — TypeScript's `upstreamTls`.
    #[serde(default, rename = "upstreamTls")]
    pub upstream_tls: Option<UpstreamTlsFileConfig>,
    /// The plugins folder (`docs/PLUGINS.md`): every `.wasm` in it is a
    /// WebAssembly component plugin, loaded at startup, which routes name in
    /// their `plugins` — TypeScript's `pluginsDir`.
    #[serde(default, rename = "pluginsDir")]
    pub plugins_dir: Option<String>,
    /// The plugins' sandbox — TypeScript's `pluginLimits`.
    #[serde(default, rename = "pluginLimits")]
    pub plugin_limits: PluginLimitsConfig,
}

/// `pluginLimits` — the same names as TypeScript's `PluginLimits`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PluginLimitsConfig {
    /// Largest linear memory, in bytes (default 128 MiB).
    pub memory_bytes: Option<u64>,
    /// Wall time for one phase call, in ms (default 100).
    pub timeout_ms: Option<u64>,
    /// Instances per plugin running at once (default 16).
    pub instances: Option<u32>,
    /// Authorities (`host` or `host:port`) outgoing HTTP may reach (default none).
    pub allow_http: Option<Vec<String>>,
}

impl PluginLimitsConfig {
    pub fn limits(&self) -> gatecast_components::Limits {
        let defaults = gatecast_components::Limits::default();
        gatecast_components::Limits {
            memory_bytes: self.memory_bytes.unwrap_or(defaults.memory_bytes),
            timeout_ms: self.timeout_ms.unwrap_or(defaults.timeout_ms),
            instances: self.instances.unwrap_or(defaults.instances),
            allow_http: self.allow_http.clone().unwrap_or(defaults.allow_http),
        }
    }
}

/// `site`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteFileConfig {
    pub origins: Vec<String>,
}

/// `clusterTiming`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ClusterTimingConfig {
    pub interval_ms: Option<u64>,
    pub lease_ms: Option<u64>,
}

/// `gossip` — TypeScript's `GossipConfig`: `seeds` a list or one
/// comma-separated string.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GossipFileConfig {
    pub port: Option<u64>,
    pub seeds: Option<SeedsConfig>,
    pub secret: Option<String>,
    pub cidrs: Option<String>,
    pub interval_ms: Option<u64>,
}

/// One string (comma-separated) or a list of them.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum SeedsConfig {
    One(String),
    List(Vec<String>),
}

impl GossipFileConfig {
    pub fn to_config(&self) -> gatecast_core::gossip::GossipConfig {
        gatecast_core::gossip::GossipConfig {
            port: self.port,
            seeds: match &self.seeds {
                None => Vec::new(),
                Some(SeedsConfig::One(raw)) => raw.split(',').map(str::to_string).collect(),
                Some(SeedsConfig::List(list)) => list.clone(),
            },
            secret: self.secret.clone(),
            cidrs: self.cidrs.clone(),
            interval_ms: self.interval_ms,
        }
    }
}

/// `cluster`: `true`, `false` or `"auto"`, as TypeScript's `boolean | 'auto'`.
fn cluster_setting<'de, D: serde::Deserializer<'de>>(d: D) -> Result<gatecast_core::cluster::ClusterSetting, D::Error> {
    use gatecast_core::cluster::ClusterSetting;
    match serde_json::Value::deserialize(d)? {
        serde_json::Value::Bool(true) => Ok(ClusterSetting::On),
        serde_json::Value::Bool(false) => Ok(ClusterSetting::Off),
        serde_json::Value::String(word) if word == "auto" => Ok(ClusterSetting::Auto),
        other => Err(serde::de::Error::custom(format!("cluster must be true, false or \"auto\", not {other}"))),
    }
}

/// `upstreamTls` — `{ clientCert?: { cert, key, ca? }, forward?: { … } }`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct UpstreamTlsFileConfig {
    #[serde(default)]
    pub client_cert: Option<UpstreamClientCertFileConfig>,
    #[serde(default)]
    pub forward: Option<ForwardClientCertFileConfig>,
}

/// The proxy's own certificate for backends: each PEM or a path to one.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamClientCertFileConfig {
    pub cert: String,
    pub key: String,
    /// CAs trusted for backends (replacing the platform roots), one or several.
    #[serde(default)]
    pub ca: Option<OneOrMany>,
}

/// A string or a list of them.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

impl OneOrMany {
    pub fn to_vec(&self) -> Vec<String> {
        match self {
            OneOrMany::One(s) => vec![s.clone()],
            OneOrMany::Many(v) => v.clone(),
        }
    }
}

/// Headers telling backends what was verified about the caller's certificate.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ForwardClientCertFileConfig {
    #[serde(default)]
    pub subject_header: Option<String>,
    #[serde(default)]
    pub issuer_header: Option<String>,
    #[serde(default)]
    pub fingerprint_header: Option<String>,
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
    /// The principal is this claim's value (`uid` for a session handoff).
    #[serde(default)]
    pub user_claim: Option<String>,
    /// Also read the token from this cookie.
    #[serde(default)]
    pub cookie_name: Option<String>,
}

/// `timeouts` — milliseconds; 0 turns one off.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TimeoutsConfig {
    /// Longest wait for a request's headers. Default 10 000.
    #[serde(default)]
    pub headers_ms: Option<u64>,
    /// Longest wait for a backend's response headers. Default 60 000.
    #[serde(default)]
    pub backend_headers_ms: Option<u64>,
    /// How often an idle SSE stream gets a keep-alive comment. Default 25 000.
    #[serde(default)]
    pub sse_keep_alive_ms: Option<u64>,
}

impl TimeoutsConfig {
    fn duration(ms: Option<u64>, default: std::time::Duration) -> Option<std::time::Duration> {
        match ms {
            None => Some(default),
            Some(0) => None,
            Some(ms) => Some(std::time::Duration::from_millis(ms)),
        }
    }
    pub fn headers(&self) -> Option<std::time::Duration> {
        Self::duration(self.headers_ms, gatecast_proxy::DEFAULT_HEADER_TIMEOUT)
    }
    pub fn backend_headers(&self) -> Option<std::time::Duration> {
        Self::duration(self.backend_headers_ms, gatecast_proxy::DEFAULT_BACKEND_TIMEOUT)
    }
    pub fn sse_keep_alive(&self) -> Option<std::time::Duration> {
        Self::duration(self.sse_keep_alive_ms, gatecast_proxy::DEFAULT_SSE_KEEPALIVE)
    }
}

/// `rpc` — `{ maxInFlight, timeoutMs }`, TypeScript's server-wide `rpc`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RpcFileConfig {
    #[serde(default)]
    pub max_in_flight: Option<u32>,
    #[serde(default)]
    pub timeout_ms: Option<u32>,
}

/// `clientAddress` — `{ trustedProxies: [...], header: "x-forwarded-for" }`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ClientAddressFileConfig {
    #[serde(default)]
    pub trusted_proxies: Vec<String>,
    #[serde(default)]
    pub header: Option<String>,
}

/// `connectionMetadata` — `{ headers: [...] }`, an allowlist.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionMetadataConfig {
    #[serde(default)]
    pub headers: Vec<String>,
}

/// `pubsub` — shared with the native addon (`gatecast_proxy::pubsub::file_config`).
pub use gatecast_proxy::pubsub::file_config::*;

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
    /// Path to the client's types (`dist/served/client.d.ts`), served at
    /// `{prefix}/client.d.ts`. Absent: that path 404s.
    #[serde(default, rename = "clientTypes")]
    pub client_types: Option<String>,
    /// Path to the embedded Yjs (`dist/served/yjs.js`), served at
    /// `{prefix}/yjs.js` for a served client's `collab(topic)` with no
    /// adapter. Absent: that path 404s.
    #[serde(default, rename = "yjsBundle")]
    pub yjs_bundle: Option<String>,
    /// A directory holding gatecast's prebuilt `dist/served` files
    /// (`client.js`, `worker.js`, `client.d.ts`, `yjs.js`), or `"auto"`:
    /// `./served`, else `node_modules/gatecast/dist/served` here or in the
    /// nearest parent (`gatecast_proxy::served::find`). The explicit
    /// `clientBundle`/`workerBundle`/`clientTypes`/`yjsBundle` win over it.
    #[serde(default)]
    pub served: Option<String>,
    /// The default connection path the served client opens — TypeScript's
    /// `connectionPath`. Default `/`.
    #[serde(default = "default_connection_path", rename = "connectionPath")]
    pub connection_path: String,
    /// How this listener's surface authenticates its control endpoints —
    /// TypeScript's surface `auth`, e.g. `["internal"]`. Required; empty
    /// leaves them to each endpoint's own checks.
    #[serde(default)]
    pub auth: Vec<String>,
}

fn default_connection_path() -> String {
    "/".into()
}

impl Default for ControlConfig {
    fn default() -> Self {
        ControlConfig {
            prefix: default_control_prefix(),
            endpoints: Vec::new(),
            default_auth: None,
            client_bundle: None,
            worker_bundle: None,
            client_types: None,
            yjs_bundle: None,
            served: None,
            connection_path: default_connection_path(),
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
    /// UDP port for HTTP/3 over QUIC: advertised in `Alt-Svc`, and bound
    /// unless `http3BindPort` is set (TypeScript's `listener.http3Port`).
    #[serde(default)]
    pub http3_port: Option<u16>,
    /// The UDP port bound when a load balancer maps ports; `http3Port` is
    /// then only advertised (TypeScript's `listener.http3BindPort`).
    #[serde(default)]
    #[cfg_attr(not(feature = "http3"), allow(dead_code))]
    pub http3_bind_port: Option<u16>,
    /// Behind an AWS NLB's QUIC listener: the target's server ID (base64, as
    /// the Load Balancer Controller injects it, or `0x` + 16 hex); every QUIC
    /// connection ID then carries it.
    #[serde(default)]
    #[cfg_attr(not(feature = "http3"), allow(dead_code))]
    pub quic_server_id: Option<String>,
    /// The QUIC-LB config rotation, 0–6. Default 0.
    #[serde(default)]
    #[cfg_attr(not(feature = "http3"), allow(dead_code))]
    pub quic_config_rotation: Option<u8>,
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
    fn plugin_limits_take_typescripts_names() {
        let config: ServerConfig = serde_json::from_str(
            r#"{"backend":"127.0.0.1:8080","pluginsDir":"/plugins","pluginLimits":{"memoryBytes":1048576,"timeoutMs":20,"instances":2,"allowHttp":["api.example.com"]}}"#,
        )
        .unwrap();
        assert_eq!(config.plugins_dir.as_deref(), Some("/plugins"));
        let limits = config.plugin_limits.limits();
        assert_eq!((limits.memory_bytes, limits.timeout_ms, limits.instances), (1 << 20, 20, 2));
        assert_eq!(limits.allow_http, vec!["api.example.com".to_string()]);
        let unknown = serde_json::from_str::<ServerConfig>(r#"{"backend":"x:1","pluginLimits":{"timeout":5}}"#);
        assert!(unknown.is_err(), "a misspelled limit is an error");
        let defaults: ServerConfig = serde_json::from_str(r#"{"backend":"x:1"}"#).unwrap();
        assert_eq!(defaults.plugin_limits.limits(), gatecast_components::Limits::default());
    }

    #[test]
    fn a_minimal_config_needs_only_a_backend() {
        let config: ServerConfig = serde_json::from_str(r#"{"backend":"127.0.0.1:8080"}"#).unwrap();
        assert_eq!(config.backend, "127.0.0.1:8080");
        assert_eq!(config.port, 3000);
        assert!(config.oidc.is_none(), "no auth unless configured");
    }

    #[test]
    fn cluster_is_true_false_or_auto_and_defaults_to_auto() {
        use gatecast_core::cluster::ClusterSetting;
        let parse = |json: &str| serde_json::from_str::<ServerConfig>(json).map(|c| c.cluster);
        assert_eq!(parse(r#"{"backend":"x"}"#).unwrap(), ClusterSetting::Auto);
        assert_eq!(parse(r#"{"backend":"x","cluster":"auto"}"#).unwrap(), ClusterSetting::Auto);
        assert_eq!(parse(r#"{"backend":"x","cluster":true}"#).unwrap(), ClusterSetting::On);
        assert_eq!(parse(r#"{"backend":"x","cluster":false}"#).unwrap(), ClusterSetting::Off);
        let err = parse(r#"{"backend":"x","cluster":"yes"}"#).unwrap_err();
        assert!(err.to_string().contains("cluster must be"), "{err}");
    }

    #[test]
    fn clusterTiming_takes_intervalMs_and_leaseMs_and_nothing_else() {
        let parse = |json: &str| serde_json::from_str::<ServerConfig>(json).map(|c| c.cluster_timing);
        assert!(parse(r#"{"backend":"x"}"#).unwrap().is_none());
        let timing = parse(r#"{"backend":"x","clusterTiming":{"intervalMs":100,"leaseMs":300}}"#).unwrap().unwrap();
        assert_eq!((timing.interval_ms, timing.lease_ms), (Some(100), Some(300)));
        let err = parse(r#"{"backend":"x","clusterTiming":{"lease":300}}"#).unwrap_err();
        assert!(err.to_string().contains("lease"), "{err}");
    }

    #[test]
    fn gossip_takes_seeds_as_a_string_or_a_list_and_nothing_unknown() {
        let parse = |json: &str| serde_json::from_str::<ServerConfig>(json).map(|c| c.gossip.map(|g| g.to_config()));
        assert!(parse(r#"{"backend":"x"}"#).unwrap().is_none());
        let one = parse(r#"{"backend":"x","gossip":{"seeds":"a:1,b","port":7000,"intervalMs":250,"cidrs":"private"}}"#).unwrap().unwrap();
        assert_eq!(one.seeds, vec!["a:1".to_string(), "b".into()]);
        assert_eq!((one.port, one.interval_ms, one.cidrs.as_deref()), (Some(7000), Some(250), Some("private")));
        let list = parse(r#"{"backend":"x","gossip":{"seeds":["a:1","b"]}}"#).unwrap().unwrap();
        assert_eq!(list.seeds, vec!["a:1".to_string(), "b".into()]);
        let err = parse(r#"{"backend":"x","gossip":{"seed":"a"}}"#).unwrap_err();
        assert!(err.to_string().contains("seed"), "{err}");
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
    fn timeouts_header_limit_and_rpc() {
        let config: ServerConfig = serde_json::from_str(
            r#"{"backend":"x","timeouts":{"headersMs":5000,"backendHeadersMs":0},"maxHeaderBytes":32768,"rpc":{"maxInFlight":4,"timeoutMs":1000}}"#,
        )
        .unwrap();
        assert_eq!(config.timeouts.headers(), Some(std::time::Duration::from_millis(5000)));
        assert_eq!(config.timeouts.backend_headers(), None, "0 turns it off");
        assert_eq!(config.max_header_bytes, Some(32768));
        assert!(!config.h2c, "plaintext HTTP/2 is opt-in");
        let h2c: ServerConfig = serde_json::from_str(r#"{"backend":"x","h2c":true}"#).unwrap();
        assert!(h2c.h2c);
        assert!(!config.log_timestamps, "log timestamps are opt-in");
        let stamped: ServerConfig = serde_json::from_str(r#"{"backend":"x","logTimestamps":true}"#).unwrap();
        assert!(stamped.log_timestamps);
        assert_eq!((config.rpc.max_in_flight, config.rpc.timeout_ms), (Some(4), Some(1000)));
        let defaults: ServerConfig = serde_json::from_str(r#"{"backend":"x"}"#).unwrap();
        assert_eq!(defaults.timeouts.headers(), Some(gatecast_proxy::DEFAULT_HEADER_TIMEOUT));
        assert_eq!(defaults.timeouts.backend_headers(), Some(gatecast_proxy::DEFAULT_BACKEND_TIMEOUT));
        assert!(serde_json::from_str::<ServerConfig>(r#"{"backend":"x","timeouts":{"header":1}}"#).is_err());
    }

    #[test]
    fn control_client_types_and_connection_path() {
        let config: ServerConfig = serde_json::from_str(
            r#"{"backend":"x","control":{"clientTypes":"/d/client.d.ts","yjsBundle":"/d/yjs.js","connectionPath":"/events"}}"#,
        )
        .unwrap();
        assert_eq!(config.control.client_types.as_deref(), Some("/d/client.d.ts"));
        assert_eq!(config.control.yjs_bundle.as_deref(), Some("/d/yjs.js"));
        assert_eq!(config.control.connection_path, "/events");
        let defaults: ServerConfig = serde_json::from_str(r#"{"backend":"x"}"#).unwrap();
        assert_eq!(defaults.control.connection_path, "/");
    }

    #[test]
    fn session_parses_and_a_typo_inside_it_is_caught() {
        // Checked by `gatecast_proxy::session::from_json` at start-up.
        let config: ServerConfig = serde_json::from_str(
            r#"{"backend":"x","session":{"accept":{"hosts":["apm.test"],"audience":"apm","keys":["MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE="],"origins":["https://site.test"]}}}"#,
        )
        .unwrap();
        let session = gatecast_proxy::session::from_json(config.session.as_ref().unwrap(), "/_/session", false).unwrap();
        assert_eq!(session.accept.unwrap().origins, vec!["https://site.test".to_string()]);
        let typo = serde_json::json!({ "accept": { "hosts": ["a"], "audience": "a", "keys": ["x"], "origin": ["https://a"] } });
        assert!(gatecast_proxy::session::from_json(&typo, "/_/session", false).err().unwrap().contains("origin"));
        let routed_with_hosts = serde_json::json!({ "accept": { "hosts": ["a"], "audience": "a", "keys": ["MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE="] } });
        assert!(gatecast_proxy::session::from_json(&routed_with_hosts, "/_/session", true).err().unwrap().contains("no hosts"));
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
