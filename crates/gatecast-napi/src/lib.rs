//! N-API bindings — the shim between Node and `gatecast-core`.
//!
//! Deliberately thin. Everything with behaviour lives in `gatecast-core`, which has no
//! napi types in it and so can be built and tested with plain `cargo test` on any
//! platform, including ones with no Node present.

#![deny(clippy::all)]

use napi_derive::napi;

pub mod bridge;
pub mod chunks;
pub mod exchange;
pub mod forwarder;
pub mod h3client;
pub mod http3;
pub mod listener;
pub mod telemetry_bridge;

// The pub-sub stage: linked in so its #[napi] class registers in this addon.
pub use gatecast_napi_pubsub::NativePubSub;
pub mod topics;
pub mod transcoding;

/// ABI major this addon satisfies.
///
/// The loader in `gatecast/src/native.ts` REFUSES a mismatch rather than
/// warning about it — a different major means these signatures have been through
/// a breaking change, so loading would corrupt rather than error.
/// Exposed as a FUNCTION, not a const.
///
/// `#[napi]` on a `const` generates the TypeScript declaration and the JS glue
/// that destructures it, but never registers the value — so it arrives as
/// `undefined` and the loader rejects the addon as invalid. Found by building
/// one and calling it. A function is unambiguous and cannot be silently absent.
#[napi]
pub fn abi_version() -> u32 {
    gatecast_core::ABI_VERSION
}

/// Turn the Rust side's debug lines on or off: the TypeScript process passes
/// its own `NODE_DEBUG=gatecast` at load, so both halves agree.
#[napi]
pub fn set_debug(on: bool) {
    gatecast_core::log::set_debug(on);
}

/// `*` matches any run of characters except `/`; `**` matches any run at all.
/// Anchored at both ends. Metacharacters are literals.
#[napi]
pub fn glob_match(pattern: String, value: String) -> bool {
    gatecast_core::glob::glob_match(&pattern, &value)
}

/// A topic pattern containing `*` is a glob; one without it is strict equality.
#[napi]
pub fn topic_match(pattern: String, topic: String) -> bool {
    gatecast_core::glob::topic_match(&pattern, &topic)
}

// ── Path policy ───────────────────────────────────────────────────────
//
// Exposed for DIFFERENTIAL CONFORMANCE, not for speed. These are the kill-switch
// semantics — the rules that closed a live production incident with no deploy —
// so the Rust pipeline agreeing with the TypeScript one is a security property,
// not an optimisation. `test/native-conformance.test.ts` drives both over a
// generated corpus and compares.

/// Does `rule` cover `path`? Mirrors `matchesPathRule` in `paths.ts`.
#[napi]
pub fn path_rule_matches(rule: String, path: String) -> bool {
    gatecast_core::paths::PathRule::parse(&rule).matches(&path)
}

/// The route a rule is scoped to, or `None` when unscoped.
/// Mirrors `parsePathRule(...).route`.
#[napi]
pub fn path_rule_scope(rule: String) -> Option<String> {
    gatecast_core::paths::PathRule::parse(&rule).route
}

/// Strip query and fragment. Mirrors `pathOf`.
#[napi]
pub fn path_of(url: String) -> String {
    gatecast_core::paths::path_of(&url).to_string()
}

/// Anchored, label-aware, port-tolerant host matching.
///
/// NO TypeScript counterpart on purpose: 2.x matched hosts with a raw `RegExp`,
/// which is what made the production bypass possible. This deliberately does not
/// reproduce that behaviour, so it is tested against the bypass corpus rather
/// than against the old implementation.
#[napi]
pub fn host_matches(pattern: String, host: String) -> bool {
    gatecast_core::host::HostPattern::compile(&pattern).matches(&host)
}

// ── Auth decisions ────────────────────────────────────────────────────
//
// Exposed for DIFFERENTIAL CONFORMANCE. These decide who may reach what, so the
// two pipelines disagreeing is an authentication bug in whichever one is wrong —
// and you cannot tell which from inside either.

/// The selector a path verdict produces. Mirrors the gate's `require`/`public`
/// handling in `auth/gate.ts`.
#[napi(object)]
pub struct ResolvedSelector {
    pub methods: Vec<String>,
    pub required: bool,
}

#[napi]
pub fn apply_path_verdict(
    methods: Vec<String>,
    required: bool,
    verdict: String,
    default_method: Option<String>,
) -> ResolvedSelector {
    use gatecast_core::paths::AuthVerdict;
    let selector = gatecast_core::auth::AuthSelector { methods, required };
    let verdict = match verdict.as_str() {
        "require" => AuthVerdict::Require,
        "public" => AuthVerdict::Public,
        _ => AuthVerdict::None,
    };
    let out = gatecast_core::auth::apply_path_verdict(&selector, verdict, default_method.as_deref());
    ResolvedSelector {
        methods: out.methods,
        required: out.required,
    }
}

/// The memo key for one authentication question.
///
/// NOT comparable byte-for-byte with the TypeScript key — that one is
/// `JSON.stringify`, this one is length-prefixed. What must agree is the
/// EQUIVALENCE RELATION: two questions share an answer in one pipeline exactly
/// when they do in the other. The conformance suite compares pairs, not strings.
#[napi]
pub fn auth_memo_key(
    methods: Vec<String>,
    required: bool,
    config_fingerprint: Option<String>,
    surface: String,
    trusted: bool,
    kind: String,
) -> String {
    use gatecast_core::auth::{AuthKey, AuthSelector, ConnectionMetadata, RequestKind};
    let selector = AuthSelector { methods, required };
    let connection = ConnectionMetadata {
        surface,
        trusted,
        kind: match kind.as_str() {
            "ws" => RequestKind::WebSocket,
            "sse" => RequestKind::Sse,
            "publish" => RequestKind::Publish,
            _ => RequestKind::Http,
        },
        remote_address: None,
    };
    AuthKey::new(&selector, config_fingerprint.as_deref(), &connection)
        .as_str()
        .to_string()
}

// ── Provenance ────────────────────────────────────────────────────────
//
// Exposed for DIFFERENTIAL CONFORMANCE. A rule that matches too widely is not a
// networking bug, it is an authentication bypass: an internal caller may assert
// any identity. The two implementations must agree on every malformed rule as
// well as every valid one, because the malformed ones are where "interpret
// generously" turns into "trust the internet".

/// Mirrors `matchesRule` in `auth/net.ts`.
#[napi]
pub fn cidr_matches(address: String, rule: String) -> bool {
    gatecast_core::net::matches_rule(&address, &rule)
}

/// Mirrors `normalizeAddress`.
#[napi]
pub fn normalize_address(address: String) -> String {
    gatecast_core::net::normalize_address(&address)
}

// ── Connection gates ──────────────────────────────────────────────────
//
// The two decisions that protect live connections. The publish one is the gate
// 2.x skipped: an unauthenticated POST with any invented UUID fanned out to
// every subscriber of any topic.

/// `ok` | `reject:bad-signature` | `reject:unknown-connection`.
#[napi]
pub fn authorize_callback(
    live_ids: Vec<String>,
    secret: String,
    connection_id: String,
    signature: String,
) -> String {
    use gatecast_core::connections::{
        authorize_callback, CallbackRefusal, Connection, Registry, Transport,
    };

    let mut registry = Registry::new();
    for id in live_ids {
        registry.insert(Connection {
            id,
            transport: Transport::Sse,
            principal: None,
            route: "r".into(),
        });
    }
    match authorize_callback(
        &registry,
        &gatecast_core::messaging::SigningKey::new(secret.into_bytes()),
        &connection_id,
        &signature,
    ) {
        Ok(()) => "ok".into(),
        Err(CallbackRefusal::BadSignature) => "reject:bad-signature".into(),
        Err(CallbackRefusal::UnknownConnection) => "reject:unknown-connection".into(),
    }
}

/// `connection:<id>` | `internal` | `reject:unattributable`.
#[napi]
pub fn authorize_publish(
    live_ids: Vec<String>,
    connection_id: String,
    is_internal: bool,
) -> String {
    use gatecast_core::connections::{authorize_publish, Author, Connection, Registry, Transport};

    let mut registry = Registry::new();
    for id in live_ids {
        registry.insert(Connection {
            id,
            transport: Transport::Sse,
            principal: None,
            route: "r".into(),
        });
    }
    match authorize_publish(&registry, &connection_id, None, is_internal) {
        Ok(Author::Connection { id, .. }) => format!("connection:{id}"),
        Ok(Author::Internal { .. }) => "internal".into(),
        Err(_) => "reject:unattributable".into(),
    }
}

// ── Messaging ─────────────────────────────────────────────────────────

/// HMAC-SHA256 over a connection id, hex-encoded.
///
/// Compared against Node's `createHmac('sha256', key)` directly: this is the
/// authorisation that stops a caller pushing into someone else's socket, so two
/// implementations producing different bytes would mean every callback URL
/// issued by one pipeline is rejected by the other.
#[napi]
pub fn sign_connection(secret: String, connection_id: String) -> String {
    gatecast_core::messaging::SigningKey::new(secret.into_bytes()).sign(&connection_id)
}

#[napi]
pub fn verify_connection(secret: String, connection_id: String, signature: String) -> bool {
    gatecast_core::messaging::SigningKey::new(secret.into_bytes()).verify(&connection_id, &signature)
}

/// Parse a control path as `<kind>:<connectionId>[:<signature>]`, or `None`.
#[napi]
pub fn parse_control_path(url: String, prefix: String) -> Option<String> {
    use gatecast_core::messaging::{parse_control_path, ControlPath};
    match parse_control_path(&url, &prefix) {
        Some(ControlPath::Callback {
            connection_id,
            signature,
        }) => Some(format!("callback:{connection_id}:{signature}")),
        Some(ControlPath::Message { connection_id }) => Some(format!("message:{connection_id}")),
        None => None,
    }
}

// ── RPC ───────────────────────────────────────────────────────────────

/// The `_ref` of a recognised envelope, or `None` when the body is not one.
///
/// The Rust side parses JSON by hand — this crate has no dependencies, which is
/// what lets it build and test with no Node and no network — so agreement with
/// `JSON.parse` is not free and is worth fuzzing.
#[napi]
pub fn rpc_envelope_ref(body: String) -> Option<String> {
    gatecast_core::rpc::parse_envelope(body.as_bytes()).map(|e| e.reference)
}

/// Replay a reserve/release/close script and report the resulting counts.
///
/// Operations: `reserve:<conn>`, `release:<conn>`, `close:<conn>`. Returns
/// `<conn>=<count>` rows, sorted, plus `refused=<n>` — the cap is a stability
/// control, so how many were REFUSED matters as much as who holds slots.
#[napi]
pub fn rpc_replay(script: Vec<String>, max_in_flight: u32) -> Vec<String> {
    use gatecast_core::rpc::{InFlight, RpcLimits};

    let limits = RpcLimits {
        max_in_flight,
        timeout_ms: 1000,
    };
    let mut flight = InFlight::new();
    let mut refused = 0u32;
    let mut seen: Vec<String> = Vec::new();

    for op in &script {
        let mut parts = op.splitn(2, ':');
        let kind = parts.next().unwrap_or("");
        let conn = parts.next().unwrap_or("");
        if !seen.iter().any(|c| c == conn) {
            seen.push(conn.to_string());
        }
        match kind {
            "reserve" => {
                if !flight.reserve(conn, limits) {
                    refused += 1;
                }
            }
            "release" => flight.release(conn),
            "close" => flight.forget(conn),
            _ => {}
        }
    }

    seen.sort();
    let mut rows: Vec<String> = seen
        .iter()
        .map(|c| format!("{}={}", c, flight.count(c)))
        .collect();
    rows.push(format!("refused={refused}"));
    rows
}

// ── Surfaces ──────────────────────────────────────────────────────────

/// Which control endpoints a set of route capabilities requires.
///
/// Derivation is the security property here: an endpoint nothing needs should
/// not be reachable. Serving `publish` and `callback` on a deployment with no
/// route using them is what once made a telemetry hostname an anonymous message
/// bus.
#[napi]
pub fn endpoints_for(messaging: bool, pubsub: bool, browser_tools: Option<bool>) -> Vec<String> {
    gatecast_core::surfaces::endpoints_for(gatecast_core::surfaces::RouteCapabilities { messaging, pubsub, browser_tools: browser_tools == Some(true) })
        .into_iter()
        .map(|e| e.to_string())
        .collect()
}

/// Resolve surfaces, warn, and probe paths — one JSON request, one JSON
/// answer, so the conformance suite compares whole outcomes (errors included)
/// with TypeScript's `resolveSurfaces` / `warnAboutSurfaces` /
/// `isControlPathElsewhere` / `controlEndpointAt`.
///
/// Request: `{proxyPort, defaultName?, capabilities?, surfaces: [{name, port?,
/// prefix?, endpoints?, auth?, tls?, trusted?, proxy?}], probes: [url], pfx}`.
/// `auth` takes every TypeScript selector form.
#[napi]
pub fn surfaces_replay(request: String) -> String {
    use gatecast_core::surfaces::*;
    use serde_json::{json, Value};
    let request: Value = serde_json::from_str(&request).unwrap_or(Value::Null);
    let selector = |v: &Value| -> Option<gatecast_core::auth::AuthSelector> {
        let strings = |a: &Vec<Value>| a.iter().filter_map(|m| m.as_str().map(str::to_string)).collect::<Vec<_>>();
        match v {
            Value::Bool(false) => Some(gatecast_core::auth::AuthSelector::none()),
            Value::String(m) => Some(gatecast_core::auth::AuthSelector::required(m)),
            Value::Array(a) => Some(gatecast_core::auth::AuthSelector { methods: strings(a), required: true }),
            Value::Object(o) => Some(gatecast_core::auth::AuthSelector {
                methods: o.get("methods").and_then(Value::as_array).map(strings).unwrap_or_default(),
                required: o.get("required") != Some(&Value::Bool(false)),
            }),
            _ => None,
        }
    };
    let configs: Vec<SurfaceConfig> = request["surfaces"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|s| SurfaceConfig {
            name: s["name"].as_str().unwrap_or_default().to_string(),
            port: s["port"].as_u64().map(|p| p as u16),
            prefix: s["prefix"].as_str().map(str::to_string),
            endpoints: s["endpoints"].as_array().map(|a| a.iter().filter_map(|e| e.as_str().map(str::to_string)).collect()),
            auth: selector(&s["auth"]),
            tls: s["tls"].as_bool(),
            trusted: s["trusted"].as_bool() == Some(true),
            proxy: s["proxy"].as_bool() == Some(true),
        })
        .collect();
    let capabilities = request["capabilities"].as_object().map(|c| RouteCapabilities {
        messaging: c.get("messaging").and_then(Value::as_bool) == Some(true),
        pubsub: c.get("pubsub").and_then(Value::as_bool) == Some(true),
        browser_tools: c.get("browserTools").and_then(Value::as_bool) == Some(true),
    });
    let proxy_port = request["proxyPort"].as_u64().unwrap_or(0) as u16;
    let input = ResolveSurfacesInput {
        surfaces: &configs,
        proxy_port,
        default_name: request["defaultName"].as_str(),
        capabilities,
    };
    let resolved = match resolve_surfaces(&input) {
        Ok(resolved) => resolved,
        Err(error) => return json!({ "error": error }).to_string(),
    };
    let canonical = |list: &[String]| {
        let mut v = list.to_vec();
        v.sort_by_key(|e| CONTROL_ENDPOINTS.iter().position(|c| c == e));
        v
    };
    let probes: Vec<&str> = request["probes"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let mut elsewhere = serde_json::Map::new();
    let mut at = serde_json::Map::new();
    for probe in probes {
        elsewhere.insert(probe.to_string(), Value::Bool(is_control_path_elsewhere(probe, &resolved, proxy_port)));
        let hits: serde_json::Map<String, Value> = resolved
            .iter()
            .filter_map(|s| control_endpoint_at(probe, s).map(|e| (s.name.clone(), Value::String(e.to_string()))))
            .collect();
        at.insert(probe.to_string(), Value::Object(hits));
    }
    json!({
        "resolved": resolved.iter().map(|s| json!({
            "name": s.name, "port": s.port, "prefix": s.prefix, "tls": s.tls,
            "endpoints": canonical(&s.endpoints),
            "auth": s.auth.as_ref().map(|a| json!({ "methods": a.methods, "required": a.required })),
            "trusted": s.trusted, "proxy": s.proxy, "dedicated": s.dedicated,
        })).collect::<Vec<_>>(),
        "dedicatedPorts": dedicated_ports(&resolved),
        "onProxyPort": surfaces_on(&resolved, proxy_port).iter().map(|s| s.name.clone()).collect::<Vec<_>>(),
        "warnings": warn_about_surfaces(&resolved, request["pfx"].as_str().unwrap_or("")),
        "elsewhere": elsewhere,
        "at": at,
    })
    .to_string()
}

// ── Fan-out ───────────────────────────────────────────────────────────

/// Replay a subscription script and report who a topic reaches.
///
/// Scripted rather than stateful: the conformance suite drives the SAME script
/// through both implementations and compares the result, which keeps the two
/// from drifting through their own separate handles. Operations are
/// `add:<conn>:<pattern>`, `remove:<conn>:<pattern>`, `close:<conn>`.
///
/// Returns subscriber ids, sorted, with `sender` excluded.
#[napi]
pub fn fanout_replay(script: Vec<String>, topic: String, sender: Option<String>) -> Vec<String> {
    let mut index = gatecast_core::fanout::SubscriptionIndex::new();
    for op in &script {
        let parts: Vec<&str> = op.splitn(3, ':').collect();
        match parts.as_slice() {
            ["add", conn, pattern] => index.add(conn, pattern),
            ["remove", conn, pattern] => index.remove(conn, pattern),
            ["close", conn] => index.remove_connection(conn),
            _ => {}
        }
    }
    gatecast_core::fanout::recipients(&index, &topic, sender.as_deref())
}

/// Invariant 4: should a broadcast message be delivered locally?
#[napi]
pub fn accept_broadcast(envelope_source: Option<String>, instance_id: String) -> bool {
    gatecast_core::fanout::accept_broadcast(envelope_source.as_deref(), &instance_id)
}

// ── mTLS decisions ────────────────────────────────────────────────────

/// Mirrors the private `field` helper in `auth/plugins/mtls.ts`.
#[napi]
pub fn dn_field(distinguished_name: String, key: String) -> Option<String> {
    gatecast_core::mtls::dn_field(&distinguished_name, &key)
}

/// The accept/reject decision, flattened for comparison.
///
/// Returns the principal id on success, or `reject:<reason>` — so the suite
/// compares WHY a certificate was refused, not merely that it was. A forwarded
/// certificate rejected for failing an allowlist instead of for arriving on an
/// untrusted surface would be the right answer for the wrong reason, and the
/// wrong reason is what a log would show during an incident.
#[napi]
// Flat argument list on purpose: this mirrors the JavaScript call
// signature one-for-one. Grouping into a struct would change the ABI the
// conformance suite compares against, to satisfy a lint about ergonomics
// that does not apply to a binding.
#[allow(clippy::too_many_arguments)]
pub fn mtls_accept(
    subject: String,
    issuer: String,
    fingerprint: String,
    subject_alt_name: Option<String>,
    source: String,
    principal_from: Option<String>,
    allowed_subjects: Vec<String>,
    allowed_issuers: Vec<String>,
    surface_trusted: bool,
) -> String {
    use gatecast_core::mtls::{
        accept, CertificateIdentity, CertificateSource, MtlsConfig, PrincipalFrom, Rejection,
    };

    let identity = CertificateIdentity {
        subject,
        issuer,
        fingerprint,
        subject_alt_name,
        source: if source == "header" {
            CertificateSource::Header
        } else {
            CertificateSource::Socket
        },
    };
    let config = MtlsConfig {
        principal_from: PrincipalFrom::parse(principal_from.as_deref()),
        allowed_subjects,
        allowed_issuers,
    };

    match accept(&identity, &config, surface_trusted) {
        Ok(p) => p.id,
        Err(Rejection::UntrustedSource) => "reject:untrusted-source".to_string(),
        Err(Rejection::SubjectNotAllowed { .. }) => "reject:subject".to_string(),
        Err(Rejection::IssuerNotAllowed { .. }) => "reject:issuer".to_string(),
    }
}

// ── Shared constants ──────────────────────────────────────────────────

/// Every constant both implementations are supposed to agree on, as JSON.
///
/// ⚠ These are the values a binding never takes as an ARGUMENT, which is
/// exactly why they need their own comparison. Mutation testing caught this:
/// adding `query` to the Rust default token sources passed a 330-case
/// differential suite untouched, because every test passed the TypeScript
/// defaults to both sides and the Rust ones were never called.
///
/// A differential test only covers what it actually calls. Returned as one blob
/// so a constant added here without a matching assertion shows up as an extra
/// key rather than as silence.
#[napi]
pub fn shared_constants() -> String {
    let private_ranges: Vec<&str> = gatecast_core::net::PRIVATE_RANGES.to_vec();
    let all: Vec<&str> = gatecast_core::token::ALL_TOKEN_SOURCES
        .iter()
        .map(|s| s.as_str())
        .collect();
    let defaults: Vec<&str> = gatecast_core::token::DEFAULT_TOKEN_SOURCES
        .iter()
        .map(|s| s.as_str())
        .collect();

    // Hand-built rather than pulling in serde for seven values.
    let quote = |items: &[&str]| {
        items
            .iter()
            .map(|i| format!("\"{i}\""))
            .collect::<Vec<_>>()
            .join(",")
    };
    format!(
        concat!(
            "{{\"abiVersion\":{},",
            "\"privateRanges\":[{}],",
            "\"allTokenSources\":[{}],",
            "\"defaultTokenSources\":[{}],",
            "\"defaultCookieName\":\"{}\",",
            "\"defaultQueryParam\":\"{}\",",
            "\"defaultHeaderName\":\"{}\"}}"
        ),
        gatecast_core::ABI_VERSION,
        quote(&private_ranges),
        quote(&all),
        quote(&defaults),
        gatecast_core::token::DEFAULT_COOKIE_NAME,
        gatecast_core::token::DEFAULT_QUERY_PARAM,
        gatecast_core::token::DEFAULT_HEADER_NAME,
    )
}

// ── Token extraction ──────────────────────────────────────────────────
//
// Exposed for DIFFERENTIAL CONFORMANCE. The two implementations are built on
// entirely different primitives — TypeScript on `URLSearchParams`, a regex and
// `decodeURIComponent`, this one hand-rolled — so agreement is evidence rather
// than a shared bug. Which transport a credential may arrive on, and which wins
// when two are present, are both security decisions.

/// The Rust defaults, so the conformance suite can compare the CONSTANTS.
///
/// Added after mutation testing found the hole: `extract_token` takes an
/// explicit allowlist, so a test that passes the TypeScript defaults to both
/// sides never exercises the Rust ones. Flipping `query` into the Rust default
/// — the credential-leaking change this module exists to prevent — passed the
/// suite untouched. A differential test only covers what it actually calls.
#[napi]
pub fn default_token_sources() -> Vec<String> {
    gatecast_core::token::DEFAULT_TOKEN_SOURCES
        .iter()
        .map(|s| s.as_str().to_string())
        .collect()
}

/// Evaluation order, which decides which credential wins when two are present.
#[napi]
pub fn all_token_sources() -> Vec<String> {
    gatecast_core::token::ALL_TOKEN_SOURCES
        .iter()
        .map(|s| s.as_str().to_string())
        .collect()
}

#[napi(object)]
pub struct ExtractedTokenJs {
    pub token: String,
    pub source: String,
}

#[napi]
// Flat argument list on purpose: this mirrors the JavaScript call
// signature one-for-one. Grouping into a struct would change the ABI the
// conformance suite compares against, to satisfy a lint about ergonomics
// that does not apply to a binding.
#[allow(clippy::too_many_arguments)]
pub fn extract_token(
    url: String,
    header_names: Vec<String>,
    header_values: Vec<String>,
    allow: Vec<String>,
    cookie_name: String,
    query_param: String,
    header_name: String,
    subprotocol_prefix: String,
) -> Option<ExtractedTokenJs> {
    use gatecast_core::token::{extract_token, TokenOptions, TokenRequest};

    let headers: Vec<(String, String)> = header_names
        .into_iter()
        .map(|n| n.to_ascii_lowercase())
        .zip(header_values)
        .collect();
    let request = TokenRequest {
        url: &url,
        headers: &headers,
    };

    let allow_refs: Vec<&str> = allow.iter().map(|s| s.as_str()).collect();
    let sources = gatecast_core::token::parse_token_sources(&allow_refs);

    let options = TokenOptions {
        allow: &sources,
        cookie_name: &cookie_name,
        query_param: &query_param,
        header_name: &header_name,
        subprotocol_prefix: &subprotocol_prefix,
    };

    extract_token(&request, &options).map(|e| ExtractedTokenJs {
        token: e.token,
        source: e.source.as_str().to_string(),
    })
}

// ── Descriptor-driven transcoding ─────────────────────────────────────

/// REST JSON ↔ protobuf, reading a `FileDescriptorSet`.
///
/// Exposed so the differential conformance test can encode the SAME JSON
/// through both engines and compare bytes. Two independent implementations of
/// the canonical proto3 JSON mapping agreeing is the only evidence that either
/// is right — the same reasoning as the glob oracle, applied where a divergence
/// would corrupt payloads rather than mis-route them.
#[napi(js_name = "DescriptorCodecNative")]
pub struct DescriptorCodecNative {
    inner: gatecast_codec::Codec,
}

#[napi]
impl DescriptorCodecNative {
    #[napi(constructor)]
    pub fn new(descriptor_set: napi::bindgen_prelude::Buffer) -> napi::Result<Self> {
        let inner = gatecast_codec::Codec::from_descriptor_set(&descriptor_set)
            .map_err(|err| napi::Error::from_reason(err.to_string()))?;
        Ok(DescriptorCodecNative { inner })
    }

    /// REST JSON → protobuf wire bytes.
    #[napi]
    pub fn encode(
        &self,
        type_name: String,
        json: String,
    ) -> napi::Result<napi::bindgen_prelude::Buffer> {
        self.inner
            .encode(&type_name, &json)
            .map(Into::into)
            .map_err(|err| napi::Error::from_reason(err.to_string()))
    }

    /// protobuf wire bytes → REST JSON.
    #[napi]
    pub fn decode(
        &self,
        type_name: String,
        bytes: napi::bindgen_prelude::Buffer,
    ) -> napi::Result<String> {
        self.inner
            .decode(&type_name, &bytes)
            .map_err(|err| napi::Error::from_reason(err.to_string()))
    }

    /// Every message type the descriptor set defines.
    #[napi]
    pub fn message_names(&self) -> Vec<String> {
        self.inner.message_names()
    }
}

/// OIDC verification, for the differential suite.
///
/// Returns `ok:<principal id>` or `reject:<reason>`, so the conformance test can
/// compare a VERDICT against what `jose` concludes for the same token — which is
/// the only comparison that matters for a verifier. `now_secs` is a parameter
/// rather than the wall clock so the two sides judge expiry against the same
/// instant; taking it from the system would make the suite time-dependent and,
/// worse, occasionally green by luck.
#[napi]
pub fn oidc_verify(
    token: String,
    jwks_json: String,
    issuer: Option<String>,
    audience: Option<String>,
    user_claim: Option<String>,
    leeway_secs: u32,
    now_secs: i64,
) -> String {
    use gatecast_core::oidc::{verify, OidcPolicy};

    let policy = OidcPolicy {
        issuer,
        audience,
        user_claim: user_claim.unwrap_or_else(|| "uid".to_string()),
        leeway_secs: u64::from(leeway_secs),
    };
    match verify(&token, &jwks_json, &policy, now_secs.max(0) as u64) {
        Ok(principal) => format!("ok:{}", principal.id),
        Err(rejection) => format!("reject:{rejection}"),
    }
}

/// `gatecast_core::oidc::verify_signed`, for the `signed` conformance suite —
/// `now_secs` supplied for the same reason as `oidc_verify`.
#[napi]
pub fn signed_verify(
    token: String,
    jwks_json: String,
    audience: String,
    max_lifetime_secs: u32,
    leeway_secs: u32,
    now_secs: i64,
) -> String {
    use gatecast_core::oidc::{verify_signed, SignedPolicy};
    let policy = SignedPolicy {
        audience,
        max_lifetime_secs: u64::from(max_lifetime_secs),
        leeway_secs: u64::from(leeway_secs),
        user_claim: None,
    };
    match verify_signed(&token, &jwks_json, &policy, now_secs.max(0) as u64) {
        Ok(principal) => format!("ok:{}", principal.id),
        Err(rejection) => format!("reject:{rejection}"),
    }
}

// ── Peer mesh + STUN — conformance surface ──────────────────────────────
//
// Exposed so `test/conformance/{stun,peer-mesh}.conformance.test.ts` can hold
// the Rust decisions against their TypeScript twins. The TypeScript pipeline
// does not call these at runtime: connections and pub-sub run in JavaScript
// (`STAGE_IMPLEMENTED`), and gatecast-server uses gatecast-core directly.

/// `gatecast_core::stun::binding_response` — null when no response is due.
#[napi]
pub fn stun_binding_response(
    request: napi::bindgen_prelude::Buffer,
    address: String,
    port: u32,
) -> Option<napi::bindgen_prelude::Buffer> {
    let ip: std::net::IpAddr = address.parse().ok()?;
    let port = u16::try_from(port).ok()?;
    gatecast_core::stun::binding_response(&request, ip, port).map(napi::bindgen_prelude::Buffer::from)
}

#[napi]
pub fn peer_validate_signal(
    topic: String,
    signal_type: Option<String>,
    to_is_valid: bool,
    data_bytes: u32,
    max_bytes: u32,
) -> bool {
    gatecast_core::peer_mesh::validate_signal(
        &topic,
        signal_type.as_deref(),
        to_is_valid,
        data_bytes as usize,
        max_bytes as usize,
    )
}

/// "writer" | "reader" | "refused"
#[napi]
pub fn peer_join_outcome(allowed: bool, unavailable: bool) -> String {
    gatecast_core::peer_mesh::join_outcome(allowed, unavailable)
        .as_str()
        .to_string()
}

#[napi]
pub fn peer_signal_eligible(
    recipient: String,
    is_member: bool,
    from: String,
    to: Option<String>,
) -> bool {
    gatecast_core::peer_mesh::signal_eligible(&recipient, is_member, &from, to.as_deref())
}

#[napi]
pub fn peer_may_send(signal_type: String, writer: bool) -> bool {
    gatecast_core::peer_mesh::may_send(&signal_type, writer)
}

/// The candidate policy's name as parsed: `"all" | "lan" | "private" | "none"`, or null for an unknown one.
#[napi]
pub fn peer_candidate_policy(policy: String) -> Option<String> {
    gatecast_core::peer_mesh::CandidatePolicy::parse(&policy).map(|p| p.as_str().to_string())
}

#[napi]
pub fn peer_is_private_address(address: String) -> bool {
    gatecast_core::peer_mesh::is_private_address(&address)
}

/// Whether `policy` (a known name) allows the ICE `candidate` line.
#[napi]
pub fn peer_candidate_allowed(policy: String, candidate: String) -> napi::Result<bool> {
    let policy = gatecast_core::peer_mesh::CandidatePolicy::parse(&policy)
        .ok_or_else(|| napi::Error::from_reason(format!("unknown candidate policy {policy:?}")))?;
    Ok(gatecast_core::peer_mesh::candidate_allowed(policy, &candidate))
}

/// Whether a signal of `signal_type` with `data_json` (JSON; absent: no data) stays within `policy`.
#[napi]
pub fn peer_signal_within_candidates(policy: String, signal_type: String, data_json: Option<String>) -> napi::Result<bool> {
    let policy = gatecast_core::peer_mesh::CandidatePolicy::parse(&policy)
        .ok_or_else(|| napi::Error::from_reason(format!("unknown candidate policy {policy:?}")))?;
    let data = data_json.as_deref().and_then(gatecast_core::json::parse);
    Ok(gatecast_core::peer_mesh::signal_within_candidates(policy, &signal_type, data.as_ref()))
}

// ── Messaging rules — conformance surface (gatecast_core::messaging_rules) ─────

/// Replay a script of cache operations; one JSON result per op.
///   {"op":"get","key","now"}                                → {"hit": <decision>|null}
///   {"op":"store","key","decision","ttl"?,"unavailable","now"} → {"size": n}
///   {"op":"forget","principal"?}                            → {"forgot": n}
#[napi]
pub fn messaging_decision_replay(capacity: u32, ops: Vec<String>) -> Vec<String> {
    use gatecast_core::json::{parse, Value};
    use gatecast_core::messaging_rules::TopicDecisionCache;
    let mut cache: TopicDecisionCache<String> = TopicDecisionCache::new(capacity as usize);
    let num = |v: Option<&Value>| match v {
        Some(Value::Number(n)) => n.parse::<f64>().ok().map(|f| f as u64),
        _ => None,
    };
    let text = |v: Option<&Value>| match v {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    };
    ops.iter()
        .map(|op| {
            let Some(parsed) = parse(op) else {
                return r#"{"error":"bad op"}"#.to_string();
            };
            let Some(o) = parsed.as_object() else {
                return r#"{"error":"bad op"}"#.to_string();
            };
            let mut out = gatecast_core::json::Map::new();
            match text(o.get("op")).as_deref() {
                Some("get") => {
                    let hit = cache.get(
                        &text(o.get("key")).unwrap_or_default(),
                        num(o.get("now")).unwrap_or(0),
                    );
                    out.insert(
                        "hit".to_string(),
                        hit.map(Value::String).unwrap_or(Value::Null),
                    );
                }
                Some("store") => {
                    cache.store(
                        &text(o.get("key")).unwrap_or_default(),
                        text(o.get("decision")).unwrap_or_default(),
                        num(o.get("ttl")),
                        o.get("unavailable") == Some(&Value::Bool(true)),
                        num(o.get("now")).unwrap_or(0),
                    );
                    out.insert("size".to_string(), Value::Number(cache.len().to_string()));
                }
                Some("forget") => {
                    let n = cache.forget(text(o.get("principal")).as_deref());
                    out.insert("forgot".to_string(), Value::Number(n.to_string()));
                }
                _ => return r#"{"error":"bad op"}"#.to_string(),
            }
            Value::Object(out).to_string()
        })
        .collect()
}

#[napi]
pub fn messaging_decision_key(
    principal_id: Option<String>,
    action: String,
    topic: String,
) -> String {
    gatecast_core::messaging_rules::decision_key(principal_id.as_deref(), &action, &topic)
}

/// `{"data": "Forbidden"|"Unavailable", "retryAfterMs"?: n}`
#[napi]
pub fn messaging_refusal(unavailable: bool, retry_after_ms: Option<u32>) -> String {
    use gatecast_core::json::Value;
    let (data, retry) =
        gatecast_core::messaging_rules::refusal_data(unavailable, retry_after_ms.map(u64::from));
    let mut out = gatecast_core::json::Map::new();
    out.insert("data".to_string(), Value::String(data.to_string()));
    if let Some(r) = retry {
        out.insert("retryAfterMs".to_string(), Value::Number(r.to_string()));
    }
    Value::Object(out).to_string()
}

/// The stamped message as JSON, or null when `message_json` is not an object.
#[napi]
pub fn messaging_stamp_publish(
    message_json: String,
    topic: String,
    principal_id: Option<String>,
) -> Option<String> {
    let parsed = gatecast_core::json::parse(&message_json)?;
    let object = parsed.as_object()?;
    let stamped = gatecast_core::messaging_rules::stamp_publish(object, &topic, principal_id.as_deref());
    Some(gatecast_core::json::Value::Object(stamped).to_string())
}

#[napi]
pub fn messaging_reauth_allowed(current_id: Option<String>, new_id: String) -> bool {
    gatecast_core::messaging_rules::reauth_allowed(current_id.as_deref(), &new_id)
}

#[napi]
pub fn messaging_revokes_subscription(patterns: Vec<String>, subscribed: String) -> bool {
    gatecast_core::messaging_rules::revokes_subscription(&patterns, &subscribed)
}

#[napi]
pub fn messaging_expires_at_ms(claims_json: String) -> Option<f64> {
    gatecast_core::messaging_rules::expires_at_ms(&claims_json).map(|ms| ms as f64)
}

/// `gatecast_core::origins` — does the allowlist admit this Origin header?
#[napi]
pub fn origin_allows(rules: Vec<String>, required: bool, origin: Option<String>) -> bool {
    gatecast_core::origins::OriginPolicy::new(&rules, required).allows(origin.as_deref())
}

/// `gatecast_core::net::internal_principal` — the `internal` auth method. JSON
/// `{"id","internal":true,"claims"}`, or null when provenance is not proved.
#[napi]
pub fn internal_principal(
    surface: String,
    trusted: bool,
    remote_address: Option<String>,
    cidrs: Vec<String>,
    principal_header: Option<String>,
    claims_header: Option<String>,
) -> Option<String> {
    let found = gatecast_core::net::internal_principal(
        &surface,
        trusted,
        remote_address.as_deref(),
        &cidrs,
        principal_header.as_deref(),
        claims_header.as_deref(),
    )?;
    let id = gatecast_core::json::Value::String(found.id).to_string();
    Some(format!(
        r#"{{"id":{id},"internal":true,"claims":{}}}"#,
        found.claims
    ))
}

/// `gatecast_core::rpc::response_frame` — `rpcResponseFrame`. `headers` is JSON.
#[napi]
pub fn rpc_response_frame(reference: String, status: u32, headers: String, body: napi::bindgen_prelude::Buffer) -> String {
    let headers = gatecast_core::json::parse(&headers).unwrap_or(gatecast_core::json::Value::Null);
    gatecast_core::rpc::response_frame(&reference, status as u16, &headers, &body)
}

/// `gatecast_core::rpc::error_frame` — `rpcErrorFrame`.
#[napi]
pub fn rpc_error_frame(reference: String, status: u32, message: String) -> String {
    gatecast_core::rpc::error_frame(&reference, status as u16, &message)
}

/// `gatecast_core::rpc::format_for_push` — `formatResponseForPush`.
#[napi]
pub fn format_response_for_push(content_type: Option<String>, body: napi::bindgen_prelude::Buffer) -> String {
    gatecast_core::rpc::format_for_push(content_type.as_deref(), &body)
}

/// `gatecast_core::telemetry::INSTRUMENTS` as JSON — `[{key, name, kind, description, unit}]`.
#[napi]
pub fn telemetry_instruments() -> String {
    use gatecast_core::json::Value;
    Value::Array(
        gatecast_core::telemetry::INSTRUMENTS
            .iter()
            .map(|s| {
                let mut o = gatecast_core::json::Map::new();
                o.insert("key".to_string(), Value::String(s.key.into()));
                o.insert("name".to_string(), Value::String(s.name.into()));
                o.insert("kind".to_string(), Value::String(s.kind.as_str().into()));
                o.insert("description".to_string(), Value::String(s.description.into()));
                o.insert("unit".to_string(), s.unit.map(|u| Value::String(u.into())).unwrap_or(Value::Null));
                Value::Object(o)
            })
            .collect(),
    )
    .to_string()
}

/// `gatecast_core::telemetry::route_type` — `classifyRoute`.
#[napi]
pub fn telemetry_route_type(url: String, is_sse: bool, prefix: String, endpoints: Vec<String>) -> String {
    gatecast_core::telemetry::route_type(&url, is_sse, &prefix, &endpoints).to_string()
}

/// `gatecast_proxy::mtls::identity_from_header` — a forwarded certificate as Node's
/// `X509Certificate` renders it: JSON `{subject, issuer, fingerprint,
/// subjectAltName}`, or null.
#[napi]
pub fn mtls_identity_from_header(raw: String) -> Option<String> {
    use gatecast_core::json::Value;
    let id = gatecast_proxy::mtls::identity_from_header(&raw)?;
    let mut o = gatecast_core::json::Map::new();
    o.insert("subject".to_string(), Value::String(id.subject));
    o.insert("issuer".to_string(), Value::String(id.issuer));
    o.insert("fingerprint".to_string(), Value::String(id.fingerprint));
    o.insert("subjectAltName".to_string(), id.subject_alt_name.map(Value::String).unwrap_or(Value::Null));
    Some(Value::Object(o).to_string())
}

/// `gatecast_core::reconfigure` over a sequence of requests (JSON array), with one
/// `Overrides` across them — `[{ok: body} | {error}]` per step.
#[napi]
pub fn reconfigure_replay(requests: String, known: Vec<String>) -> String {
    use gatecast_core::json::Value;
    let mut overrides = gatecast_core::reconfigure::Overrides::default();
    let steps = match gatecast_core::json::parse(&requests) {
        Some(Value::Array(steps)) => steps,
        _ => Vec::new(),
    };
    Value::Array(
        steps
            .iter()
            .map(|request| {
                let mut o = gatecast_core::json::Map::new();
                match gatecast_core::reconfigure::reconfigure(request, &known, &mut overrides) {
                    Ok((_, body)) => o.insert("ok".to_string(), body),
                    Err(why) => o.insert("error".to_string(), Value::String(why)),
                };
                Value::Object(o)
            })
            .collect(),
    )
    .to_string()
}
