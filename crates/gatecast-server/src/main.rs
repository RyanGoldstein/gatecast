//! `gatecast-server` — the standalone Rust proxy.
//!
//! Serves HTTP/1.1 and HTTP/2 over TCP, and HTTP/3 over QUIC when TLS material
//! is supplied. No Node, no N-API, no JavaScript hooks: this is the Rust path
//! runnable on its own, so it can be measured as a whole rather than inferred
//! from microbenchmarks of its parts.
//!
//! Configuration is environment-only, matching how the host application is configured:
//!
//!   BACKEND          required — `host:port`, the fallback for a route naming none
//!   PORT             TCP listener port for HTTP/1.1 + HTTP/2 (default 3000)
//!
//! Policy (all optional; with none of them set this is a plain forwarder):
//!
//!   ROUTES               JSON array — see `gatecast_core::config::parse_routes`
//!   BACKENDS             JSON object, name → `host:port`
//!   ALLOW_PATHS          comma-separated; a COMPLETE inventory once non-empty
//!   DENY_PATHS           comma-separated; beats ALLOW_PATHS
//!   DISABLED_PATH_STATUS status for a refused path (default 404)
//!   AUTH_PATHS           paths that must authenticate
//!   PUBLIC_PATHS         paths exempt from the default scheme
//!   DEFAULT_AUTH         server-wide scheme for routes naming none
//!   CONTROL_PREFIX       default `/_`
//!   CONTROL_ENDPOINTS    comma-separated; which this listener hosts
//!   INTERNAL_CIDRS       peer networks treated as internal; `private` expands
//!                        to loopback + RFC1918. Empty trusts nothing.
//!   CONTROL_AUTH         comma-separated methods (`internal`, `oidc`) the
//!                        control endpoints require — a surface's `auth`
//!   SURFACE_TRUSTED      `true` if this listener is unreachable from the
//!                        public internet. ⚠ A whole-surface statement — set it
//!                        only for a listener the outside world cannot reach.
//!   PLUGINS_DIR          the plugins folder: `.wasm` components routes name in
//!                        `plugins` (docs/PLUGINS.md); `pluginsDir` in a file
//!   PLUGIN_MEMORY_BYTES  PLUGIN_TIMEOUT_MS  PLUGIN_INSTANCES  PLUGIN_ALLOW_HTTP
//!                        the sandbox — `pluginLimits` in a file
//! Authentication (oidc). ⚠ Without JWKS_URI, a route declaring `auth` is
//! REFUSED with 501 rather than served unchecked — the capability exists only
//! when it is configured.
//!
//!   JWKS_URI             JWKS endpoint. ⚠ **Activates authentication.** HTTPS,
//!                        or loopback for local development; keys fetched over
//!                        plain HTTP can be substituted by anyone on the path.
//!   JWT_ISSUER           required `iss`. ⚠ Unset accepts ANY issuer whose key
//!                        is in this JWKS — warned about at startup.
//!   JWT_AUDIENCE         required `aud`; unset is unchecked
//!   JWT_USER_CLAIM       claim holding the principal id (default `uid`)
//!   JWT_LEEWAY_SECS      clock skew allowance (default 60)
//!   JWT_TOKEN_SOURCES    comma-separated; default excludes `query`, because a
//!                        token in a URL reaches access logs and Referer headers
//!   JWT_COOKIE           cookie name        (default `access_token`)
//!   JWT_QUERY_PARAM      query parameter    (default `access_token`)
//!   JWT_HEADER           custom header      (default `x-access-token`)
//!   JWT_SUBPROTOCOL_PREFIX  WebSocket subprotocol (default `bearer.`, as TypeScript)
//!   JWKS_CACHE_MAX_AGE_SECS  how long a fetched key set is fresh (600)
//!   JWKS_COOLDOWN_SECS   ⚠ shortest interval between fetches triggered by an
//!                        unknown `kid`. Bounds the amplifier: unknown kids are
//!                        free for an attacker to generate (30)
//!
//!   WS_MAX_FRAME_BYTES   per-frame cap for WebSocket connections (1 MiB)
//!   WS_MAX_MESSAGE_BYTES cap on a reassembled message (8 MiB). ⚠ Both are far
//!                        stricter than the TypeScript pipeline, whose `ws`
//!                        default is 100 MiB — a route that genuinely sends
//!                        larger messages must raise these or its clients are
//!                        closed with 1009.
//!
//! ⚠ Malformed policy configuration REFUSES TO START. A proxy that silently
//! dropped an unparseable `DENY_PATHS` would come up green with the rule gone,
//! and that rule is the kill switch.
//!   H3_PORT          UDP port for HTTP/3: advertised in Alt-Svc, and bound
//!                    unless H3_BIND_PORT is set. Requires TLS_CERT/TLS_KEY.
//!   H3_BIND_PORT     UDP port bound when a load balancer maps ports (H3_PORT
//!                    is then only advertised) — TypeScript's `http3BindPort`.
//!   QUIC_SERVER_ID   Behind an AWS NLB's QUIC listener: the target's server ID
//!                    (base64 or 0x + 16 hex); AWS_LBC_QUIC_SERVER_ID (set by the
//!                    AWS Load Balancer Controller) when this is unset.
//!   QUIC_CONFIG_ROTATION  The QUIC-LB config rotation, 0–6 (default 0).
//!   TLS_CERT         PEM certificate chain (inline, or a path)
//!   TLS_KEY          PEM private key (PKCS#8; inline, or a path)
//!   TLS_TCP          true: TLS_CERT/TLS_KEY secure the TCP listener too. Off by
//!                    default — TCP usually sits behind a TLS-terminating load
//!                    balancer. Without it they secure only QUIC.
//!   ALT_SVC_MAX_AGE  seconds clients may cache the H3 advertisement (86400)
//!   STUN_PORT        a STUN listener (RFC 5389 Binding) on this UDP port
//!   STRIP_PREFIX     a path prefix removed before forwarding
//!
//! Telemetry, in both modes (`gatecast_proxy::otel`, docs/OTEL.md): OTLP/HTTP export when
//! OTEL_EXPORTER_OTLP_ENDPOINT (or …_METRICS_ENDPOINT / …_TRACES_ENDPOINT) is
//! set, with OTEL_EXPORTER_OTLP_HEADERS, OTEL_METRIC_EXPORT_INTERVAL and
//! OTEL_SERVICE_NAME; off otherwise. Startup says which.
//!
//! The peer transport (docs/PEER-TRANSPORT.md) — instances connected to each other, no
//! broker. Chosen by name only; a configuration it cannot run REFUSES TO START:
//!
//!   PUBSUB_PLUGIN=peer
//!   PEER_URLS            comma-separated base URLs of other instances
//!   PEER_DNS             a base URL whose host name resolves to every instance
//!                        (a headless Service); each address is dialed on its port
//!   PEER_SECRET          shared secret, at least 16 characters — proves both ends
//!   PEER_RESOLVE_INTERVAL_MS  how often PEER_DNS is resolved again (10000)
//!   PEER_CIDRS           networks peers connect from; default INTERNAL_CIDRS.
//!                        Needed unless the surface hosting `callback` is trusted.
//!   PEER_QUEUE_MESSAGES  per-peer queue bound in messages (10000)
//!   PEER_QUEUE_BYTES     per-peer queue bound in bytes (16 MiB)
//!
//! Peers connect to `{CONTROL_PREFIX}/peer` on the listener hosting `callback`.
//!
//! Gossip (docs/GOSSIP.md) — the cluster's membership and failure detection by
//! SWIM over unicast UDP. Off unless one of these is set; it turns the cluster
//! on. Open the UDP port between instances (multicast is not needed):
//!
//!   GOSSIP_SEEDS         required — comma-separated host[:port]: a DNS name
//!                        resolving to every instance, or a few instances
//!   GOSSIP_PORT          the UDP port (7946; 0 picks a free one)
//!   GOSSIP_SECRET        the fleet secret, at least 16 characters (default PEER_SECRET)
//!   GOSSIP_CIDRS         networks datagrams are accepted from (default INTERNAL_CIDRS)
//!   GOSSIP_INTERVAL_MS   the protocol period (1000)

mod config;
mod telemetry;

use std::sync::Arc;

use std::collections::HashMap;

use gatecast_core::config::{build_policy, parse_backends, RawConfig};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
#[cfg(feature = "http3")]
use gatecast_proxy::{H3Proxy, Http3Server};

/// A route's `transcode` block: `{ "spec": "<path to OpenAPI JSON>", "expose":
/// "grpc" | "rest", "packageName"?, "serviceName"?, "maxBodyBytes"? }`.
fn compile_route_transcode(route: &str, option: &serde_json::Value) -> Result<gatecast_proxy::transcode::RouteTranscode, String> {
    let field = |name: &str| option.get(name).and_then(|v| v.as_str()).map(str::to_string);
    let expose = match field("expose").as_deref() {
        Some("grpc") => gatecast_proxy::transcode::Expose::Grpc,
        Some("rest") => gatecast_proxy::transcode::Expose::Rest,
        _ => return Err(format!("route {route}: transcode.expose must be \"grpc\" or \"rest\"")),
    };
    let path = field("spec").ok_or_else(|| format!("route {route}: transcode.spec (a path to an OpenAPI JSON file) is required"))?;
    let spec = std::fs::read_to_string(&path).map_err(|e| format!("route {route}: transcode.spec {path}: {e}"))?;
    let max_body = option.get("maxBodyBytes").and_then(|v| v.as_u64()).map(|n| n as usize);
    gatecast_proxy::transcode::compile_transcode(route, &spec, field("packageName"), field("serviceName"), max_body).map(|t| t.with_expose(expose))
}

fn env(name: &str) -> Option<String> {
    // Empty must mean unset. A rendered config Secret carries a key for every
    // declared knob, so an unconfigured one arrives as "" — and treating that as
    // a value is how `PUBSUB_PLUGIN=""` once silently disabled every transport.
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Some(value),
        _ => None,
    }
}

fn env_u16(name: &str, default: u16) -> u16 {
    env(name).and_then(|v| v.parse().ok()).unwrap_or(default)
}

#[cfg_attr(not(feature = "http3"), allow(dead_code))]
type TlsMaterial = (
    Vec<rustls::pki_types::CertificateDer<'static>>,
    rustls::pki_types::PrivateKeyDer<'static>,
);

/// Parse PEM material, whatever supplied it.
///
/// ⚠ Shared by the env path and the `--config` path deliberately. When only the
/// env path could load TLS, a config file's `tls` block parsed, validated, and
/// was then silently ignored — the JSON path served plaintext while its
/// configuration said otherwise, which is the worst way to be wrong about TLS.
#[cfg_attr(not(feature = "http3"), allow(dead_code))]
fn parse_tls(cert_pem: &str, key_pem: &str, source: &str) -> Option<TlsMaterial> {
    let certs = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let key = rustls_pemfile::private_key(&mut key_pem.as_bytes()).ok()??;

    if certs.is_empty() {
        gatecast_core::dp_error!("gatecast-server: {source} contained no certificates");
        return None;
    }
    Some((certs, key))
}

/// The QUIC-LB connection IDs a server ID asks for (`docs/HTTP3.md` "Behind an
/// AWS NLB"); a bad ID or rotation refuses to start, naming it.
#[cfg(feature = "http3")]
fn quic_options(server_id: Option<&str>, rotation: Option<u8>, source: &str) -> gatecast_http3::Http3Options {
    let Some(id) = server_id.filter(|id| !id.trim().is_empty()) else { return gatecast_http3::Http3Options::default() };
    match gatecast_http3::QuicLb::parse_server_id(id).and_then(|sid| gatecast_http3::QuicLb::new(sid, rotation.unwrap_or(0))) {
        Ok(lb) => {
            gatecast_core::dp_info!("gatecast-server:   QUIC connection IDs carry server ID 0x{} ({source})", lb.server_id.iter().map(|b| format!("{b:02x}")).collect::<String>());
            gatecast_http3::Http3Options { quic_lb: Some(lb) }
        }
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {source}: {why}");
            std::process::exit(2);
        }
    }
}

/// A renewed certificate reaches the QUIC listener: through the TCP config's
/// reload when TCP has TLS, else through a watcher of its own (the material
/// secures only QUIC). ⇄ TypeScript `watchTlsFiles` for the QUIC listener.
#[cfg(feature = "http3")]
fn follow_renewals(tcp: Option<&Arc<gatecast_proxy::tls::ReloadingTls>>, cert: &str, key: &str, h3: &Http3Server) {
    let reloading = match tcp {
        Some(reloading) => Arc::clone(reloading),
        None => match gatecast_proxy::tls::ReloadingTls::new(gatecast_proxy::tls::TlsOptions { cert: cert.to_string(), key: key.to_string(), client_ca: Vec::new(), client_cert: None, alpn: None }) {
            Ok(reloading) => {
                reloading.watch(gatecast_proxy::tls::RELOAD_INTERVAL);
                // Watched for the life of the process: `watch` holds only a weak reference.
                Box::leak(Box::new(Arc::clone(&reloading)));
                reloading
            }
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: HTTP/3 certificate renewals will not be followed — {why}");
                return;
            }
        },
    };
    let certificates = h3.certificate_handle();
    reloading.follow(Box::new(move |cert, key| {
        let (certs, key) = parse_tls(cert, key, "renewed certificate").ok_or("the renewed certificate is not valid PEM")?;
        certificates.set(certs, key).map_err(|e| e.to_string())
    }));
}

#[cfg_attr(not(feature = "http3"), allow(dead_code))]
fn load_tls() -> Option<TlsMaterial> {
    let read = |name: &str| env(name).and_then(|v| gatecast_proxy::tls::read_pem(&v).ok());
    parse_tls(&read("TLS_CERT")?, &read("TLS_KEY")?, "TLS_CERT")
}

/// The control plane, built ONE way for both startup paths.
///
/// ⚠ The `--config` path used to build none at all: its `control.endpoints`
/// parsed and were then served by nothing. A peer mesh needs a control plane,
/// so the gap would have repeated for `peerMesh` — configured, validated, and
/// silently ignored.
/// The browser files a control plane serves: the prebuilt bundles and types,
/// and the connection path the bundles are given.
struct Served {
    client: Option<String>,
    worker: Option<String>,
    types: Option<String>,
    /// The embedded Yjs (`dist/served/yjs.js`), served at `{prefix}/yjs.js`.
    yjs: Option<String>,
    /// `control.served`: a directory of `dist/served` files, or `"auto"`.
    dir: Option<String>,
    connection_path: String,
}

fn control_plane(
    endpoints: &[String],
    prefix: &str,
    mesh: Option<gatecast_proxy::control::PeerMeshConfig>,
    served: Served,
) -> std::sync::Arc<gatecast_proxy::control::ControlPlane> {
    // The signing secret is PER PROCESS and never leaves it. A callback URL is
    // therefore only valid on the pod that issued it — which is also true of
    // the connection state it names, so a load-balanced callback address would
    // be wrong for two independent reasons.
    // 32 bytes from the OS CSPRNG — it was the hex of the start-up time, which
    // an attacker can bracket closely enough to forge callbacks.
    let secret = gatecast_core::messaging::random_secret();
    gatecast_core::dp_info!("gatecast-server:   control endpoints: {}", endpoints.join(", "));
    let mut plane = gatecast_proxy::control::ControlPlane::new(secret, prefix.to_string());
    if let Some(mesh) = mesh {
        gatecast_core::dp_info!(
            "gatecast-server:   peer mesh: on (candidates={}, {} ICE server(s))",
            mesh.candidates,
            match &mesh.ice_servers {
                gatecast_core::json::Value::Array(servers) => servers.len(),
                _ => 0,
            }
        );
        plane = plane.with_peer_mesh(mesh);
    }
    // The browser bundles, read once at start-up. Both or neither: a client
    // without its worker fails in the browser in a way that looks unrelated.
    // They are gatecast's prebuilt `dist/served` files: wrapped here with this
    // listener's prefix and connection path, as TypeScript serves them.
    // `control.served`: a directory of them (or `auto`: found as Node would).
    // The explicit files below win over it.
    if let Some(dir) = served.dir.as_deref() {
        let found = if dir == "auto" {
            std::env::current_dir().ok().and_then(|here| gatecast_proxy::served::find(&here))
        } else {
            Some(std::path::PathBuf::from(dir))
        };
        let Some(found) = found else {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — control.served is auto and no served/ or node_modules/gatecast/dist/served was found");
            std::process::exit(2);
        };
        match gatecast_proxy::served::load(&found, prefix, &served.connection_path) {
            Ok(bundles) => {
                gatecast_core::dp_info!("gatecast-server:   browser bundles: {}", found.display());
                plane = gatecast_proxy::served::attach(plane, bundles);
            }
            Err(err) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — control.served: {err}");
                std::process::exit(2);
            }
        }
    }
    match (served.client, served.worker) {
        (Some(client), Some(worker)) => match (std::fs::read_to_string(&client), std::fs::read_to_string(&worker)) {
            (Ok(client_js), Ok(worker_js)) => {
                gatecast_core::dp_info!("gatecast-server:   browser bundles: {client}, {worker}");
                let (client, worker) = gatecast_proxy::served::wrap(&client_js, &worker_js, prefix, &served.connection_path);
                plane = plane.with_browser_bundles(client, worker);
            }
            (Err(err), _) | (_, Err(err)) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — browser bundle unreadable: {err}");
                std::process::exit(2);
            }
        },
        (None, None) => {}
        _ => {
            gatecast_core::dp_error!(
                "gatecast-server: invalid configuration — clientBundle and workerBundle go together"
            );
            std::process::exit(2);
        }
    }
    if let Some(yjs) = served.yjs {
        match std::fs::read(&yjs) {
            Ok(bytes) => {
                gatecast_core::dp_info!("gatecast-server:   embedded Yjs: {yjs}");
                plane = plane.with_yjs_bundle(bytes);
            }
            Err(err) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — embedded Yjs unreadable: {err}");
                std::process::exit(2);
            }
        }
    }
    if let Some(types) = served.types {
        match std::fs::read(&types) {
            Ok(bytes) => {
                gatecast_core::dp_info!("gatecast-server:   client types: {types}");
                plane = plane.with_client_types(bytes);
            }
            Err(err) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — client types unreadable: {err}");
                std::process::exit(2);
            }
        }
    }
    std::sync::Arc::new(plane)
}

/// The configuration as the rest of start-up reads it (⇄ TypeScript
/// `withDerivedOptions` + `expandRoutePresets`): `session.accept.origins`
/// defaulting to the `site`'s; the `signed` method derived from
/// `session.accept` when not given; each route's presets expanded.
fn prepare_config(config: &mut config::ServerConfig) -> Result<(), String> {
    let site = config.site.as_ref().map(|s| gatecast_core::site::site_origins(&s.origins, "site.origins")).transpose()?;
    if let (Some(site), Some(accept)) = (&site, config.session.as_mut().and_then(|s| s.get_mut("accept")).and_then(|a| a.as_object_mut())) {
        accept.entry("origins").or_insert_with(|| serde_json::json!(site.origins));
    }
    if config.signed.is_none() {
        if let Some(accept) = config.session.as_ref().and_then(|s| s.get("accept")) {
            let audience = accept.get("audience").and_then(|v| v.as_str()).unwrap_or_default().to_string();
            let keys = accept
                .get("keys")
                .and_then(|v| v.as_array())
                .map(|keys| {
                    keys.iter()
                        .map(|k| match k {
                            serde_json::Value::String(spki) => gatecast_proxy::session::spki_to_jwk(spki).map_err(|e| format!("session.accept.keys: {e}")),
                            other => Ok(other.clone()),
                        })
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()?
                .unwrap_or_default();
            if !keys.is_empty() && !audience.is_empty() {
                config.signed = Some(config::SignedFileConfig {
                    keys,
                    audience,
                    max_lifetime_sec: Some(accept.get("maxLifetimeSec").and_then(|v| v.as_u64()).unwrap_or(gatecast_core::session::DEFAULT_TTL_SECONDS)),
                    leeway_sec: accept.get("leewaySec").and_then(|v| v.as_u64()),
                    user_claim: Some("uid".into()),
                    cookie_name: Some(accept.get("cookieName").and_then(|v| v.as_str()).unwrap_or(gatecast_core::session::DEFAULT_COOKIE).to_string()),
                });
            }
        }
    }
    let context = gatecast_core::site::PresetContext {
        site: site.as_ref(),
        session: config.session.as_ref(),
        signed: config.signed.is_some(),
        oidc: config.oidc.is_some(),
    };
    config.routes = config.routes.iter().map(|r| gatecast_core::site::expand_route_presets(r, &context)).collect::<Result<_, _>>()?;
    Ok(())
}

/// The server-wide session endpoint: the sides with `hosts`. A side without
/// is shared only (routes name it) — still checked here.
fn hosted_session(session: &serde_json::Value) -> Option<serde_json::Value> {
    let object = session.as_object()?;
    let mut hosted = serde_json::Map::new();
    let mut shared = serde_json::Map::new();
    for (side, value) in object {
        let has_hosts = value.get("hosts").is_some_and(|h| h.as_array().is_some_and(|a| !a.is_empty()) || h.is_string());
        if has_hosts { hosted.insert(side.clone(), value.clone()) } else { shared.insert(side.clone(), value.clone()) };
    }
    if hosted.is_empty() && shared.is_empty() {
        // Nothing at all: from_json says what is missing.
        return Some(session.clone());
    }
    // An unknown side is neither: keep it where from_json refuses it.
    if hosted.is_empty() {
        return None;
    }
    Some(serde_json::Value::Object(hosted))
}

/// `responseHeaders`, with `versionHeader: version`.
fn response_headers(config: &config::ServerConfig) -> Result<Vec<(http::HeaderName, http::HeaderValue)>, String> {
    let mut all: Vec<(String, String)> = config.response_headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    if let Some(name) = &config.version_header {
        let version = config.version.as_deref().filter(|v| !v.is_empty()).ok_or("versionHeader: needs version")?;
        all.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
        all.push((name.clone(), version.to_string()));
    }
    all.into_iter()
        .map(|(name, value)| {
            let header = http::HeaderName::from_bytes(name.as_bytes()).map_err(|_| format!("responseHeaders: {name:?} is not a header name"))?;
            let value = http::HeaderValue::from_str(&value).map_err(|_| format!("responseHeaders: the value of {name:?} is not a header value"))?;
            Ok((header, value))
        })
        .collect()
}

/// `version` from the `--config` file, for OpenTelemetry's `service.version`
/// (telemetry starts before the configuration is loaded in full).
fn config_version() -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    let index = args.iter().position(|arg| arg == "--config" || arg == "-c")?;
    let text = std::fs::read_to_string(args.get(index + 1)?).ok()?;
    let value: serde_json::Value = serde_json::from_str(&text).ok()?;
    value.get("version").and_then(|v| v.as_str()).filter(|v| !v.is_empty()).map(str::to_string)
}

/// The engine rule (`gatecast_core::module_host`): a route with a module that
/// uses Node APIs runs only when gatecast runs under Node. This server has no
/// Node to hand it to, so it REFUSES TO START, naming every such module and its
/// route — rather than answering the route 501 per request, or serving it
/// with the module skipped.
fn refuse_node_modules(routes: &[gatecast_core::route::Route]) {
    let refusals: Vec<String> = routes
        .iter()
        .flat_map(|route| {
            gatecast_core::module_host::node_modules(route)
                .into_iter()
                .map(move |m| gatecast_core::module_host::node_module_refusal(&route.name, &m.module, &m.why))
        })
        .collect();
    if refusals.is_empty() {
        return;
    }
    for why in &refusals {
        gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
    }
    std::process::exit(2);
}

/// Plugins (`docs/PLUGINS.md`): load the folder, then give each route the
/// plugins its `plugins` names. REFUSES TO START on anything wrong — a
/// folder that does not load, a JavaScript plugin (this server has no
/// JavaScript), a route naming a plugin the folder lacks, or a route naming
/// plugins with no folder configured — never serving a route without a
/// plugin it names, which for an `authenticate` would be an open door.
async fn attach_plugins(
    proxy: &mut gatecast_proxy::ProxyConfig,
    dir: Option<&str>,
    limits: gatecast_components::Limits,
    routes: &[serde_json::Value],
) {
    let refuse = |why: String| -> ! {
        gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
        std::process::exit(2);
    };
    let mut named: Vec<(String, Vec<String>)> = Vec::new();
    for route in routes {
        let Some(list) = route.get("plugins") else { continue };
        let name = route.get("name").and_then(|n| n.as_str()).unwrap_or("?").to_string();
        let Some(items) = list.as_array() else { refuse(format!("route {name:?}: \"plugins\" must be a list of plugin names")) };
        let mut names = Vec::with_capacity(items.len());
        for item in items {
            match item.as_str() {
                Some(plugin) if !plugin.trim().is_empty() => names.push(plugin.to_string()),
                _ => refuse(format!("route {name:?}: \"plugins\" must be a list of plugin names")),
            }
        }
        if !names.is_empty() {
            named.push((name, names));
        }
    }
    let Some(dir) = dir else {
        if let Some((route, _)) = named.first() {
            refuse(format!("route {route:?} names plugins, but no plugins folder is configured (pluginsDir)"));
        }
        return;
    };
    let observer = std::sync::Arc::new(gatecast_proxy::plugin::MetricsObserver { telemetry: proxy.telemetry.clone() });
    let set = match gatecast_components::load_dir(std::path::Path::new(dir), limits, observer).await {
        Ok(set) => set,
        Err(why) => refuse(why.to_string()),
    };
    gatecast_core::dp_info!(
        "gatecast-server: plugins — {} from {dir}{}",
        set.len(),
        if set.is_empty() { String::new() } else { format!(": {}", set.names().join(", ")) }
    );
    for (route, names) in named {
        match gatecast_proxy::plugin::route_plugins(&set, &route, &names) {
            Ok(plugins) => {
                proxy.route_plugins.insert(route, plugins);
            }
            Err(why) => refuse(why),
        }
    }
}

/// Webhook intake from either startup path (`WEBHOOKS` JSON, or the file's
/// `webhooks`). Refuses to start on one that cannot work: gatecast-server has no
/// app to hand a webhook to, so it needs a `topic`, and a control plane to
/// publish through.
fn webhooks_config(raw: Option<String>, has_control: bool) -> Option<std::sync::Arc<gatecast_core::webhooks::WebhookIntake>> {
    let raw = raw?;
    let refuse = |why: String| -> ! {
        gatecast_core::dp_error!("gatecast-server: invalid configuration — webhooks: {why}");
        std::process::exit(2);
    };
    let value = gatecast_core::json::parse(&raw).unwrap_or_else(|| refuse("not JSON".into()));
    let intake = gatecast_core::webhooks::WebhookIntake::from_json(&value).unwrap_or_else(|why| refuse(why));
    if intake.topic.is_none() {
        refuse("`topic` is required (gatecast-server delivers webhooks by publishing them)".into());
    }
    if !has_control {
        refuse("needs control endpoints (control.endpoints), which carry the publish".into());
    }
    gatecast_core::dp_info!(
        "gatecast-server:   webhooks: {} -> {} (max {} bytes{})",
        intake.prefix,
        intake.topic.as_deref().unwrap_or(""),
        intake.max_body_bytes,
        if intake.allow_cidrs.is_empty() { String::new() } else { format!(", from {}", intake.allow_cidrs.join(", ")) }
    );
    Some(std::sync::Arc::new(intake))
}

/// Validate peer-mesh settings from either startup path. `Ok(None)` is "off".
fn peer_mesh_config(
    enabled: bool,
    candidates: Option<String>,
    ice_servers: Vec<serde_json::Value>,
    max_signal_bytes: Option<usize>,
) -> Result<Option<gatecast_proxy::control::PeerMeshConfig>, String> {
    if !enabled {
        return Ok(None);
    }
    let candidates = candidates.unwrap_or_else(|| "all".to_string());
    if gatecast_core::peer_mesh::CandidatePolicy::parse(&candidates).is_none() {
        return Err(format!(
            "peerMesh.candidates must be \"all\", \"lan\", \"private\" or \"none\", not \"{candidates}\""
        ));
    }
    let ice_json = serde_json::Value::Array(ice_servers).to_string();
    let ice_servers =
        gatecast_core::json::parse(&ice_json).ok_or("peerMesh.iceServers is not valid JSON")?;
    Ok(Some(gatecast_proxy::control::PeerMeshConfig {
        ice_servers,
        candidates,
        max_signal_bytes: max_signal_bytes.unwrap_or(gatecast_core::peer_mesh::DEFAULT_MAX_SIGNAL_BYTES),
    }))
}

/// Serve STUN (RFC 5389 Binding) on UDP (`gatecast_proxy::stun`). Exits on a
/// bind failure: the config ASKED for it, and clients given a dead `stun:` URL
/// fail quietly. Serves for the life of the process.
async fn start_stun(port: u16, host: &str) {
    let options = gatecast_proxy::stun::StunOptions { port, host: Some(host.to_string()) };
    match gatecast_proxy::stun::start(&options).await {
        Ok(server) => {
            gatecast_core::dp_info!("gatecast-server: STUN listening on udp/{}", server.port());
            std::mem::forget(server);
        }
        Err(err) => {
            gatecast_core::dp_error!("gatecast-server: STUN failed to bind udp {host}:{port}: {err}");
            std::process::exit(2);
        }
    }
}

#[tokio::main]
async fn main() {
    // rustls 0.23 refuses to build a config until a provider is installed —
    // before the OTLP client below builds one.
    let _ = rustls::crypto::ring::default_provider().install_default();
    // OTLP export from the standard OpenTelemetry variables (telemetry.rs),
    // installed before anything records.
    let version = config_version();
    let telemetry = telemetry::setup(&env, version.as_deref().unwrap_or(env!("CARGO_PKG_VERSION")));
    gatecast_core::dp_info!("{}", telemetry::summary(&telemetry));
    // Modules are timed only when metrics are exported: with no MeterProvider
    // the compiled pipelines take the untimed loop, since timing modules for a
    // no-op meter would cost every request for nothing.
    gatecast_proxy::telemetry::set_pipeline_metrics(telemetry.metrics.is_some());
    run().await;
    // Flushed AFTER the drain, so the last window is exported. Blocking, and
    // its exports need this runtime — hence a blocking thread, awaited.
    let _ = tokio::task::spawn_blocking(move || telemetry::shutdown(telemetry)).await;
}

async fn run() {
    // rustls 0.23 refuses to build a config until a provider is installed, and
    // the failure surfaces at first use rather than at startup.
    let _ = rustls::crypto::ring::default_provider().install_default();
    // The debug lines, by the same switch as TypeScript: `NODE_DEBUG=gatecast`
    // (a comma- or space-separated list; `*` is everything).
    gatecast_core::log::set_debug(env("NODE_DEBUG").is_some_and(|list| {
        list.split([',', ' ']).map(str::trim).any(|name| name == "*" || name.eq_ignore_ascii_case("gatecast"))
    }));

    // ── `--config file.json`, the supported way ───────────────────────
    //
    // ⚠ Environment variables still work, and are deprecated. Keeping both
    // during the migration is deliberate: a deployment mid-rollout has pods of
    // each vintage, and a server that refused the old shape would fail exactly
    // the pods that had not been reconfigured yet.
    let args: Vec<String> = std::env::args().collect();
    if let Some(index) = args.iter().position(|arg| arg == "--config" || arg == "-c") {
        let Some(path) = args.get(index + 1) else {
            gatecast_core::dp_error!("gatecast-server: --config needs a file path");
            std::process::exit(2);
        };
        match config::ServerConfig::load(path) {
            Ok(loaded) => {
                gatecast_core::log::set_timestamps(loaded.log_timestamps);
                if loaded.debug {
                    gatecast_core::log::set_debug(true);
                }
                return serve_from_config(loaded).await;
            }
            Err(why) => {
                // Names the file and the field — an operator should never have
                // to diff JSON by eye to find out what this meant.
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                std::process::exit(2);
            }
        }
    }

    let Some(backend_authority) = env("BACKEND") else {
        gatecast_core::dp_warn!(
            "gatecast-server: no --config and no BACKEND.\n  \
             Preferred:  gatecast-server --config /etc/gatecast-server/proxy.json\n  \
             Deprecated: BACKEND=127.0.0.1:8080 (and 20 other variables)"
        );
        std::process::exit(2);
    };

    gatecast_core::dp_warn!(
        "gatecast-server: ⚠ configured from the ENVIRONMENT, which is deprecated. \
         Use --config <file.json>: one typed document, parsed at startup, with \
         unknown fields refused rather than ignored."
    );

    let port = env_u16("PORT", 3000);
    let h3_port = env("H3_PORT").and_then(|v| v.parse::<u16>().ok());

    let mut config = ProxyConfig::new(Backend::parse(&backend_authority.clone()));
    // The fallback is TypeScript's `backends.default` — the name a route (or a
    // client message) naming no backend resolves to.
    config.backends.insert("default".into(), Backend::parse(&backend_authority.clone()));

    // ── Policy ────────────────────────────────────────────────────────
    //
    // Read into owned strings first: `RawConfig` borrows, and the values come
    // from `std::env::var` which returns owned ones.
    let raw_values: HashMap<&str, Option<String>> = [
        "ROUTES",
        "BACKENDS",
        "ALLOW_PATHS",
        "DENY_PATHS",
        "DISABLED_PATH_STATUS",
        "AUTH_PATHS",
        "PUBLIC_PATHS",
        "DEFAULT_AUTH",
        "CONTROL_PREFIX",
        "CONTROL_ENDPOINTS",
    ]
    .into_iter()
    .map(|name| (name, env(name)))
    .collect();
    let get = |name: &str| raw_values.get(name).and_then(|v| v.as_deref());

    let configured = raw_values.values().any(|v| v.is_some());
    if configured {
        let raw = RawConfig {
            routes: get("ROUTES"),
            allow_paths: get("ALLOW_PATHS"),
            deny_paths: get("DENY_PATHS"),
            disabled_path_status: get("DISABLED_PATH_STATUS"),
            auth_paths: get("AUTH_PATHS"),
            public_paths: get("PUBLIC_PATHS"),
            control_prefix: get("CONTROL_PREFIX"),
            control_endpoints: get("CONTROL_ENDPOINTS"),
            default_auth: get("DEFAULT_AUTH"),
        };

        // ⚠ REFUSE TO START. A proxy that dropped an unparseable rule would come
        // up green with the rule gone — and these rules are the kill switch.
        let mut policy = match build_policy(&raw) {
            Ok(policy) => policy,
            Err(err) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {err}");
                std::process::exit(2);
            }
        };

        if let Some(text) = get("BACKENDS") {
            match parse_backends(text) {
                Ok(pairs) => {
                    for (name, authority) in pairs {
                        config.backends.insert(name, Backend::parse(&authority));
                    }
                }
                Err(err) => {
                    gatecast_core::dp_error!("gatecast-server: invalid BACKENDS — {err}");
                    std::process::exit(2);
                }
            }
        }

        refuse_node_modules(policy.router.routes());

        // Said out loud, because "no routes" and "routes I could not parse" look
        // identical from outside and only one of them started on purpose.
        gatecast_core::dp_info!(
            "gatecast-server: policy — {} route(s), {} backend(s), control prefix {}",
            policy.router.routes().len(),
            config.backends.len(),
            policy.surfaces[0].prefix,
        );
        for route in policy.router.routes() {
            gatecast_core::dp_info!(
                "gatecast-server:   route {} backend={} auth={} js_only={}",
                route.name,
                route.backend.as_deref().unwrap_or("<default>"),
                route.auth.as_ref().map_or_else(|| "NONE".to_string(), |a| a.describe()),
                route.js_only,
            );
        }
        if policy.router.routes().is_empty() {
            gatecast_core::dp_info!("gatecast-server:   WARNING: no routes — every request answers 404");
        }

        // A control plane only when this listener hosts control endpoints.
        // Creating one unconditionally would mean a proxy with no control
        // endpoints still held a registry and a signing key for nothing.
        // `ready` alone needs no control plane (no registry, no signing key).
        if policy.surfaces[0].endpoints.iter().any(|e| e != "ready") {
            let mesh = match peer_mesh_config(
                env("PEER_MESH").as_deref() == Some("true"),
                env("PEER_MESH_CANDIDATES"),
                env("PEER_MESH_ICE_URLS")
                    .map(|urls| {
                        gatecast_core::config::split_list(Some(&urls))
                            .into_iter()
                            .map(|url| serde_json::json!({ "urls": url }))
                            .collect()
                    })
                    .unwrap_or_default(),
                None,
            ) {
                Ok(mesh) => mesh,
                Err(why) => {
                    gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                    std::process::exit(2);
                }
            };
            config.control = Some(control_plane(
                &policy.surfaces[0].endpoints,
                &policy.surfaces[0].prefix,
                mesh,
                Served {
                    client: env("CLIENT_BUNDLE"),
                    worker: env("WORKER_BUNDLE"),
                    types: env("CLIENT_TYPES"),
                    yjs: env("YJS_BUNDLE"),
                    dir: None,
                    connection_path: env("CONNECTION_PATH").unwrap_or_else(|| "/".into()),
                },
            ));

            // ⚠ Provenance. Nothing is internal until a deployment says so, and
            // what it says is read from the SOCKET at request time — never from
            // a header, which is client-supplied unless something strips it.
            config.origin_policy = gatecast_core::origins::OriginPolicy::new(
                &gatecast_core::config::split_list(env("ALLOWED_ORIGINS").as_deref()),
                env("ORIGIN_REQUIRED").as_deref() == Some("true"),
            );
            gatecast_core::dp_info!(
                "gatecast-server:   origin allowlist: {}",
                config.origin_policy.describe()
            );
            match client_address_config(&gatecast_core::net::parse_rules(env("CLIENT_TRUSTED_PROXIES").as_deref()), env("CLIENT_ADDRESS_HEADER").as_deref()) {
                Ok(client_address) => config.client_address = client_address,
                Err(why) => {
                    gatecast_core::dp_error!("gatecast-server: invalid configuration — clientAddress: {why}");
                    std::process::exit(2);
                }
            }
            config.webhooks = webhooks_config(env("WEBHOOKS"), config.control.is_some());
            config.internal_cidrs = gatecast_core::net::expand_rules(&gatecast_core::config::split_list(
                env("INTERNAL_CIDRS").as_deref(),
            ));
            // One listener, one surface: trust covers its control endpoints
            // and its proxied routes alike.
            config.surface_trusted = env("SURFACE_TRUSTED").as_deref() == Some("true");
            policy.surfaces[0].trusted = config.surface_trusted;
            policy.surfaces[0].auth =
                control_selector(gatecast_core::config::split_list(env("CONTROL_AUTH").as_deref()));

            if config.surface_trusted {
                gatecast_core::dp_info!(
                    "gatecast-server:   WARNING: SURFACE_TRUSTED — every caller reaching this \
                     listener may publish to any topic. Bind it somewhere the public cannot."
                );
            } else if config.internal_cidrs.is_empty() {
                gatecast_core::dp_info!(
                    "gatecast-server:   no internal provenance configured — connectionless publish \
                     is refused"
                );
            } else {
                gatecast_core::dp_info!(
                    "gatecast-server:   internal networks: {}",
                    config.internal_cidrs.join(", ")
                );
            }

            // A frame cap is the only thing between one connection and the
            // process's memory, so the defaults are deliberately tight and a
            // deployment that needs more says so out loud.
            if let Some(bytes) = env("WS_MAX_FRAME_BYTES").and_then(|v| v.parse().ok()) {
                config.ws_limits.max_frame = bytes;
            }
            if let Some(bytes) = env("WS_MAX_MESSAGE_BYTES").and_then(|v| v.parse().ok()) {
                config.ws_limits.max_message = bytes;
            }
            gatecast_core::dp_info!(
                "gatecast-server:   websocket caps: {} bytes/frame, {} bytes/message",
                config.ws_limits.max_frame, config.ws_limits.max_message
            );
        }

        config.policy = Some(std::sync::Arc::new(policy));
    } else {
        gatecast_core::dp_info!("gatecast-server: no policy configured — forwarding everything to {backend_authority}");
    }

    // ── Authentication ────────────────────────────────────────────────
    let cache_policy = gatecast_core::jwks::CachePolicy {
        cache_max_age_secs: env("JWKS_CACHE_MAX_AGE_SECS")
            .and_then(|v| v.parse().ok())
            .unwrap_or(gatecast_core::jwks::CachePolicy::default().cache_max_age_secs),
        cooldown_secs: env("JWKS_COOLDOWN_SECS")
            .and_then(|v| v.parse().ok())
            .unwrap_or(gatecast_core::jwks::CachePolicy::default().cooldown_secs),
    };
    config.jwks = std::sync::Arc::new(gatecast_proxy::jwks::JwksCache::new(cache_policy));

    // Unknown names are dropped by the mapping; say which, so the drop is seen.
    if let Some(raw) = env("JWT_TOKEN_SOURCES") {
        let names = gatecast_core::config::split_list(Some(&raw));
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let unknown = gatecast_core::token::unknown_token_sources(&refs);
        if !unknown.is_empty() {
            gatecast_core::dp_info!(
                "gatecast-server:   WARNING: ignoring unknown JWT_TOKEN_SOURCES: {}",
                unknown.join(", ")
            );
        }
    }
    let oidc_config = gatecast_proxy::auth::OidcConfig {
        jwks_uri: env("JWKS_URI"),
        issuer: env("JWT_ISSUER"),
        audience: env("JWT_AUDIENCE"),
        user_claim: env("JWT_USER_CLAIM"),
        token_sources: env("JWT_TOKEN_SOURCES").map(|raw| gatecast_core::config::split_list(Some(&raw))),
        cookie_name: env("JWT_COOKIE"),
        query_param: env("JWT_QUERY_PARAM"),
        header_name: env("JWT_HEADER"),
        subprotocol_prefix: env("JWT_SUBPROTOCOL_PREFIX"),
        leeway_secs: env("JWT_LEEWAY_SECS").and_then(|v| v.parse().ok()),
    };
    match gatecast_proxy::auth::OidcSettings::from_config(&oidc_config) {
        Ok(Some(settings)) => {
            gatecast_core::dp_info!(
                "gatecast-server: authentication — oidc against {}",
                settings.jwks_uri
            );
            for warning in gatecast_proxy::auth::oidc_warnings(&settings) {
                gatecast_core::dp_info!("gatecast-server:   {warning}");
            }
            config.oidc = Some(settings);
        }
        Ok(None) => gatecast_core::dp_info!(
            "gatecast-server: no JWKS_URI — a route declaring `auth` is REFUSED, never served unchecked"
        ),
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
            std::process::exit(2);
        }
    }

    config.alt_svc_max_age = env("ALT_SVC_MAX_AGE")
        .and_then(|v| v.parse().ok())
        .unwrap_or(86_400);

    // ── TLS on TCP, only when asked ─────────────────────────────────────
    //
    // TLS_CERT/TLS_KEY are for QUIC first: a TCP listener usually sits behind a
    // load balancer that terminates TLS, so they reach TCP only with TLS_TCP.
    if env("TLS_TCP").is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes" | "on")) {
        let (Some(cert), Some(key)) = (env("TLS_CERT"), env("TLS_KEY")) else {
            gatecast_core::dp_error!("gatecast-server: TLS_TCP is set but TLS_CERT/TLS_KEY are not — refusing to serve plaintext where TLS was asked for");
            std::process::exit(2);
        };
        let options = gatecast_proxy::tls::TlsOptions { cert, key, client_ca: Vec::new(), client_cert: None, alpn: None };
        match gatecast_proxy::tls::ReloadingTls::new(options) {
            Ok(reloading) => {
                let built = reloading.current();
                reloading.watch(gatecast_proxy::tls::RELOAD_INTERVAL);
                config.tls_reload = Some(reloading);
                config.tls = Some(built.config);
                config.client_certs = built.client_certs;
                gatecast_core::dp_info!("gatecast-server:   TLS on tcp/{port}");
            }
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: TLS_TCP — {why}");
                std::process::exit(2);
            }
        }
    }

    // ── HTTP/3, when TLS material is present ──────────────────────────
    //
    // H3 MANDATES TLS — there is no plaintext mode to fall back to. That is why
    // adopting it moves TLS termination into the proxy rather than leaving it at
    // the ingress, and why this is a capability decision rather than a flag.
    #[cfg_attr(not(feature = "http3"), allow(unused_mut))]
    let mut h3_started = None;
    #[cfg(feature = "http3")]
    let mut pending_h3: Option<Http3Server> = None;
    #[cfg(not(feature = "http3"))]
    if h3_port.is_some() {
        gatecast_core::dp_error!("gatecast-server: H3_PORT is set but this build has no `http3` feature — the QUIC listener was not started");
    }
    #[cfg(feature = "http3")]
    if let Some(h3_port) = h3_port {
        match load_tls() {
            Some((certs, key)) => {
                // QUIC_SERVER_ID, or the AWS Load Balancer Controller's own variable.
                let (id, source) = match env("QUIC_SERVER_ID") {
                    Some(id) => (Some(id), "QUIC_SERVER_ID"),
                    None => (env("AWS_LBC_QUIC_SERVER_ID"), "AWS_LBC_QUIC_SERVER_ID"),
                };
                let rotation = env("QUIC_CONFIG_ROTATION").and_then(|v| v.trim().parse::<u8>().ok());
                // H3_BIND_PORT: the port bound when a load balancer maps
                // ports; H3_PORT is then only advertised (TypeScript's
                // `http3BindPort` / `http3Port`).
                let bind = env("H3_BIND_PORT").and_then(|v| v.trim().parse::<u16>().ok()).unwrap_or(h3_port);
                match Http3Server::bind_any_with(bind, certs, key, quic_options(id.as_deref(), rotation, source)) {
                    Ok(server) => {
                        let bound = server.local_addr();
                        if let (Some(cert), Some(key)) = (env("TLS_CERT"), env("TLS_KEY")) {
                            follow_renewals(config.tls_reload.as_ref(), &cert, &key, &server);
                        }
                        // Shares a ProxyConfig with the TCP listener, so a
                        // deployment cannot advertise HTTP/3 that reaches
                        // somewhere else. See H3Proxy for its known gaps —
                        // buffered responses and no request bodies.
                        // Served once the TCP listener's configuration is
                        // final, and with THAT configuration (see below).
                        pending_h3 = Some(server);
                        // Advertised: H3_PORT with a bind port of its own,
                        // else what was bound (port 0 binds an ephemeral one).
                        let advertised = if bind == h3_port { bound.port() } else { h3_port };
                        h3_started = Some(advertised);
                        gatecast_core::dp_info!("gatecast-server: HTTP/3 listening on udp/{}, advertised in Alt-Svc as :{advertised}", bound.port());
                    }
                    Err(err) => gatecast_core::dp_error!("gatecast-server: HTTP/3 failed to bind: {err}"),
                }
            }
            None => gatecast_core::dp_error!(
                "gatecast-server: H3_PORT is set but TLS_CERT/TLS_KEY are not — HTTP/3 requires TLS, \
                 so the QUIC listener was not started"
            ),
        }
    }

    // Only advertise what is actually listening. Advertising an H3 endpoint that
    // is not there makes clients attempt QUIC, fail, and fall back — slower than
    // never having claimed it.
    config.advertise_h3_port = h3_started;

    let stun_port = env_u16("STUN_PORT", 0);
    if stun_port > 0 {
        start_stun(stun_port, "0.0.0.0").await;
    }

    config.callback_base_url = env("CALLBACK_BASE_URL");
    config.strip_prefix = env("STRIP_PREFIX").unwrap_or_default();
    config.internal_auth = gatecast_proxy::auth::InternalAuthConfig {
        principal_header: env("INTERNAL_PRINCIPAL_HEADER"),
        claims_header: env("INTERNAL_CLAIMS_HEADER"),
    };
    let pubsub = env_pubsub_config();
    if let Ok(pubsub) = &pubsub {
        attach_replay(config.control.as_ref(), policy_routes(&config), &pubsub.redis);
    }
    let gossip = resolve_gossip(
        env_gossip_config(),
        gatecast_core::cluster::ClusterSetting::Auto,
        pubsub.as_ref().ok().and_then(|c| c.peer.secret.clone()),
        &config.internal_cidrs,
    );
    let pubsub = pubsub.map(|mut c| {
        c.peer.gossip = gossip.is_some();
        c
    });
    let cluster_redis = pubsub.as_ref().ok().map(|c| c.redis.clone());
    let transport = attach_transport(config.control.as_ref(), pubsub.and_then(|c| gatecast_proxy::pubsub::build(&c)));
    // The deprecated environment has no setting: the cluster runs only when a route (or gossip) needs it.
    let cluster = enable_cluster(&config, gatecast_core::cluster::ClusterSetting::Auto, transport.as_ref().map(|(t, _)| t.name()), None, cluster_redis.as_ref(), gossip.is_some());
    enable_gossip(cluster.as_ref(), gossip).await;
    let leadership = enable_leadership(&config, cluster.as_ref(), cluster_redis.as_ref());
    let presence = enable_presence(&config, cluster.as_ref());
    let env_routes: Vec<serde_json::Value> = env("ROUTES")
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default();
    attach_plugins(&mut config, env("PLUGINS_DIR").as_deref(), env_plugin_limits(), &env_routes).await;
    log_policy_summary(&config, port, transport.is_some());
    // ONE configuration for TCP and HTTP/3: the same routes, path policy and
    // auth on both — HTTP/3 used to forward everything to the default backend.
    let shared = Arc::new(config);
    #[cfg(feature = "http3")]
    if let Some(h3) = pending_h3 {
        tokio::spawn(h3.serve(Arc::new(H3Proxy::shared(Arc::clone(&shared)))));
    }
    let server = match HttpServer::bind_any_shared(port, shared).await {
        Ok(server) => server,
        Err(err) => {
            gatecast_core::dp_error!("gatecast-server: could not bind tcp/{port}: {err}");
            std::process::exit(1);
        }
    };
    start_transport(&transport).await;
    if let Some(cluster) = &cluster {
        cluster.start().await;
    }
    if let Some(leadership) = &leadership {
        leadership.start();
    }
    if let Some(presence) = &presence {
        presence.start();
    }

    gatecast_core::dp_info!(
        "gatecast-server: HTTP/1.1 + HTTP/2 listening on tcp/{} -> {}",
        server.local_addr().port(),
        backend_authority
    );

    tokio::select! {
        _ = server.serve() => {}
        _ = tokio::signal::ctrl_c() => gatecast_core::dp_info!("gatecast-server: shutting down"),
    }
    if let Some(leadership) = &leadership {
        leadership.stop().await;
    }
    if let Some(presence) = &presence {
        presence.stop().await;
    }
    if let Some(cluster) = &cluster {
        cluster.stop().await;
    }
    if let Some((transport, ctx)) = &transport {
        transport.stop(ctx).await;
    }
}

/// Serve from a parsed config document.
///
/// ⚠ The whole point of the migration: every value arrives typed and validated,
/// and nothing here reads the environment. What this function does NOT do is as
/// important as what it does — there is no fallback, no "if unset then look at
/// $FOO", and no default invented on the spot. The defaults live in
/// `config.rs`, once, where they are tested.
async fn serve_from_config(mut config: config::ServerConfig) -> () {
    use std::sync::Arc;

    // Presets, the derived `signed` method and the shared session, as the
    // plain configuration they stand for — before anything reads it.
    if let Err(why) = prepare_config(&mut config) {
        gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
        std::process::exit(2);
    }

    let mut proxy = gatecast_proxy::ProxyConfig::new(gatecast_proxy::Backend::parse(&config.backend.clone()));
    match response_headers(&config) {
        Ok(headers) => proxy.response_headers = headers,
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
            std::process::exit(2);
        }
    }
    if let Some(version) = &config.version {
        gatecast_core::dp_info!("gatecast-server: version {version}");
    }
    // AWS credentials, from this process's environment (the SDK's chain), when
    // a route signs (`signAws`) or the session mints with KMS.
    #[cfg(feature = "aws")]
    let aws_credentials: Option<Arc<gatecast_proxy::aws::CredentialProvider>> = {
        let wanted = config.routes.iter().any(|r| r.get("signAws").is_some())
            || config.session.as_ref().and_then(|s| s.get("mint")).and_then(|m| m.get("kms")).is_some();
        wanted.then(|| {
            let provider = gatecast_proxy::aws::CredentialProvider::from_env(&env, None);
            gatecast_core::dp_info!("gatecast-server: AWS credentials: {}", provider.describe());
            Arc::new(provider)
        })
    };
    #[cfg(feature = "aws")]
    {
        proxy.aws_credentials = aws_credentials.clone();
    }
    #[cfg(feature = "aws")]
    let kms_factory = aws_credentials.clone().map(|credentials| -> Box<gatecast_proxy::session::SignerFactory> {
        Box::new(move |kms: &serde_json::Value| {
            let key_id = kms.get("keyId").and_then(|v| v.as_str()).unwrap_or_default();
            let region = kms
                .get("region")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .or_else(|| gatecast_core::aws::region_from_env(&env))
                .ok_or("no region: set kms.region or AWS_REGION")?;
            let endpoint = kms
                .get("endpoint")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| gatecast_core::aws::service_endpoint(&env, "kms", &region));
            Ok(Arc::new(gatecast_proxy::aws::KmsEd25519Signer::new(key_id, region, Some(endpoint), Arc::clone(&credentials))) as Arc<dyn gatecast_proxy::session::SessionSigner>)
        })
    });
    #[cfg(not(feature = "aws"))]
    let kms_factory: Option<Box<gatecast_proxy::session::SignerFactory>> = None;
    // `backend` is TypeScript's `backends.default`; an explicit `default` wins.
    proxy.backends.insert("default".into(), gatecast_proxy::Backend::parse(&config.backend.clone()));
    for (name, authority) in &config.backends {
        proxy
            .backends
            .insert(name.clone(), gatecast_proxy::Backend::parse(&authority.clone()));
    }

    if !config.routes.is_empty() {
        let routes_json = serde_json::Value::Array(config.routes.clone()).to_string();
        let routes = match gatecast_core::config::parse_routes(&routes_json) {
            Ok(routes) => routes,
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — routes: {why}");
                std::process::exit(2);
            }
        };
        refuse_node_modules(&routes);
        // `transcode` on a route: compiled HERE, before anything listens — a
        // spec that does not compile refuses the start, naming the route.
        // `graphql` on a route: checked HERE too (`docs/GRAPHQL.md`).
        for (raw, route) in config.routes.iter().zip(&routes) {
            let Some(option) = raw.get("graphql") else { continue };
            match gatecast_core::graphql::GuardPolicy::from_json(option) {
                Ok(policy) => {
                    proxy.graphql.insert(route.name.clone(), std::sync::Arc::new(policy));
                }
                Err(why) => {
                    gatecast_core::dp_error!("gatecast-server: invalid configuration — route {:?}: {why}", route.name);
                    std::process::exit(2);
                }
            }
        }
        for (raw, route) in config.routes.iter().zip(&routes) {
            let Some(option) = raw.get("transcode") else { continue };
            match compile_route_transcode(&route.name, option) {
                Ok(compiled) => {
                    proxy.transcodes.insert(route.name.clone(), std::sync::Arc::new(compiled));
                }
                Err(why) => {
                    gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                    std::process::exit(2);
                }
            }
        }

        fn borrow(values: &[String]) -> Vec<&str> {
            values.iter().map(String::as_str).collect()
        }
        let allow = borrow(&config.paths.allow);
        let deny = borrow(&config.paths.deny);
        let require = borrow(&config.paths.require_auth);
        let public = borrow(&config.paths.public);

        gatecast_core::dp_info!(
            "gatecast-server: policy — {} route(s), {} backend(s), control prefix {}",
            routes.len(),
            config.backends.len(),
            config.control.prefix
        );

        proxy.policy = Some(Arc::new(gatecast_core::pipeline::PolicySet {
            filter: gatecast_core::paths::PathFilter::new(&allow, &deny, config.paths.disabled_status),
            auth_paths: gatecast_core::paths::AuthPathPolicy::new(&require, &public),
            router: gatecast_core::route::Router::new(routes),
            // One listener, one surface: trust covers its control endpoints
            // and its proxied routes alike.
            surfaces: vec![gatecast_core::surfaces::ResolvedSurface {
                trusted: config.provenance.surface_trusted,
                auth: control_selector(config.control.auth.clone()),
                // Readiness on every listener, as TypeScript's surfaces: a
                // load balancer or kubelet probes it whatever else is served.
                ..gatecast_core::surfaces::ResolvedSurface::main(&config.control.prefix, with_ready(&config.control.endpoints))
            }],
            default_method: config.control.default_auth.clone(),
        }));
    }

    // A control plane when this listener hosts control endpoints — the env
    // path always did this; this path did not (see `control_plane`).
    if !config.control.endpoints.is_empty() {
        let mesh = match config.peer_mesh.as_ref().map(|m| {
            peer_mesh_config(
                true,
                m.candidates.clone(),
                m.ice_servers.clone(),
                m.max_signal_bytes,
            )
        }) {
            Some(Ok(mesh)) => mesh,
            Some(Err(why)) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                std::process::exit(2);
            }
            None => None,
        };
        proxy.control = Some(control_plane(
            &config.control.endpoints,
            &config.control.prefix,
            mesh,
            Served {
                client: config.control.client_bundle.clone(),
                worker: config.control.worker_bundle.clone(),
                types: config.control.client_types.clone(),
                yjs: config.control.yjs_bundle.clone(),
                dir: config.control.served.clone(),
                connection_path: config.control.connection_path.clone(),
            },
        ));
    } else if config.peer_mesh.is_some() {
        gatecast_core::dp_error!(
            "gatecast-server: invalid configuration — `peerMesh` needs control endpoints \
             (control.endpoints), which carry its signaling"
        );
        std::process::exit(2);
    }

    proxy.internal_cidrs = gatecast_core::net::expand_rules(&config.provenance.internal_cidrs);
    proxy.webhooks = webhooks_config(config.webhooks.as_ref().map(|v| v.to_string()), proxy.control.is_some());
    proxy.origin_policy =
        gatecast_core::origins::OriginPolicy::new(&config.allowed_origins, config.origin_required);
    gatecast_core::dp_info!(
        "gatecast-server:   origin allowlist: {}",
        proxy.origin_policy.describe()
    );
    proxy.surface_trusted = config.provenance.surface_trusted;
    proxy.internal_auth = gatecast_proxy::auth::InternalAuthConfig {
        principal_header: config.provenance.principal_header.clone(),
        claims_header: config.provenance.claims_header.clone(),
    };
    if let Some(gate) = control_selector(config.control.auth.clone()) {
        gatecast_core::dp_info!(
            "gatecast-server:   control endpoints require: {}",
            gate.methods.join(" | ")
        );
    }
    proxy.ws_limits = gatecast_core::ws::WsLimits {
        max_frame: config.websocket.max_frame_bytes,
        max_message: config.websocket.max_message_bytes,
    };
    // The limiter is built once the pub-sub Redis is known (below), with the
    // routes' own limits beside the server's.
    let mut rate_limits = None;
    let route_rate: Vec<gatecast_core::rate_limit::RateLimit>;
    if let Some(limits) = &config.limits {
        match gatecast_core::rate_limit::limits_from_json(limits) {
            Ok((limiter, caps, store)) => {
                rate_limits = Some((limiter, store));
                proxy.connection_caps = Arc::new(caps);
            }
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                std::process::exit(2);
            }
        }
    }
    match gatecast_core::ip_list::IpList::new(&config.allow_cidrs, &config.deny_cidrs, "server") {
        Ok(list) => {
            if list.is_some() && proxy.policy.is_none() {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — allowCidrs/denyCidrs need routes (they are checked by the routing pipeline)");
                std::process::exit(2);
            }
            proxy.ip_list = list;
        }
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
            std::process::exit(2);
        }
    }
    proxy.header_timeout = config.timeouts.headers();
    proxy.backend_timeout = config.timeouts.backend_headers();
    proxy.sse_keep_alive = config.timeouts.sse_keep_alive();
    proxy.max_header_bytes = config.max_header_bytes.unwrap_or(gatecast_proxy::DEFAULT_MAX_HEADER_BYTES);
    proxy.h2c = config.h2c;
    proxy.rpc_limits = gatecast_core::rpc::RpcLimits {
        max_in_flight: config.rpc.max_in_flight.unwrap_or(gatecast_core::rpc::RPC_DEFAULTS.max_in_flight),
        timeout_ms: config.rpc.timeout_ms.unwrap_or(gatecast_core::rpc::RPC_DEFAULTS.timeout_ms),
    };

    if let Some(oidc) = &config.oidc {
        if !gatecast_proxy::jwks::is_trustworthy_uri(&oidc.jwks_uri) {
            gatecast_core::dp_error!(
                "gatecast-server: invalid configuration — oidc.jwksUri must be https (or loopback): {}\n  \
                 Keys fetched over plain HTTP can be substituted by anyone on the path, and \
                 substituted keys mean forged tokens verify.",
                oidc.jwks_uri
            );
            std::process::exit(2);
        }

        let mut settings = gatecast_proxy::auth::OidcSettings::new(oidc.jwks_uri.clone());
        settings.policy.issuer = oidc.issuer.clone();
        settings.policy.audience = oidc.audience.clone();
        settings.policy.user_claim = oidc.user_claim.clone();
        settings.policy.leeway_secs = oidc.leeway_secs;
        if !oidc.token_sources.is_empty() {
            let names: Vec<&str> = oidc.token_sources.iter().map(String::as_str).collect();
            let unknown = gatecast_core::token::unknown_token_sources(&names);
            if !unknown.is_empty() {
                gatecast_core::dp_info!(
                    "gatecast-server:   WARNING: ignoring unknown oidc.tokenSources: {}",
                    unknown.join(", ")
                );
            }
            let parsed = gatecast_core::token::parse_token_sources(&names);
            if parsed.is_empty() {
                gatecast_core::dp_error!(
                    "gatecast-server: invalid configuration — oidc.tokenSources names no usable \
                     transport, so no credential could ever be found"
                );
                std::process::exit(2);
            }
            settings.token_sources = parsed;
        }
        if let Some(name) = &oidc.cookie_name {
            settings.cookie_name = name.clone();
        }
        if let Some(name) = &oidc.query_param {
            settings.query_param = name.clone();
        }
        if let Some(name) = &oidc.header_name {
            settings.header_name = name.clone();
        }
        if let Some(prefix) = &oidc.subprotocol_prefix {
            settings.subprotocol_prefix = prefix.clone();
        }

        gatecast_core::dp_info!("gatecast-server: authentication — oidc against {}", oidc.jwks_uri);
        if let Err(why) = gatecast_core::oidc::assert_issuer_configured(&settings.policy) {
            gatecast_core::dp_info!("gatecast-server:   WARNING: {why}");
        }
        if settings.policy.audience.is_none() {
            gatecast_core::dp_info!(
                "gatecast-server:   WARNING: no audience configured — a token minted for a \
                 different service by the same issuer will be accepted here"
            );
        }
        proxy.oidc = Some(settings);
    } else {
        gatecast_core::dp_info!(
            "gatecast-server: no oidc configured — a route declaring `auth` is REFUSED, never served unchecked"
        );
    }

    proxy.jwks = Arc::new(gatecast_proxy::jwks::JwksCache::new(gatecast_core::jwks::CachePolicy {
        cache_max_age_secs: config
            .oidc
            .as_ref()
            .map(|o| o.jwks.cache_max_age_secs)
            .unwrap_or(600),
        cooldown_secs: config
            .oidc
            .as_ref()
            .map(|o| o.jwks.cooldown_secs)
            .unwrap_or(30),
    }));

    // ── HTTP/3, when the config carries TLS material ──────────────────
    //
    // H3 MANDATES TLS; there is no plaintext fallback. Started BEFORE the TCP
    // listener so a failure here is reported before the server claims to be up.
    // One signal, both listeners: a grace period sized for the process has to
    // cover everything in it, and two shutdown paths drift.
    let h3_stop = Arc::new(tokio::sync::Notify::new());

    proxy.strip_prefix = config.strip_prefix.clone().unwrap_or_default();
    if let Some(upstream) = &config.upstream_tls {
        if let Some(client) = &upstream.client_cert {
            let pem = |what: &str, value: &str| {
                gatecast_proxy::tls::read_pem(value).unwrap_or_else(|err| {
                    gatecast_core::dp_error!("gatecast-server: invalid configuration — upstreamTls.clientCert.{what}: {err}");
                    std::process::exit(2);
                })
            };
            let fail = |what: &str, why: String| -> ! {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — upstreamTls.clientCert.{what}: {why}");
                std::process::exit(2);
            };
            proxy.upstream_client_cert = Some(
                gatecast_proxy::tls::upstream_client_cert_from_pem(&pem("cert", &client.cert), &pem("key", &client.key))
                    .unwrap_or_else(|why| fail("cert/key", why)),
            );
            if let Some(ca) = &client.ca {
                let joined = ca.to_vec().iter().map(|c| pem("ca", c)).collect::<Vec<_>>().join("\n");
                proxy.upstream_roots =
                    Some(gatecast_proxy::tls::upstream_roots_from_pem(&joined).unwrap_or_else(|why| fail("ca", why)));
            }
        }
        if let Some(forward) = &upstream.forward {
            proxy.forward_client_cert = Some(gatecast_proxy::ForwardClientCert {
                subject_header: forward.subject_header.clone(),
                issuer_header: forward.issuer_header.clone(),
                fingerprint_header: forward.fingerprint_header.clone(),
            });
        }
    }
    proxy.mtls = gatecast_proxy::auth::MtlsSettings {
        header: config.mtls.header.clone(),
        accept: gatecast_core::mtls::MtlsConfig {
            principal_from: gatecast_core::mtls::PrincipalFrom::parse(config.mtls.principal_from.as_deref()),
            allowed_subjects: config.mtls.allowed_subjects.clone(),
            allowed_issuers: config.mtls.allowed_issuers.clone(),
        },
    };
    if let Some(signed) = &config.signed {
        // A key set with nothing to check, or no audience, would refuse every
        // token while looking configured — say so at start instead.
        if signed.keys.is_empty() || signed.audience.is_empty() {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — signed needs keys and an audience");
            std::process::exit(2);
        }
        proxy.signed = Some(gatecast_proxy::auth::SignedSettings {
            jwks_json: serde_json::json!({ "keys": signed.keys }).to_string(),
            policy: gatecast_core::oidc::SignedPolicy {
                audience: signed.audience.clone(),
                max_lifetime_secs: signed.max_lifetime_sec.unwrap_or(gatecast_core::oidc::SIGNED_DEFAULT_LIFETIME_SECS),
                leeway_secs: signed.leeway_sec.unwrap_or(60),
                user_claim: signed.user_claim.clone(),
            },
            cookie_name: signed.cookie_name.clone(),
        });
    }
    match client_address_config(&config.client_address.trusted_proxies, config.client_address.header.as_deref()) {
        Ok(client_address) => proxy.client_address = client_address,
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — clientAddress: {why}");
            std::process::exit(2);
        }
    }
    // The session handoff: the server-wide one (by host) and the routes' own
    // (by route), compiled with their limits (`route_options`).
    {
        let session_path = format!("{}/session", config.control.prefix);
        let server_session = match config.session.as_ref().and_then(hosted_session).map(|s| gatecast_proxy::session::from_json_with(&s, &session_path, false, kms_factory.as_deref())).transpose() {
            Ok(s) => s,
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                std::process::exit(2);
            }
        };
        let routes = proxy.policy.as_ref().map(|p| p.router.routes().to_vec()).unwrap_or_default();
        let compiled = gatecast_proxy::route_options::compile_with(&routes, &session_path, |_| None, kms_factory.as_deref()).and_then(|options| {
            let cookie = gatecast_proxy::route_options::session_cookie(server_session.as_ref(), &options)?;
            Ok((options, cookie))
        });
        let (options, cookie) = match compiled {
            Ok(c) => c,
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                std::process::exit(2);
            }
        };
        if server_session.is_some() || !options.sessions.is_empty() {
            // ⚠ Never on a trusted surface: provenance there is identity, and a
            // session endpoint would mint for whoever reached it.
            if config.provenance.surface_trusted {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — session: the surface is trusted; the session endpoint is refused there (docs/SESSION.md)");
                std::process::exit(2);
            }
            if proxy.policy.is_none() {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — session needs routes (the endpoint is served by the routing pipeline)");
                std::process::exit(2);
            }
        }
        proxy.session_cookie = cookie;
        proxy.session = server_session.map(Arc::new);
        proxy.route_sessions = options.sessions;
        proxy.route_caps = options.caps;
        route_rate = options.rate;
    }
    if let Some(tls) = config.tls.as_ref().filter(|t| !t.tcp) {
        // QUIC only: a TLS block that secures nothing, or asks for client
        // certificates where none are checked, is a configuration mistake.
        if tls.http3_port.is_none() {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — tls.tcp is false and tls.http3Port is unset: the certificate would secure nothing");
            std::process::exit(2);
        }
        if !tls.client_ca.is_empty() || tls.client_cert.is_some() {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — tls.clientCa/clientCert need tls.tcp (client certificates are checked on TCP only)");
            std::process::exit(2);
        }
    }
    if let Some(tls) = config.tls.as_ref().filter(|t| t.tcp) {
        // TLS on the TCP listener — TypeScript's `tls` option, client
        // certificates included.
        use gatecast_proxy::tls::ClientCertMode;
        let client_cert = match tls.client_cert.as_deref() {
            None => None,
            Some("none") => Some(ClientCertMode::None),
            Some("optional") => Some(ClientCertMode::Optional),
            Some("required") => Some(ClientCertMode::Required),
            Some(other) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — tls.clientCert {other:?} (none | optional | required)");
                std::process::exit(2);
            }
        };
        let options = gatecast_proxy::tls::TlsOptions {
            cert: tls.cert.clone(),
            key: tls.key.clone(),
            client_ca: tls.client_ca.clone(),
            client_cert,
            alpn: None,
        };
        match gatecast_proxy::tls::ReloadingTls::new(options) {
            Ok(reloading) => {
                // Rotated certificates are picked up without a restart.
                let built = reloading.current();
                reloading.watch(gatecast_proxy::tls::RELOAD_INTERVAL);
                proxy.tls_reload = Some(reloading);
                proxy.tls = Some(built.config);
                proxy.client_certs = built.client_certs;
                gatecast_core::dp_info!("gatecast-server:   TLS on tcp/{} (client certificates: {:?})", config.port, proxy.client_certs);
            }
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — tls: {why}");
                std::process::exit(2);
            }
        }
    }
    #[cfg(not(feature = "http3"))]
    if config.tls.as_ref().is_some_and(|t| t.http3_port.is_some()) {
        // Fatal, as a failed bind is: the config ASKED for HTTP/3.
        gatecast_core::dp_error!("gatecast-server: invalid configuration — tls.http3Port is set but this build has no `http3` feature");
        std::process::exit(2);
    }
    #[cfg(feature = "http3")]
    let mut pending_h3 = None;
    #[cfg(feature = "http3")]
    if let Some(tls) = config.tls.as_ref().filter(|t| t.http3_port.is_some()) {
        match parse_tls(&gatecast_proxy::tls::read_pem(&tls.cert).unwrap_or_default(), &gatecast_proxy::tls::read_pem(&tls.key).unwrap_or_default(), "tls.cert") {
            Some((certs, key)) => {
                let h3_port = tls.http3_port.expect("filtered above");
                // `http3BindPort`: bound when a load balancer maps ports;
                // `http3Port` is then only advertised. ⇄ TypeScript.
                let bind = tls.http3_bind_port.unwrap_or(h3_port);
                match Http3Server::bind_any_with(bind, certs, key, quic_options(tls.quic_server_id.as_deref(), tls.quic_config_rotation, "tls.quicServerId")) {
                    Ok(h3) => {
                        let bound = h3.local_addr();
                        follow_renewals(proxy.tls_reload.as_ref(), &tls.cert, &tls.key, &h3);
                        // Shares a ProxyConfig with the TCP listener so a
                        // deployment cannot advertise HTTP/3 that reaches
                        // somewhere else.
                        // ⚠ Draining, not `serve()`. The QUIC listener was
                        // spawned with no shutdown at all, so SIGTERM drained
                        // the TCP server while severing every HTTP/3
                        // connection beside it — carefully graceful on one
                        // protocol and abrupt on the other.
                        let h3_shutdown = Arc::clone(&h3_stop);
                        let h3_drain = gatecast_http3::DrainOptions {
                            pre_stop: std::time::Duration::from_millis(config.drain.pre_stop_ms),
                            drain_timeout: std::time::Duration::from_millis(
                                config.drain.timeout_ms,
                            ),
                        };
                        // Served once `proxy` is final, with that configuration.
                        pending_h3 = Some((h3, h3_shutdown, h3_drain));
                        // ⚠ Without these the QUIC listener runs and NO CLIENT
                        // EVER USES IT: HTTP/3 is discovered through the
                        // `Alt-Svc` header on an HTTP/1.1 or /2 response, so a
                        // listener that is never advertised is a listener that
                        // is never found. The env path set both; the config
                        // path silently did not.
                        let advertised = if bind == h3_port { bound.port() } else { h3_port };
                        proxy.advertise_h3_port = Some(advertised);
                        proxy.alt_svc_max_age = tls.alt_svc_max_age;
                        gatecast_core::dp_info!("gatecast-server: HTTP/3 listening on udp/{}, advertised in Alt-Svc as :{advertised}", bound.port());
                    }
                    Err(err) => {
                        // ⚠ Fatal, not a warning. The config ASKED for HTTP/3;
                        // carrying on would advertise Alt-Svc for a listener
                        // that is not there, sending clients somewhere dead.
                        gatecast_core::dp_error!("gatecast-server: HTTP/3 failed to bind udp/{bind}: {err}");
                        std::process::exit(2);
                    }
                }
            }
            None => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — tls.cert/tls.key are not valid PEM");
                std::process::exit(2);
            }
        }
    }

    if let Some(stun) = &config.stun {
        start_stun(stun.port, stun.host.as_deref().unwrap_or("0.0.0.0")).await;
    }

    proxy.callback_base_url = config.callback_base_url.clone();
    proxy.connection_headers = config.connection_metadata.headers.iter().map(|h| h.to_ascii_lowercase()).collect();
    let mut pubsub = config.pubsub.unwrap_or_default().into_config();
    let gossip = resolve_gossip(
        Ok(config.gossip.as_ref().map(config::GossipFileConfig::to_config)),
        config.cluster,
        pubsub.peer.secret.clone(),
        &proxy.internal_cidrs,
    );
    pubsub.peer.gossip = gossip.is_some();
    if rate_limits.is_some() || !route_rate.is_empty() {
        let (limiter, store) = rate_limits.unwrap_or((None, gatecast_core::rate_limit::Store::Local));
        let merged = match limiter {
            Some(l) => gatecast_core::rate_limit::Limiter::new([l.limits().to_vec(), route_rate].concat()),
            None => gatecast_core::rate_limit::Limiter::new(route_rate),
        };
        let limiter = match merged {
            Ok(l) => Some(l),
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                std::process::exit(2);
            }
        };
        let redis = pubsub.redis.url.as_deref().map(|url| (url, pubsub.redis.key_prefix.as_deref()));
        match gatecast_proxy::rate_store::build(limiter, store, redis) {
            Ok(limiter) => proxy.limiter = limiter,
            Err(why) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                std::process::exit(2);
            }
        }
    }
    attach_replay(proxy.control.as_ref(), policy_routes(&proxy), &pubsub.redis);
    // Connection registries (`connectionRegistry` on a route, docs/REGISTRY.md):
    // the pub-sub Redis unless the route names its own.
    {
        let mut registries = std::collections::HashMap::new();
        for route in policy_routes(&proxy) {
            let Some(rule) = &route.registry else { continue };
            match gatecast_proxy::registry::ConnectionRegistry::new(rule, pubsub.redis.url.as_deref(), pubsub.redis.key_prefix.as_deref()) {
                Ok(registry) => {
                    registries.insert(route.name.clone(), Arc::new(registry));
                }
                Err(why) => {
                    gatecast_core::dp_error!("gatecast-server: invalid configuration — route {:?}: {why}", route.name);
                    std::process::exit(2);
                }
            }
        }
        if !registries.is_empty() {
            match proxy.control.as_ref() {
                Some(plane) => plane.set_registries(registries),
                None => {
                    gatecast_core::dp_error!("gatecast-server: invalid configuration — connectionRegistry needs control endpoints (the connections it registers)");
                    std::process::exit(2);
                }
            }
        }
    }
    let transport = attach_transport(proxy.control.as_ref(), gatecast_proxy::pubsub::build(&pubsub));
    let cluster = enable_cluster(&proxy, config.cluster, transport.as_ref().map(|(t, _)| t.name()), config.cluster_timing.as_ref(), Some(&pubsub.redis), gossip.is_some());
    enable_gossip(cluster.as_ref(), gossip).await;
    let leadership = enable_leadership(&proxy, cluster.as_ref(), Some(&pubsub.redis));
    let presence = enable_presence(&proxy, cluster.as_ref());
    attach_plugins(&mut proxy, config.plugins_dir.as_deref(), config.plugin_limits.limits(), &config.routes).await;
    log_policy_summary(&proxy, config.port, transport.is_some());
    let shared = Arc::new(proxy);
    #[cfg(feature = "http3")]
    if let Some((h3, h3_shutdown, h3_drain)) = pending_h3 {
        tokio::spawn(h3.serve_with_shutdown(
            Arc::new(H3Proxy::shared(Arc::clone(&shared))),
            async move { h3_shutdown.notified().await },
            h3_drain,
        ));
    }
    let server = match gatecast_proxy::HttpServer::bind_any_shared(config.port, shared).await {
        Ok(server) => server,
        Err(err) => {
            gatecast_core::dp_error!("gatecast-server: cannot bind tcp/{}: {err}", config.port);
            std::process::exit(2);
        }
    };
    start_transport(&transport).await;
    if let Some(cluster) = &cluster {
        cluster.start().await;
    }
    if let Some(leadership) = &leadership {
        leadership.start();
    }
    if let Some(presence) = &presence {
        presence.start();
    }
    gatecast_core::dp_info!(
        "gatecast-server: HTTP/1.1 + HTTP/2 listening on tcp/{} -> {}",
        config.port, config.backend
    );

    // ⚠ SIGTERM drains rather than exiting. Kubernetes removes the pod from its
    // Service endpoints and signals CONCURRENTLY, so the pre-stop window keeps
    // serving traffic that was routed here before the orchestrator caught up.
    let drain = gatecast_proxy::DrainOptions {
        pre_stop: std::time::Duration::from_millis(config.drain.pre_stop_ms),
        drain_timeout: std::time::Duration::from_millis(config.drain.timeout_ms),
    };
    server
        .serve_with_drain(
            async {
                let mut term =
                    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    {
                        Ok(signal) => signal,
                        // Cannot install a handler: serve forever rather than
                        // exiting, which is the safer failure for a proxy.
                        Err(_) => return std::future::pending::<()>().await,
                    };
                term.recv().await;
                gatecast_core::dp_info!("gatecast-server: SIGTERM — draining");
                // ⚠ Wake the QUIC listener too. Without this the TCP drain
                // below runs while HTTP/3 keeps accepting, and the process
                // exits underneath it — the connections this whole mechanism
                // exists to protect, severed on a different socket.
                h3_stop.notify_waiters();
            },
            drain,
        )
        .await;
    if let Some(leadership) = &leadership {
        leadership.stop().await;
    }
    if let Some(presence) = &presence {
        presence.stop().await;
    }
    if let Some(cluster) = &cluster {
        cluster.stop().await;
    }
    if let Some((transport, ctx)) = &transport {
        transport.stop(ctx).await;
    }
    gatecast_core::dp_info!("gatecast-server: stopped");
}

/// `clientAddress`, checked — refuses `*` and anything that is not an address
/// or CIDR rather than trusting more than was meant.
fn client_address_config(trusted: &[String], header: Option<&str>) -> Result<gatecast_core::client_address::ClientAddressConfig, String> {
    let header = match header {
        None => gatecast_core::client_address::ClientHeader::default(),
        Some(h) => gatecast_core::client_address::ClientHeader::parse(h).ok_or_else(|| format!("header {h:?} is not x-forwarded-for or forwarded"))?,
    };
    let config = gatecast_core::client_address::ClientAddressConfig::new(trusted, header)?;
    if !config.trusted.is_empty() {
        gatecast_core::dp_info!("gatecast-server:   client address: {} behind {}", header.name(), trusted.join(", "));
    }
    Ok(config)
}

/// The startup "effective policy" summary — TypeScript's `logPolicy`, one
/// `gatecast-server: <line>` per line, rendered by the shared
/// `gatecast_core::policy_summary::describe_policy` (held to the TypeScript's
/// fixture). Printed once the configuration is final, before listening.
fn log_policy_summary(proxy: &gatecast_proxy::ProxyConfig, port: u16, pubsub: bool) {
    use gatecast_core::policy_summary::{describe_policy, SummaryData};
    // The methods this server can verify, as configured.
    let mut available = Vec::new();
    if proxy.oidc.is_some() {
        available.push("oidc".to_string());
    }
    if proxy.signed.is_some() {
        available.push("signed".to_string());
    }
    if !proxy.internal_cidrs.is_empty() {
        available.push("internal".to_string());
    }
    if proxy.mtls.header.is_some() || !matches!(proxy.client_certs, gatecast_proxy::tls::ClientCertCheck::None) {
        available.push("mtls".to_string());
    }
    let runtime = vec![
        "  engine: native (gatecast-server)".to_string(),
        describe_tls(proxy),
        // Honest about the binary: without the OTLP variables it installs no
        // SDK, and the instruments record against the no-op providers.
        telemetry::summary_line(),
    ];
    let mut data = SummaryData::from_policy(
        proxy.policy.as_deref(),
        &proxy.origin_policy,
        port,
        available,
        runtime,
        Some(pubsub),
    );
    if proxy.policy.is_none() {
        // No routes: the server decides nothing, so nothing is refused either.
        data.messaging_none = Some("no routes are configured, so gatecast serves no realtime connections; every request goes to the backend unchecked".to_string());
    }
    for line in describe_policy(&data) {
        gatecast_core::dp_info!("gatecast-server: {line}");
    }
}

/// The summary's TLS line — TypeScript's `describeTls` wording where the two
/// runtimes say the same thing.
fn describe_tls(proxy: &gatecast_proxy::ProxyConfig) -> String {
    use gatecast_proxy::tls::ClientCertCheck;
    let h3 = proxy.advertise_h3_port.map(|p| format!("; HTTP/3 on udp/{p}")).unwrap_or_default();
    if proxy.tls.is_none() {
        return if h3.is_empty() {
            "  tls: terminated upstream (the proxy serves plaintext)".to_string()
        } else {
            format!("  tls: terminated HERE for HTTP/3 only{h3}; TCP serves plaintext")
        };
    }
    let client = match proxy.client_certs {
        ClientCertCheck::None => "client certs: not requested",
        ClientCertCheck::AtHandshake => "client certs: REQUIRED at the handshake",
        ClientCertCheck::After(_) => "client certs: requested, decided by the auth layer",
    };
    format!("  tls: terminated HERE — {client}{h3}")
}

/// A surface's control-endpoint selector: the listed methods, required.
fn control_selector(methods: Vec<String>) -> Option<gatecast_core::auth::AuthSelector> {
    (!methods.is_empty()).then_some(gatecast_core::auth::AuthSelector {
        methods,
        required: true,
    })
}

type Started = Option<(std::sync::Arc<dyn gatecast_proxy::pubsub::PubSubTransport>, gatecast_proxy::pubsub::TransportContext)>;

/// Attach the selected transport to the control plane — refusing to start on
/// a selection this pipeline cannot honour, as the host application does.
fn attach_transport(
    control: Option<&std::sync::Arc<gatecast_proxy::control::ControlPlane>>,
    selected: Result<Option<std::sync::Arc<dyn gatecast_proxy::pubsub::PubSubTransport>>, String>,
) -> Started {
    let transport = match selected {
        Ok(transport) => transport?,
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
            std::process::exit(2);
        }
    };
    let Some(control) = control else {
        gatecast_core::dp_info!("gatecast-server:   pub-sub transport {} ignored — no control endpoints", transport.name());
        return None;
    };
    gatecast_core::dp_info!("gatecast-server:   pub-sub transport: {}", transport.name());
    let ctx = control.attach_transport(std::sync::Arc::clone(&transport));
    Some((transport, ctx))
}

/// Gossip (docs/GOSSIP.md), checked — with the peer transport's secret and
/// the internal networks as its defaults. It needs the cluster: with it off,
/// or anything wrong, this refuses to start (exit 2).
fn resolve_gossip(
    config: Result<Option<gatecast_core::gossip::GossipConfig>, String>,
    cluster: gatecast_core::cluster::ClusterSetting,
    peer_secret: Option<String>,
    internal_cidrs: &[String],
) -> Option<gatecast_core::gossip::GossipSettings> {
    let config = match config {
        Ok(config) => config?,
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
            std::process::exit(2);
        }
    };
    if cluster == gatecast_core::cluster::ClusterSetting::Off {
        gatecast_core::dp_error!("gatecast-server: invalid configuration — gossip needs the cluster (docs/GOSSIP.md): remove \"cluster\": false");
        std::process::exit(2);
    }
    let defaults = gatecast_core::gossip::GossipDefaults { secret: peer_secret, cidrs: internal_cidrs.to_vec() };
    match gatecast_core::gossip::resolve_gossip(&config, &defaults) {
        Ok(settings) => Some(settings),
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
            std::process::exit(2);
        }
    }
}

/// Bind gossip's socket now, so a port in use fails startup (exit 2); it
/// joins when the cluster starts.
async fn enable_gossip(
    cluster: Option<&std::sync::Arc<gatecast_proxy::cluster::Cluster>>,
    settings: Option<gatecast_core::gossip::GossipSettings>,
) {
    let Some(settings) = settings else { return };
    let Some(cluster) = cluster else {
        gatecast_core::dp_info!("gatecast-server:   gossip ignored — no control endpoints, so no cluster");
        return;
    };
    let seeds = settings.seeds.join(", ");
    match cluster.enable_gossip(settings).await {
        Ok(port) => gatecast_core::dp_info!("gatecast-server:   gossip: udp/{port}, seeds {seeds}"),
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: {why}");
            std::process::exit(2);
        }
    }
}

/// `GOSSIP_*`: `None` when none is set.
fn env_gossip_config() -> Result<Option<gatecast_core::gossip::GossipConfig>, String> {
    const NAMES: [&str; 5] = ["GOSSIP_PORT", "GOSSIP_SEEDS", "GOSSIP_SECRET", "GOSSIP_CIDRS", "GOSSIP_INTERVAL_MS"];
    if NAMES.iter().all(|name| env(name).is_none()) {
        return Ok(None);
    }
    let number = |name: &str| env(name).map(|v| v.trim().parse::<u64>().map_err(|_| format!("{name} must be a whole number"))).transpose();
    Ok(Some(gatecast_core::gossip::GossipConfig {
        port: number("GOSSIP_PORT")?,
        seeds: env("GOSSIP_SEEDS").map(|raw| raw.split(',').map(str::to_string).collect()).unwrap_or_default(),
        secret: env("GOSSIP_SECRET"),
        cidrs: env("GOSSIP_CIDRS"),
        interval_ms: number("GOSSIP_INTERVAL_MS")?,
    }))
}

/// Join the cluster (docs/CLUSTER.md): announce over the transport (or by
/// gossip), forward pod-addressed URLs — only when the setting, a route, or
/// gossip needs it. Routable only with `callback_base_url`.
fn enable_cluster(
    config: &gatecast_proxy::ProxyConfig,
    setting: gatecast_core::cluster::ClusterSetting,
    transport: Option<&str>,
    timing: Option<&config::ClusterTimingConfig>,
    redis: Option<&gatecast_proxy::pubsub::RedisConfig>,
    gossip: bool,
) -> Option<std::sync::Arc<gatecast_proxy::cluster::Cluster>> {
    let control = config.control.as_ref()?;
    // ⚠ The peer transport turns the cluster on under Auto (docs/CLUSTER.md), and
    // so does gossip (docs/GOSSIP.md); Off still wins (gossip with Off is refused).
    if !(gatecast_core::cluster::cluster_enabled_with(setting, policy_routes(config), transport) || gossip) {
        return None;
    }
    let base = gatecast_proxy::cluster_base(config);
    let redis = redis.and_then(|r| r.url.as_deref().map(|url| (url, r.key_prefix.as_deref())));
    let cluster = control.enable_cluster(base.as_deref(), redis);
    if let Some(timing) = timing {
        cluster.set_timing(
            timing.interval_ms.unwrap_or(gatecast_core::cluster::HELLO_INTERVAL_MS),
            timing.lease_ms.unwrap_or(gatecast_core::cluster::LEASE_MS),
        );
    }
    match cluster.base() {
        Some(base) => gatecast_core::dp_info!("gatecast-server:   cluster: on (instance {}, reached at {base})", cluster.tag()),
        None => gatecast_core::dp_info!("gatecast-server:   cluster: on (instance {}, no callbackBaseUrl: known, not routable)", cluster.tag()),
    }
    Some(cluster)
}

/// Topic leadership (docs/LEADERSHIP.md) from the routes' `leadership`: kept
/// in the app's Redis when one is configured, else by the transport, else in
/// memory. It needs the cluster: a configuration that forces it off is refused.
fn enable_leadership(
    config: &gatecast_proxy::ProxyConfig,
    cluster: Option<&std::sync::Arc<gatecast_proxy::cluster::Cluster>>,
    redis: Option<&gatecast_proxy::pubsub::RedisConfig>,
) -> Option<std::sync::Arc<gatecast_proxy::leadership::Leadership>> {
    let rules = match gatecast_core::leadership::LeadershipRules::from_routes(policy_routes(config)) {
        Ok(rules) if rules.is_empty() => return None,
        Ok(rules) => rules,
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
            std::process::exit(2);
        }
    };
    let control = config.control.as_ref()?;
    let Some(cluster) = cluster else {
        gatecast_core::dp_error!("gatecast-server: invalid configuration — leadership needs the cluster (docs/LEADERSHIP.md): remove \"cluster\": false");
        std::process::exit(2);
    };
    let redis = redis.and_then(|r| r.url.as_deref().map(|url| (url, r.key_prefix.as_deref())));
    let count = rules.rules.len();
    let leadership = gatecast_proxy::leadership::Leadership::new(control, rules, std::sync::Arc::clone(cluster), redis);
    let kept = match leadership.mode() {
        gatecast_proxy::leadership::LeadershipMode::Redis => "in Redis",
        gatecast_proxy::leadership::LeadershipMode::Transport => "by the transport (eventually agreed: docs/LEADERSHIP.md)",
        gatecast_proxy::leadership::LeadershipMode::Memory => "in memory (one instance)",
    };
    gatecast_core::dp_info!("gatecast-server:   leadership: {count} topic rule{}, kept {kept}", if count == 1 { "" } else { "s" });
    control.set_leadership(std::sync::Arc::clone(&leadership));
    Some(leadership)
}

/// Presence (docs/PRESENCE.md) from the routes' `presence`: shared by the
/// transport when there is one, else in memory. It needs the cluster: a
/// configuration that forces it off is refused.
fn enable_presence(
    config: &gatecast_proxy::ProxyConfig,
    cluster: Option<&std::sync::Arc<gatecast_proxy::cluster::Cluster>>,
) -> Option<std::sync::Arc<gatecast_proxy::presence::Presence>> {
    let rules = match gatecast_core::presence::presence_rules_from_routes(policy_routes(config)) {
        Ok(rules) if rules.is_empty() => return None,
        Ok(rules) => rules,
        Err(why) => {
            gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
            std::process::exit(2);
        }
    };
    let control = config.control.as_ref()?;
    let Some(cluster) = cluster else {
        gatecast_core::dp_error!("gatecast-server: invalid configuration — presence needs the cluster (docs/PRESENCE.md): remove \"cluster\": false");
        std::process::exit(2);
    };
    let count = rules.len();
    let presence = gatecast_proxy::presence::Presence::new(control, rules, std::sync::Arc::clone(cluster));
    let kept = match presence.mode() {
        gatecast_proxy::presence::PresenceMode::Transport => "shared by the transport",
        gatecast_proxy::presence::PresenceMode::Memory => "in memory (one instance)",
    };
    gatecast_core::dp_info!("gatecast-server:   presence: {count} topic rule{}, {kept}", if count == 1 { "" } else { "s" });
    control.set_presence(std::sync::Arc::clone(&presence));
    Some(presence)
}

/// The configured routes, in the router's precedence.
fn policy_routes(config: &gatecast_proxy::ProxyConfig) -> &[gatecast_core::route::Route] {
    config.policy.as_ref().map(|policy| policy.router.routes()).unwrap_or(&[])
}

/// Replay (docs/REPLAY.md) from the routes' `replay` settings, in the router's
/// precedence — using the app's Redis when one is configured, memory always.
fn attach_replay(
    control: Option<&std::sync::Arc<gatecast_proxy::control::ControlPlane>>,
    routes: &[gatecast_core::route::Route],
    redis: &gatecast_proxy::pubsub::RedisConfig,
) {
    let Some(control) = control else { return };
    let redis = redis.url.as_deref().map(|url| (url, redis.key_prefix.as_deref()));
    if let Some(replay) = gatecast_proxy::replay::Replay::from_routes(routes, control.instance_id(), redis) {
        gatecast_core::dp_info!(
            "gatecast-server:   replay: on ({})",
            if redis.is_some() { "Redis, memory fallback" } else { "memory" }
        );
        replay.warm();
        control.set_replay(replay);
    }
}

/// Start it once listening. Loud, not fatal: this pod still serves its own
/// subscribers — except `peer`, whose start fails only on its configuration
/// (nowhere peers could connect), which is refused like any other.
async fn start_transport(started: &Started) {
    if let Some((transport, ctx)) = started {
        if let Err(why) = transport.start(ctx).await {
            if transport.name() == "peer" {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {why}");
                std::process::exit(2);
            }
            gatecast_core::dp_error!("gatecast-server: pub-sub transport {} failed to start: {why}", transport.name());
        }
    }
}

/// The pub-sub section from the environment — the same names the host application reads.
/// `pluginLimits` from the (deprecated) environment: `PLUGIN_MEMORY_BYTES`,
/// `PLUGIN_TIMEOUT_MS`, `PLUGIN_INSTANCES`, `PLUGIN_ALLOW_HTTP` (a list).
fn env_plugin_limits() -> gatecast_components::Limits {
    let defaults = gatecast_components::Limits::default();
    let number = |name: &str| {
        env(name).map(|v| match v.trim().parse::<u64>() {
            Ok(n) => n,
            Err(_) => {
                gatecast_core::dp_error!("gatecast-server: invalid configuration — {name} must be a whole number");
                std::process::exit(2);
            }
        })
    };
    gatecast_components::Limits {
        memory_bytes: number("PLUGIN_MEMORY_BYTES").unwrap_or(defaults.memory_bytes),
        timeout_ms: number("PLUGIN_TIMEOUT_MS").unwrap_or(defaults.timeout_ms),
        instances: number("PLUGIN_INSTANCES").map_or(defaults.instances, |n| u32::try_from(n).unwrap_or(u32::MAX)),
        allow_http: env("PLUGIN_ALLOW_HTTP").map_or(defaults.allow_http, |raw| gatecast_core::config::split_list(Some(&raw))),
    }
}

fn env_pubsub_config() -> Result<gatecast_proxy::pubsub::PubSubConfig, String> {
    use gatecast_proxy::pubsub::{
        AmqpConfig, GcpPubSubConfig, KafkaConfig, KinesisConfig, MqttConfig, MulticastConfig, NatsConfig, PostgresConfig,
        PubSubConfig, RedisConfig, Selection, SnsConfig,
    };
    let number = |name: &str| env(name).map(|v| v.trim().parse::<u64>().map_err(|_| format!("{name} must be a whole number"))).transpose();
    let flag = |name: &str| env(name).map(|v| matches!(v.trim(), "1" | "true" | "yes" | "on"));
    let callback_headers = match env("ES_PUBSUB_CALLBACK_HEADERS") {
        None => Vec::new(),
        Some(raw) => match serde_json::from_str::<std::collections::BTreeMap<String, String>>(&raw) {
            Ok(map) => map.into_iter().collect(),
            Err(_) => return Err("ES_PUBSUB_CALLBACK_HEADERS must be a JSON object of strings".into()),
        },
    };
    Ok(PubSubConfig {
        select: match env("PUBSUB_PLUGIN") {
            None => Selection::Automatic,
            Some(v) if v.trim() == "false" => Selection::Disabled,
            Some(name) => Selection::Named(name.trim().to_string()),
        },
        redis: RedisConfig { url: env("REDIS_URL"), key_prefix: env("REDIS_KEY_PREFIX") },
        elasticsearch: gatecast_proxy::pubsub::elasticsearch::ElasticsearchConfig {
            url: env("ES_PUBSUB_URL"),
            index: env("ES_PUBSUB_INDEX"),
            api_key: env("ES_PUBSUB_API_KEY"),
            username: env("ES_PUBSUB_USERNAME"),
            password: env("ES_PUBSUB_PASSWORD"),
            ttl_seconds: number("ES_PUBSUB_TTL_SECONDS")?,
            max_subscribers: number("ES_PUBSUB_MAX_SUBSCRIBERS")?,
            callback_headers,
        },
        sns: SnsConfig {
            topic_arn: env("SNS_TOPIC_ARN"),
            endpoint_url: env("SNS_ENDPOINT_URL"),
            verify_signatures: flag("SNS_VERIFY_SIGNATURES"),
            // The AWS SDK resolves region and endpoint itself (AWS_REGION,
            // AWS_ENDPOINT_URL), as TypeScript's does.
            region: None,
            aws_endpoint: None,
        },
        multicast: MulticastConfig {
            address: env("MULTICAST_ADDRESS"),
            enabled: flag("MULTICAST_ENABLED"),
            port: number("MULTICAST_PORT")?.map(|p| p as u16),
            interface_address: env("MULTICAST_INTERFACE"),
            ttl: number("MULTICAST_TTL")?.map(|t| t as u32),
            loopback: flag("MULTICAST_LOOPBACK"),
            max_bytes: number("MULTICAST_MAX_BYTES")?.map(|m| m as usize),
            secret: env("MULTICAST_SECRET"),
        },
        nats: NatsConfig {
            servers: env("NATS_SERVERS"),
            token: env("NATS_TOKEN"),
            user: env("NATS_USER"),
            pass: env("NATS_PASS"),
            subject_prefix: env("PUBSUB_SUBJECT_PREFIX"),
        },
        kafka: KafkaConfig {
            brokers: env("KAFKA_BROKERS"),
            topic: env("KAFKA_TOPIC"),
            ssl: flag("KAFKA_SSL"),
            sasl_mechanism: env("KAFKA_SASL_MECHANISM"),
            sasl_username: env("KAFKA_SASL_USERNAME"),
            sasl_password: env("KAFKA_SASL_PASSWORD"),
            group_prefix: env("KAFKA_GROUP_PREFIX"),
        },
        mqtt: MqttConfig {
            url: env("MQTT_URL"),
            username: env("MQTT_USERNAME"),
            password: env("MQTT_PASSWORD"),
            qos: number("MQTT_QOS")?.map(|q| q.min(255) as u8),
            subject_prefix: env("PUBSUB_SUBJECT_PREFIX"),
            tls: match (env("MQTT_TLS_CA"), env("MQTT_TLS_CERT"), env("MQTT_TLS_KEY")) {
                (None, None, None) => None,
                (ca, cert, key) => Some(gatecast_proxy::pubsub::MqttTls { ca, cert, key }),
            },
            client_id_prefix: env("MQTT_CLIENT_ID_PREFIX"),
        },
        amqp: AmqpConfig { url: env("AMQP_URL"), exchange: env("AMQP_EXCHANGE"), subject_prefix: env("PUBSUB_SUBJECT_PREFIX") },
        gcp_pubsub: GcpPubSubConfig {
            topic: env("GCP_PUBSUB_TOPIC"),
            project_id: env("GCP_PROJECT_ID"),
            subscription_prefix: env("GCP_PUBSUB_SUBSCRIPTION_PREFIX"),
            emulator_host: env("PUBSUB_EMULATOR_HOST"),
        },
        kinesis: KinesisConfig {
            stream_name: env("KINESIS_STREAM_NAME"),
            poll_interval_ms: number("KINESIS_POLL_INTERVAL_MS")?,
            shard_refresh_ms: number("KINESIS_SHARD_REFRESH_MS")?,
            region: None,
            aws_endpoint: None,
        },
        postgres: PostgresConfig { url: env("POSTGRES_PUBSUB_URL"), channel: env("POSTGRES_PUBSUB_CHANNEL") },
        peer: gatecast_core::peer::PeerConfig {
            dns: env("PEER_DNS"),
            urls: env("PEER_URLS").map(|raw| gatecast_core::peer::peer_urls_from_str(&raw)).unwrap_or_default(),
            secret: env("PEER_SECRET"),
            resolve_interval_ms: number("PEER_RESOLVE_INTERVAL_MS")?,
            cidrs: env("PEER_CIDRS"),
            queue_messages: number("PEER_QUEUE_MESSAGES")?,
            queue_bytes: number("PEER_QUEUE_BYTES")?,
            gossip: false,
        },
    })
}

/// The configured control endpoints plus `ready`, which every listener serves.
fn with_ready(endpoints: &[String]) -> Vec<String> {
    let mut out = endpoints.to_vec();
    if !out.iter().any(|e| e == "ready") {
        out.push("ready".into());
    }
    out
}
