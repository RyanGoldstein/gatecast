//! Control endpoints and where they are served.
//!
//! ## Derivation, not configuration
//!
//! Which of `client`, `worker`, `message`, `callback` and `publish` exist
//! follows from what the loaded routes can DO. An endpoint nothing needs should
//! not be reachable — and this is not a tidiness argument. The proxy served an
//! anonymous message bus on a telemetry hostname for exactly as long as
//! `publish` and `callback` existed on a deployment with no route using them.
//!
//! ## Placement needs no new concept
//!
//! An endpoint's *audience* is intrinsic ([`BACKEND_ENDPOINTS`] vs
//! [`FRONTEND_ENDPOINTS`]), and the deployment's half of the answer is already
//! declared as `trusted` — which means "not reachable from the public internet",
//! precisely the question being asked. So backend-facing endpoints go to the
//! trusted surface when one exists, and with none they land on the surface
//! serving proxied traffic, which is the single-surface shape. The startup
//! warning about an ungated `publish` is what says so out loud.
//!
//! ## Default-deny
//!
//! Capabilities are `false` unless a route declares them. A route assembled from
//! configuration with the field absent must land on deny — invariant 1.

/// Every control endpoint, in a stable order.
pub const CONTROL_ENDPOINTS: [&str; 7] = ["publish", "callback", "message", "client", "worker", "config", "ready"];

/// Called by an OPERATOR — never derived, opt-in per surface (TypeScript's
/// `OPERATOR_ENDPOINTS`): `config` changes how every request is served.
pub const OPERATOR_ENDPOINTS: [&str; 1] = ["config"];

/// Called by backends, not browsers.
pub const BACKEND_ENDPOINTS: [&str; 2] = ["publish", "callback"];

/// Called by browsers.
pub const FRONTEND_ENDPOINTS: [&str; 3] = ["message", "client", "worker"];

pub const DEFAULT_PREFIX: &str = "/_";

/// What the loaded routes are collectively able to do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RouteCapabilities {
    /// Some route may hold a WebSocket or SSE connection.
    pub messaging: bool,
    /// Some route publishes through a cross-instance transport.
    pub pubsub: bool,
    /// The browser tools without messaging: a session is configured, or
    /// `browserTools` — `client` and `worker`, not `message`. ⇄ TypeScript.
    pub browser_tools: bool,
}

/// The control endpoints a set of capabilities requires.
pub fn endpoints_for(capabilities: RouteCapabilities) -> Vec<&'static str> {
    let mut needed: Vec<&'static str> = Vec::new();

    // ⚠ `publish` requires a TRANSPORT, deliberately.
    //
    // Local fan-out is not a standalone feature — it is the optimisation that
    // skips a network hop for subscribers who happen to be on this pod, which is
    // why every transport excludes them. Serving `publish` without a transport
    // therefore serves the optimisation with nothing to optimise: on any
    // deployment with more than one replica it silently reaches only the
    // subscribers sharing a pod with the publisher. Absent beats silently lossy.
    if capabilities.pubsub {
        needed.push("publish");
    }

    // Readiness: every surface a load balancer or kubelet might probe.
    needed.push("ready");

    // The served script without messaging: sessions and diagnose.
    if capabilities.browser_tools {
        needed.extend(["client", "worker"]);
    }

    if !capabilities.messaging {
        needed.sort_by_key(|e| CONTROL_ENDPOINTS.iter().position(|c| c == e).unwrap_or(usize::MAX));
        return needed;
    }

    // Backend-facing, and NOT pub-sub-specific: `callback` is how a backend
    // pushes a message to ONE browser connection — the basic server-to-browser
    // primitive, needed by any route holding a connection.
    needed.push("callback");
    // Browser-facing: the client bundle, the SharedWorker it starts, and the
    // client's write path.
    needed.extend(FRONTEND_ENDPOINTS);
    needed.sort();
    needed.dedup();

    // Canonical order, so two deployments with the same capabilities produce
    // identical startup output and can be diffed.
    needed.sort_by_key(|e| CONTROL_ENDPOINTS.iter().position(|c| c == e).unwrap_or(usize::MAX));
    needed
}

/// One surface as configured — TypeScript's `SurfaceConfig`, plus its name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SurfaceConfig {
    pub name: String,
    /// Port to bind. `None` shares the main proxy port — and inherits that
    /// port's exposure: a surface sharing a public port is not private however
    /// it is named.
    pub port: Option<u16>,
    /// Path prefix for this surface's control endpoints. Default `/_`.
    pub prefix: Option<String>,
    /// An explicit list OPTS OUT of derivation entirely — see [`resolve_surfaces`].
    pub endpoints: Option<Vec<String>>,
    /// How this surface authenticates its control endpoints. `None` is
    /// TypeScript's `undefined`; `Some(AuthSelector::none())` is `false`.
    pub auth: Option<crate::auth::AuthSelector>,
    /// Terminate TLS on this surface's own port. `None` inherits the
    /// server-wide setting; `Some(false)` keeps the surface plaintext.
    pub tls: Option<bool>,
    /// Declared unreachable from the public internet.
    pub trusted: bool,
    /// Serves proxied (non-control) traffic.
    pub proxy: bool,
}

/// A surface with every default filled in — TypeScript's `ResolvedSurface`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSurface {
    pub name: String,
    pub port: u16,
    /// Leading slash, no trailing slash.
    pub prefix: String,
    pub tls: Option<bool>,
    /// Explicit lists keep their order (duplicates dropped); derived ones are
    /// canonical.
    pub endpoints: Vec<String>,
    pub auth: Option<crate::auth::AuthSelector>,
    pub trusted: bool,
    pub proxy: bool,
    /// Has a port to itself (anything but the proxy port).
    pub dedicated: bool,
}

impl ResolvedSurface {
    /// The single-surface shape: `main`, untrusted, proxying, on the proxy
    /// port, hosting `endpoints` under `prefix`.
    pub fn main(prefix: &str, endpoints: Vec<String>) -> Self {
        ResolvedSurface {
            name: "main".to_string(),
            port: 0,
            prefix: normalize_prefix(prefix),
            tls: None,
            endpoints,
            auth: None,
            trusted: false,
            proxy: true,
            dedicated: false,
        }
    }

    pub fn hosts(&self, endpoint: &str) -> bool {
        self.endpoints.iter().any(|e| e == endpoint)
    }
}

/// TypeScript's `ResolveSurfacesInput`.
#[derive(Debug, Clone, Default)]
pub struct ResolveSurfacesInput<'a> {
    /// Declared surfaces, in declaration order. Empty: one default surface.
    pub surfaces: &'a [SurfaceConfig],
    /// The proxy's main port, for surfaces that name none.
    pub proxy_port: u16,
    /// Name of the default surface when none is declared. Default `main`.
    pub default_name: Option<&'a str>,
    /// What the routes can do. `None` serves every endpoint on a default
    /// surface and derives nothing for declared ones (TypeScript's absent
    /// `capabilities`).
    pub capabilities: Option<RouteCapabilities>,
}

/// Normalise a prefix to a leading slash and no trailing slash.
pub fn normalize_prefix(prefix: &str) -> String {
    let with_slash = if prefix.starts_with('/') { prefix.to_string() } else { format!("/{prefix}") };
    if with_slash.len() > 1 && with_slash.ends_with('/') {
        with_slash[..with_slash.len() - 1].to_string()
    } else {
        with_slash
    }
}

/// Which of the needed endpoints belong to one surface (TypeScript's
/// `derivedFor`).
///
/// Backend-facing endpoints go to the surface declared `trusted`, when there
/// is one — `trusted` already means "not reachable from the public internet",
/// which is precisely the question. With none, backend endpoints land on the
/// first surface (the single-surface shape) and the ungated-publish warning
/// fires. Frontend endpoints avoid the trusted surface when there is an
/// alternative: a browser cannot reach it, so serving them there would serve
/// them nowhere.
fn derived_for(name: &str, needed: &[&'static str], trusted_name: Option<&str>, all: &[&str]) -> Vec<String> {
    let backend_host = trusted_name.or_else(|| all.first().copied());
    let frontend_host = all.iter().find(|n| Some(**n) != trusted_name).copied().or_else(|| all.first().copied());
    needed
        .iter()
        .filter(|endpoint| {
            let host = if BACKEND_ENDPOINTS.contains(endpoint) { backend_host } else { frontend_host };
            host == Some(name)
        })
        .map(|e| e.to_string())
        .collect()
}

/// Resolve surface configuration into a complete, validated set —
/// TypeScript's `resolveSurfaces`, errors worded identically.
///
/// ⚠ Refuses configuration that cannot mean anything — an unknown endpoint,
/// one endpoint on two surfaces, two proxying surfaces — because each would
/// otherwise show up as a mystery 404 on something someone believed they had
/// configured.
///
/// ⚠ **Derivation only happens when NO surface names its own `endpoints`.** An
/// explicit list still wins — and silently opts that deployment out of
/// derivation, so it then has to be kept in step with the handlers by hand.
pub fn resolve_surfaces(input: &ResolveSurfacesInput) -> Result<Vec<ResolvedSurface>, String> {
    let default_name = input.default_name.unwrap_or("main");

    // Nothing configured: one surface hosting everything the routes need.
    if input.surfaces.is_empty() {
        let endpoints = match input.capabilities {
            Some(c) => endpoints_for(c).into_iter().map(str::to_string).collect(),
            // The pre-3.0 shape: everything.
            None => CONTROL_ENDPOINTS.iter().map(|e| e.to_string()).collect(),
        };
        return Ok(vec![ResolvedSurface {
            name: default_name.to_string(),
            port: input.proxy_port,
            prefix: DEFAULT_PREFIX.to_string(),
            tls: None,
            endpoints,
            auth: None,
            trusted: false,
            proxy: true,
            // It IS the proxy port: a "dedicated" one would bind it twice.
            dedicated: false,
        }]);
    }

    let needed = input.capabilities.map(endpoints_for);
    let derivable = needed.is_some() && input.surfaces.iter().all(|s| s.endpoints.is_none());
    let trusted_name = input.surfaces.iter().find(|s| s.trusted).map(|s| s.name.as_str());
    let names: Vec<&str> = input.surfaces.iter().map(|s| s.name.as_str()).collect();

    let mut resolved = Vec::with_capacity(input.surfaces.len());
    for config in input.surfaces {
        for endpoint in config.endpoints.iter().flatten() {
            if !CONTROL_ENDPOINTS.contains(&endpoint.as_str()) {
                return Err(format!(
                    "Surface \"{}\" lists unknown control endpoint \"{endpoint}\". Valid endpoints: {}.",
                    config.name,
                    CONTROL_ENDPOINTS.join(", ")
                ));
            }
        }
        let port = config.port.unwrap_or(input.proxy_port);
        let endpoints = match (&config.endpoints, &needed) {
            (Some(list), _) => {
                let mut unique: Vec<String> = Vec::new();
                for e in list {
                    if !unique.contains(e) {
                        unique.push(e.clone());
                    }
                }
                unique
            }
            (None, Some(needed)) if derivable => derived_for(&config.name, needed, trusted_name, &names),
            _ => Vec::new(),
        };
        resolved.push(ResolvedSurface {
            name: config.name.clone(),
            port,
            prefix: normalize_prefix(config.prefix.as_deref().unwrap_or(DEFAULT_PREFIX)),
            tls: config.tls,
            endpoints,
            auth: config.auth.clone(),
            trusted: config.trusted,
            proxy: config.proxy,
            dedicated: port != input.proxy_port,
        });
    }

    // An endpoint hosted twice has no defined winner.
    let mut owner: Vec<(&str, &str)> = Vec::new();
    for surface in &resolved {
        for endpoint in &surface.endpoints {
            if let Some((_, existing)) = owner.iter().find(|(e, _)| *e == endpoint.as_str()) {
                return Err(format!(
                    "Control endpoint \"{endpoint}\" is claimed by both surface \"{existing}\" and surface \"{}\". \
                     Each endpoint belongs to exactly one surface.",
                    surface.name
                ));
            }
            owner.push((endpoint.as_str(), surface.name.as_str()));
        }
    }

    // Exactly one surface serves proxied traffic: taking the first would leave
    // the second declared-but-inert — a wrong answer with no error.
    let proxying: Vec<&ResolvedSurface> = resolved.iter().filter(|s| s.proxy).collect();
    if proxying.len() > 1 {
        return Err(format!(
            "Surfaces {} all set `proxy: true`, but only one surface can serve proxied traffic. \
             Pick one; the others host control endpoints only.",
            proxying.iter().map(|s| format!("\"{}\"", s.name)).collect::<Vec<_>>().join(", ")
        ));
    }
    // ⚠ Proxied traffic is served on the PROXY port. A proxying surface given a
    // port of its own would leave both ports refusing it — nothing served,
    // nothing said.
    if let Some(surface) = proxying.first().filter(|s| s.dedicated) {
        return Err(format!(
            "Surface \"{}\" sets `proxy: true` and its own port {}, but proxied traffic is served on the \
             proxy port {}. Drop its `port`, or set `proxy` on a surface without one.",
            surface.name, surface.port, input.proxy_port
        ));
    }

    // Two surfaces may share a port AND a prefix: dispatch is by endpoint, and
    // each endpoint has exactly one owner.
    Ok(resolved)
}

/// Ports needing their own listener — everything but the proxy port, sorted.
pub fn dedicated_ports(surfaces: &[ResolvedSurface]) -> Vec<u16> {
    let mut ports: Vec<u16> = surfaces.iter().filter(|s| s.dedicated).map(|s| s.port).collect();
    ports.sort_unstable();
    ports.dedup();
    ports
}

/// The surface hosting a control endpoint, if any.
pub fn surface_for<'a>(surfaces: &'a [ResolvedSurface], endpoint: &str) -> Option<&'a ResolvedSurface> {
    surfaces.iter().find(|s| s.hosts(endpoint))
}

/// The surfaces bound to `port`, LONGEST prefix first — `/_/ingest` must
/// be tried before `/_`, or the shorter prefix swallows its requests.
pub fn surfaces_on(surfaces: &[ResolvedSurface], port: u16) -> Vec<ResolvedSurface> {
    let mut on: Vec<ResolvedSurface> = surfaces.iter().filter(|s| s.port == port).cloned().collect();
    // Stable: equal lengths keep declaration order, as TypeScript's sort.
    on.sort_by_key(|s| std::cmp::Reverse(s.prefix.len()));
    on
}

/// Which control endpoint `path` addresses on `surface`, if it hosts it.
pub fn control_endpoint_at(path: &str, surface: &ResolvedSurface) -> Option<&'static str> {
    let prefix = surface.prefix.as_str();
    let hosted = |e: &'static str| surface.hosts(e).then_some(e);
    // ⚠ As TypeScript: the query is cut for `publish` (a topic) and the
    // connection paths, but `client`/`worker`/`config` match the WHOLE url.
    if let Some(topic) = path.strip_prefix(prefix).and_then(|r| r.strip_prefix("/publish/")) {
        if !topic.split('?').next().unwrap_or("").is_empty() {
            return hosted("publish");
        }
    }
    // A pod-addressed URL names the endpoint after its tag (docs/CLUSTER.md).
    if let Some(routed) = crate::cluster::parse_routed_path(path, prefix) {
        let endpoint = crate::cluster::routed_endpoint(&routed.rest);
        return crate::cluster::ROUTABLE_ENDPOINTS.iter().find(|e| **e == endpoint).and_then(|e| hosted(e));
    }
    match crate::messaging::parse_control_path(path, prefix) {
        Some(crate::messaging::ControlPath::Callback { .. }) => return hosted("callback"),
        Some(crate::messaging::ControlPath::Message { .. }) => return hosted("message"),
        None => {}
    }
    // The peer transport's listener (docs/PEER-TRANSPORT.md) rides on the surface
    // hosting `callback`: other instances already reach that one.
    let peer = format!("{prefix}{}", crate::peer::PEER_PATH);
    if path == peer || path.strip_prefix(peer.as_str()).is_some_and(|rest| rest.starts_with('?')) {
        return hosted("callback");
    }
    if let Some(bundle) = bundle_path(path, prefix) {
        return hosted(bundle.endpoint);
    }
    if path == format!("{prefix}/config") {
        return hosted("config");
    }
    if path == format!("{prefix}/ready") || path.starts_with(&format!("{prefix}/ready?")) {
        return hosted("ready");
    }
    None
}

/// A prebuilt browser bundle (`dist/served/*.js`), given the two values a
/// server decides: one function around it, called with them — TypeScript's
/// `wrapServed`, byte for byte.
pub fn wrap_served(bundle: &str, control_prefix: &str, connection_path: &str) -> String {
    wrap_served_client(bundle, control_prefix, connection_path, None)
}

/// [`wrap_served`] for the client, naming its worker by hash (`workerHash`),
/// so the worker is loaded by its versioned URL — TypeScript's `wrapServed`
/// with its fourth argument.
pub fn wrap_served_client(bundle: &str, control_prefix: &str, connection_path: &str, worker_hash: Option<&str>) -> String {
    let mut values = crate::json::Map::new();
    values.insert("controlPrefix".into(), crate::json::Value::String(control_prefix.into()));
    values.insert("connectionPath".into(), crate::json::Value::String(connection_path.into()));
    if let Some(hash) = worker_hash {
        values.insert("workerHash".into(), crate::json::Value::String(hash.into()));
    }
    format!("(function (__gatecastServed) {{\n{bundle}\n}})({});\n", crate::json::Value::Object(values).to_string())
}

/// A bundle's version in its URL: the first 16 hex digits of the SHA-256 of
/// the bytes served. TypeScript's `bundleHash`.
pub fn bundle_hash(bytes: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(bytes).iter().take(8).map(|b| format!("{b:02x}")).collect()
}

/// One of the browser bundles' paths, parsed ([`bundle_path`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundlePath {
    /// `client` or `worker`.
    pub endpoint: &'static str,
    /// `client.d.ts`, the client's types, rather than a script.
    pub types: bool,
    /// The content hash in a versioned path (`client.<hash>.js`).
    pub hash: Option<String>,
    /// `frame.html` (or `frame`): the page a cross-origin app embeds to reach
    /// the worker ([`frame_html`]). Hosted with the worker.
    pub frame: bool,
    /// `yjs.js` (or `yjs`, `yjs.<hash>.js`): the embedded Yjs a served client
    /// loads for `client.collab(topic)` with no adapter. Hosted with the client.
    pub yjs: bool,
}

/// Which browser bundle a path names, the WHOLE url (no query): `<prefix>/client`,
/// `client.js`, `client.<hash>.js`, `client.d.ts`, `client.<hash>.d.ts`, `worker`,
/// `worker.js`, `worker.<hash>.js`, `yjs`, `yjs.js`, `yjs.<hash>.js`. A hash is 16 lowercase hex digits; anything
/// else is not a bundle path. TypeScript's `bundlePath`, held to the shared corpus
/// `test/fixtures/bundle-paths.json`.
pub fn bundle_path(path: &str, prefix: &str) -> Option<BundlePath> {
    let file = path.strip_prefix(prefix)?.strip_prefix('/')?;
    // The embedded Yjs is the client's: hosted with it. ⇄ TypeScript.
    if file == "yjs" || file == "yjs.js" {
        return Some(BundlePath { endpoint: "client", types: false, hash: None, frame: false, yjs: true });
    }
    if let Some(hash) = file.strip_prefix("yjs.").and_then(|r| r.strip_suffix(".js")) {
        let valid = hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        return valid.then(|| BundlePath { endpoint: "client", types: false, hash: Some(hash.to_string()), frame: false, yjs: true });
    }
    // The frame is the worker's, for a page on another origin. ⇄ TypeScript.
    let page = file.split('?').next().unwrap_or("");
    if (page == "frame" || page == "frame.html") && (file == page || file[page.len()..].starts_with('?')) {
        return Some(BundlePath { endpoint: "worker", types: false, hash: None, frame: true, yjs: false });
    }
    for endpoint in ["client", "worker"] {
        if file == endpoint {
            return Some(BundlePath { endpoint, types: false, hash: None, frame: false, yjs: false });
        }
        let Some(rest) = file.strip_prefix(endpoint).and_then(|r| r.strip_prefix('.')) else { continue };
        let (rest, types) = if endpoint == "client" && rest.ends_with("d.ts") {
            (&rest[..rest.len() - "d.ts".len()], true)
        } else {
            (rest.strip_suffix("js")?, false)
        };
        if rest.is_empty() {
            return Some(BundlePath { endpoint, types, hash: None, frame: false, yjs: false });
        }
        let hash = rest.strip_suffix('.')?;
        let valid = hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        return valid.then(|| BundlePath { endpoint, types, hash: Some(hash.to_string()), frame: false, yjs: false });
    }
    None
}

/// The frame page: starts the gateway's SharedWorker (`worker_file`, beside
/// it) and hands the worker's port to the parent, posting only to the origin
/// the page named. ⇄ TypeScript `frameHtml`, byte for byte
/// (`test/fixtures/frame.json`).
pub fn frame_html(worker_file: &str) -> String {
    let worker = crate::json::Value::String(format!("./{worker_file}")).to_string();
    format!(
        "<!doctype html><meta charset=\"utf-8\"><title>gatecast</title><script>\
         (function(){{var o=new URLSearchParams(location.search).get(\"origin\");\
         if(!o||parent===window)return;\
         var w=new SharedWorker({worker},{{name:\"gatecast\"}});\
         parent.postMessage({{gatecast:\"frame-port\"}},o,[w.port]);}})();\
         </script>"
    )
}

/// The frame's Content-Security-Policy, or `None` — not served — with no
/// allowlist or one admitting any origin. ⇄ TypeScript `frameCsp`.
pub fn frame_csp(allowed_origins: &[String]) -> Option<String> {
    if allowed_origins.is_empty() || allowed_origins.iter().any(|o| o == "*") {
        return None;
    }
    Some(format!(
        "default-src 'none'; script-src 'unsafe-inline'; worker-src 'self'; frame-ancestors {}",
        allowed_origins.join(" ")
    ))
}

/// The `origin` the frame page was asked for (`?origin=`, form-decoded), as
/// `URLSearchParams` reads it.
pub fn frame_origin(path_and_query: &str) -> Option<String> {
    let query = path_and_query.split_once('?')?.1;
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (form_decode(k) == "origin").then(|| form_decode(v))
    })
}

fn form_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => match u8::from_str_radix(&text[i + 1..i + 3], 16) {
                Ok(b) => {
                    out.push(b);
                    i += 2;
                }
                Err(_) => out.push(b'%'),
            },
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A control path belonging to a surface bound to ANOTHER port — refused
/// rather than proxied, since forwarding it would hand control-plane traffic
/// to an upstream backend (TypeScript's `isControlPathElsewhere`).
///
/// ⚠ Only endpoints that surface HOSTS. A control-SHAPED path under a prefix
/// whose surface does not host that endpoint is ordinary proxy traffic: the
/// prefix scopes the namespace to its own surface.
pub fn is_control_path_elsewhere(path: &str, surfaces: &[ResolvedSurface], port: u16) -> bool {
    surfaces.iter().filter(|s| s.port != port).any(|s| control_endpoint_at(path, s).is_some())
}

/// Legal but almost certainly unintended arrangements — TypeScript's
/// `warnAboutSurfaces`, worded identically. `pfx` is the log prefix.
pub fn warn_about_surfaces(surfaces: &[ResolvedSurface], pfx: &str) -> Vec<String> {
    let mut warnings = Vec::new();
    let quoted = |list: &[&ResolvedSurface]| list.iter().map(|s| format!("\"{}\"", s.name)).collect::<Vec<_>>().join(", ");

    for surface in surfaces.iter().filter(|s| s.trusted) {
        let sharing: Vec<&ResolvedSurface> =
            surfaces.iter().filter(|o| !std::ptr::eq(*o, surface) && o.port == surface.port && !o.trusted).collect();
        if !sharing.is_empty() {
            warnings.push(format!(
                "{pfx}: surface \"{}\" is marked trusted but shares port {} with untrusted surface(s) {}. \
                 Anything that can reach that port can reach \"{}\", so the trust is not real — give it its own port.",
                surface.name,
                surface.port,
                quoted(&sharing),
                surface.name
            ));
        }
        if surface.proxy {
            warnings.push(format!(
                "{pfx}: surface \"{}\" is marked trusted and also serves proxied traffic. \
                 A surface that accepts public proxy requests should not be trusted.",
                surface.name
            ));
        }
    }

    for surface in surfaces.iter().filter(|s| s.endpoints.is_empty() && !s.proxy) {
        warnings.push(format!(
            "{pfx}: surface \"{}\" hosts no endpoints and does not proxy — it will answer nothing.",
            surface.name
        ));
    }

    for endpoint in CONTROL_ENDPOINTS {
        // An operator endpoint absent is the DEFAULT, not a problem.
        if OPERATOR_ENDPOINTS.contains(&endpoint) {
            continue;
        }
        if surface_for(surfaces, endpoint).is_none() {
            warnings.push(format!(
                "{pfx}: no surface hosts the \"{endpoint}\" endpoint — it is not served here, and a \
                 request to that path is FORWARDED to the backend rather than refused."
            ));
        }
    }
    warnings
}

/// Startup warnings about a resolved arrangement.
///
/// Phrased as consequences rather than settings: this is the line someone reads
/// during an incident, and "publish is on an untrusted surface" means nothing
/// to whoever is holding the pager at the time.
pub fn warnings(surfaces: &[ResolvedSurface]) -> Vec<String> {
    warnings_with_filter(surfaces, None)
}

/// [`warnings`], knowing the path filter: a deny covering `publish` is the
/// guard the deployment chose, and is said as such. ⇄ TypeScript's policy summary.
pub fn warnings_with_filter(surfaces: &[ResolvedSurface], filter: Option<&crate::paths::PathFilter>) -> Vec<String> {
    let mut out = Vec::new();

    let publish_surface = surfaces
        .iter()
        .find(|s| s.endpoints.iter().any(|e| e == "publish"));

    match publish_surface {
        Some(surface) if !surface.trusted => {
            let refused = filter.is_some_and(|f| !f.allows(&format!("{}/publish/probe", surface.prefix), None));
            out.push(if refused {
                format!(
                    "note: \"publish\" is on surface \"{}\", which is not trusted, but the path filter refuses {}/publish — nothing can publish there",
                    surface.name, surface.prefix
                )
            } else {
                format!(
                    "WARNING: \"publish\" is on surface \"{}\", which is not trusted — \
                     any caller that can reach it may publish to any topic",
                    surface.name
                )
            });
        }
        _ => {}
    }

    out
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    /// ⚠ The same literal pins TypeScript's `wrapServed` (test/client-served.test.ts).
    #[test]
    fn wrap_served_is_TypeScripts_byte_for_byte() {
        assert_eq!(
            wrap_served("X", "/_gc", "/_"),
            "(function (__gatecastServed) {\nX\n})({\"controlPrefix\":\"/_gc\",\"connectionPath\":\"/_\"});\n"
        );
    }

    #[test]
    fn client_d_ts_is_the_client_endpoint() {
        let main = ResolvedSurface::main("/_", vec!["client".into()]);
        assert_eq!(control_endpoint_at("/_/client.d.ts", &main), Some("client"));
        let none = ResolvedSurface::main("/_", Vec::new());
        assert_eq!(control_endpoint_at("/_/client.d.ts", &none), None);
    }

    #[test]
    fn the_peer_listener_is_the_callback_endpoint() {
        let main = ResolvedSurface::main("/_", vec!["callback".into()]);
        assert_eq!(control_endpoint_at("/_/peer", &main), Some("callback"));
        assert_eq!(control_endpoint_at("/_/peer?x=1", &main), Some("callback"));
        assert_eq!(control_endpoint_at("/_/peers", &main), None);
        assert_eq!(control_endpoint_at("/_/peer/x", &main), None);
        let none = ResolvedSurface::main("/_", vec!["publish".into()]);
        assert_eq!(control_endpoint_at("/_/peer", &none), None, "only where callback is hosted");
    }

    fn surface(name: &str, trusted: bool, proxy: bool) -> SurfaceConfig {
        SurfaceConfig {
            name: name.to_string(),
            // Untrusted surfaces share the proxy port; a trusted one has its own.
            port: trusted.then_some(3001),
            trusted,
            proxy,
            ..SurfaceConfig::default()
        }
    }

    fn resolve(surfaces: &[SurfaceConfig], capabilities: RouteCapabilities) -> Vec<ResolvedSurface> {
        resolve_surfaces(&ResolveSurfacesInput { surfaces, proxy_port: 3000, default_name: None, capabilities: Some(capabilities) }).unwrap()
    }

    fn resolve_err(surfaces: &[SurfaceConfig]) -> String {
        resolve_surfaces(&ResolveSurfacesInput { surfaces, proxy_port: 3000, default_name: None, capabilities: None }).unwrap_err()
    }

    #[test]
    fn no_capabilities_means_only_ready() {
        // The bug this prevents: `publish` and `callback` existing on a
        // deployment with no route using them served an anonymous message bus on
        // a telemetry hostname. Readiness is the one endpoint every surface needs.
        assert_eq!(endpoints_for(RouteCapabilities::default()), vec!["ready"]);
    }

    #[test]
    fn browser_tools_bring_the_script_and_worker_not_the_write_path() {
        let e = endpoints_for(RouteCapabilities { messaging: false, pubsub: false, browser_tools: true });
        assert_eq!(e, vec!["client", "worker", "ready"]);
    }

    #[test]
    fn messaging_brings_the_browser_endpoints_and_callback() {
        let e = endpoints_for(RouteCapabilities { messaging: true, pubsub: false, browser_tools: false });
        assert_eq!(e, vec!["callback", "message", "client", "worker", "ready"]);
        // NOT publish — that needs a transport.
        assert!(!e.contains(&"publish"));
    }

    #[test]
    fn publish_requires_a_transport_not_merely_messaging() {
        // Serving it without one means serving an optimisation with nothing to
        // optimise: on more than one replica it silently reaches only the
        // subscribers sharing a pod with the publisher.
        let e = endpoints_for(RouteCapabilities { messaging: false, pubsub: true, browser_tools: false });
        assert_eq!(e, vec!["publish", "ready"]);
    }

    #[test]
    fn both_capabilities_bring_everything() {
        let e = endpoints_for(RouteCapabilities { messaging: true, pubsub: true, browser_tools: false });
        assert_eq!(e, vec!["publish", "callback", "message", "client", "worker", "ready"]);
    }

    #[test]
    fn backend_endpoints_go_to_the_trusted_surface() {
        let resolved = resolve(
            &[surface("public", false, true), surface("internal", true, false)],
            RouteCapabilities { messaging: true, pubsub: true, browser_tools: false },
        );
        let internal = resolved.iter().find(|s| s.name == "internal").unwrap();
        let public = resolved.iter().find(|s| s.name == "public").unwrap();

        assert_eq!(internal.endpoints, vec!["publish", "callback"]);
        assert_eq!(public.endpoints, vec!["message", "client", "worker", "ready"]);
    }

    #[test]
    fn frontend_endpoints_avoid_the_trusted_surface() {
        // A browser cannot reach it, so serving them there serves them nowhere.
        let resolved = resolve(
            &[surface("internal", true, false), surface("public", false, true)],
            RouteCapabilities { messaging: true, pubsub: false, browser_tools: false },
        );
        let internal = resolved.iter().find(|s| s.name == "internal").unwrap();
        assert_eq!(internal.endpoints, vec!["callback"]);
    }

    #[test]
    fn with_one_surface_everything_lands_on_it() {
        let resolved = resolve(
            &[surface("main", false, true)],
            RouteCapabilities { messaging: true, pubsub: true, browser_tools: false },
        );
        assert_eq!(
            resolved[0].endpoints,
            vec!["publish", "callback", "message", "client", "worker", "ready"]
        );
    }

    #[test]
    fn a_single_untrusted_surface_hosting_publish_WARNS() {
        let resolved = resolve(
            &[surface("main", false, true)],
            RouteCapabilities { messaging: true, pubsub: true, browser_tools: false },
        );
        let w = warnings(&resolved);
        assert_eq!(w.len(), 1);
        // The consequence, not the setting name.
        assert!(w[0].contains("may publish to any topic"), "{}", w[0]);
    }

    #[test]
    fn a_path_filter_deny_on_publish_is_SAID_not_warned() {
        let resolved = resolve(
            &[surface("main", false, true)],
            RouteCapabilities { messaging: true, pubsub: true, browser_tools: false },
        );
        let filter = crate::paths::PathFilter::new(&[], &["/_/publish"], 404);
        let w = warnings_with_filter(&resolved, Some(&filter));
        assert_eq!(w.len(), 1);
        assert!(w[0].starts_with("note:") && w[0].contains("the path filter refuses /_/publish"), "{}", w[0]);
        // A filter that does not cover it still warns.
        let other = crate::paths::PathFilter::new(&[], &["/_/other"], 404);
        assert!(warnings_with_filter(&resolved, Some(&other))[0].contains("may publish to any topic"));
    }

    #[test]
    fn publish_on_a_trusted_surface_is_quiet() {
        let resolved = resolve(
            &[surface("public", false, true), surface("internal", true, false)],
            RouteCapabilities { messaging: true, pubsub: true, browser_tools: false },
        );
        assert!(warnings(&resolved).is_empty());
    }

    #[test]
    fn no_publish_endpoint_means_no_warning() {
        let resolved = resolve(
            &[surface("main", false, true)],
            RouteCapabilities { messaging: true, pubsub: false, browser_tools: false },
        );
        assert!(warnings(&resolved).is_empty());
    }

    #[test]
    fn an_explicit_list_opts_OUT_of_derivation_entirely() {
        // Including opting out of getting endpoints it would otherwise need —
        // which is the cost of the explicit form, and why it is not the default.
        let mut explicit = surface("main", false, true);
        explicit.endpoints = Some(vec!["message".into()]);
        let resolved = resolve(
            &[explicit],
            RouteCapabilities { messaging: true, pubsub: true, browser_tools: false },
        );
        assert_eq!(resolved[0].endpoints, vec!["message"]);
    }

    #[test]
    fn one_explicit_surface_disables_derivation_for_ALL_of_them() {
        // Mixing the two would be the worst of both: a surface silently gaining
        // an endpoint another surface was explicitly configured to own.
        let mut explicit = surface("internal", true, false);
        explicit.endpoints = Some(vec!["publish".into()]);
        let resolved = resolve(
            &[surface("public", false, true), explicit],
            RouteCapabilities { messaging: true, pubsub: true, browser_tools: false },
        );
        let public = resolved.iter().find(|s| s.name == "public").unwrap();
        assert!(public.endpoints.is_empty());
    }

    #[test]
    fn endpoint_order_is_canonical_not_incidental() {
        // So two deployments with the same capabilities produce identical
        // startup output and can be diffed.
        let a = endpoints_for(RouteCapabilities { messaging: true, pubsub: true, browser_tools: false });
        let b = endpoints_for(RouteCapabilities { pubsub: true, messaging: true, browser_tools: false });
        assert_eq!(a, b);
        assert_eq!(a.first(), Some(&"publish"));
    }

    #[test]
    fn nothing_declared_is_ONE_surface_on_the_proxy_port() {
        let r = resolve_surfaces(&ResolveSurfacesInput { proxy_port: 8080, ..Default::default() }).unwrap();
        assert_eq!(r.len(), 1);
        assert_eq!((r[0].name.as_str(), r[0].port, r[0].prefix.as_str(), r[0].proxy, r[0].dedicated), ("main", 8080, "/_", true, false));
        // No capabilities given: the pre-3.0 shape, everything.
        assert_eq!(r[0].endpoints.len(), CONTROL_ENDPOINTS.len());
    }

    #[test]
    fn prefixes_are_normalised() {
        assert_eq!(normalize_prefix("api/"), "/api");
        assert_eq!(normalize_prefix("/"), "/");
        assert_eq!(normalize_prefix("/_x"), "/_x");
    }

    #[test]
    fn an_UNKNOWN_endpoint_is_refused_not_ignored() {
        let mut s = surface("main", false, true);
        s.endpoints = Some(vec!["pubish".into()]);
        assert!(resolve_err(&[s]).contains("unknown control endpoint \"pubish\""));
    }

    #[test]
    fn one_endpoint_on_TWO_surfaces_is_refused() {
        let mut a = surface("a", false, true);
        a.endpoints = Some(vec!["publish".into()]);
        let mut b = surface("b", true, false);
        b.endpoints = Some(vec!["publish".into()]);
        assert!(resolve_err(&[a, b]).contains("claimed by both surface \"a\" and surface \"b\""));
    }

    #[test]
    fn two_PROXYING_surfaces_are_refused() {
        assert!(resolve_err(&[surface("a", false, true), surface("b", false, true)]).contains("all set `proxy: true`"));
    }

    #[test]
    fn a_proxying_surface_on_its_OWN_port_is_refused() {
        // Proxied traffic is served on the proxy port; this would serve nothing.
        let mut s = surface("public", false, true);
        s.port = Some(4000);
        assert!(resolve_err(&[s]).contains("proxied traffic is served on the proxy port 3000"));
    }

    #[test]
    fn surfaces_on_a_port_try_the_LONGEST_prefix_first() {
        let mut short = surface("short", false, true);
        short.prefix = Some("/_".into());
        let mut long = surface("long", false, false);
        long.prefix = Some("/_/ingest".into());
        let all = resolve_surfaces(&ResolveSurfacesInput { surfaces: &[short, long], proxy_port: 3000, ..Default::default() }).unwrap();
        assert_eq!(surfaces_on(&all, 3000).iter().map(|s| s.name.as_str()).collect::<Vec<_>>(), ["long", "short"]);
        assert_eq!(dedicated_ports(&all), Vec::<u16>::new());
    }

    #[test]
    fn a_control_path_ELSEWHERE_is_one_that_surface_HOSTS() {
        let all = resolve(&[surface("public", false, true), surface("internal", true, false)], RouteCapabilities { messaging: true, pubsub: true, browser_tools: false });
        assert!(is_control_path_elsewhere("/_/publish/a/b", &all, 3000));
        assert!(is_control_path_elsewhere("/_/callback/c1/sig", &all, 3000));
        // Served on this port, not elsewhere.
        assert!(!is_control_path_elsewhere("/_/message/c1", &all, 3000));
        // Not hosted anywhere else: ordinary traffic.
        assert!(!is_control_path_elsewhere("/_/config", &all, 3000));
        let mut operator = surface("ops", true, false);
        operator.port = Some(3009);
        operator.endpoints = Some(vec!["config".into()]);
        let with_config = resolve_surfaces(&ResolveSurfacesInput { surfaces: &[surface("public", false, true), operator], proxy_port: 3000, ..Default::default() }).unwrap();
        // ⚠ `config` relocated is refused too — forwarding it would hand an
        // operator endpoint's traffic to a backend.
        assert!(is_control_path_elsewhere("/_/config", &with_config, 3000));
    }

    #[test]
    fn warns_about_a_trusted_surface_SHARING_a_public_port() {
        let mut internal = surface("internal", true, false);
        internal.port = None;
        let all = resolve(&[surface("public", false, true), internal], RouteCapabilities { messaging: true, pubsub: true, browser_tools: false });
        let w = warn_about_surfaces(&all, "dp");
        assert!(w.iter().any(|w| w.contains("shares port 3000 with untrusted surface(s) \"public\"")), "{w:?}");
    }
}
