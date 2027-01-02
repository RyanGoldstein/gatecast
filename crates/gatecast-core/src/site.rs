//! The site: the web origins a deployment's browsers load from, and the
//! decisions the browser-facing presets make with them (`docs/SESSION.md`,
//! "One session for many routes"). Pure. ⇄ TypeScript `src/site.ts`, held to
//! `packages/gatecast/test/fixtures/site.json`.

use crate::auth::AuthSelector;

/// The site's origins, checked, and their hostnames.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Site {
    /// `https://host[:port]`, exactly as given.
    pub origins: Vec<String>,
    /// Each origin's hostname, in order, without duplicates.
    pub hostnames: Vec<String>,
}

fn dns_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        })
}

/// Check an origin list strictly: each an `https://` origin exactly as a
/// browser sends it in `Origin` — a lowercase DNS name or IPv4 address, an
/// optional port (no leading zero, 1–65535, never the default 443), and
/// nothing else (no path, no trailing `/`, no user, no query). `what` names
/// the list in the error. ⇄ TypeScript `siteOrigins`.
pub fn site_origins(origins: &[String], what: &str) -> Result<Site, String> {
    if origins.is_empty() {
        return Err(format!("{what}: no origins"));
    }
    let mut hostnames: Vec<String> = Vec::new();
    for origin in origins {
        let bad = || format!("{what}: {origin:?} is not an https origin");
        let rest = origin.strip_prefix("https://").ok_or_else(bad)?;
        let (host, port) = match rest.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (rest, None),
        };
        if !dns_host(host) {
            return Err(bad());
        }
        if let Some(port) = port {
            let ok = !port.is_empty()
                && port.bytes().all(|b| b.is_ascii_digit())
                && !port.starts_with('0')
                && port.parse::<u32>().is_ok_and(|p| (1..=65_535).contains(&p) && p != 443);
            if !ok {
                return Err(bad());
            }
        }
        if !hostnames.iter().any(|h| h == host) {
            hostnames.push(host.to_string());
        }
    }
    Ok(Site { origins: origins.to_vec(), hostnames })
}

/// A browser-facing route's authentication: a credential REQUIRED by every
/// method configured — `signed` (the session cookie) when the deployment
/// accepts sessions, `oidc` when it has OpenID Connect — or `fallback` when
/// it has neither (an error without one). ⇄ TypeScript `browserAuth`.
pub fn browser_auth(signed: bool, oidc: bool, fallback: Option<&AuthSelector>) -> Result<AuthSelector, String> {
    let mut methods = Vec::new();
    if signed {
        methods.push("signed".to_string());
    }
    if oidc {
        methods.push("oidc".to_string());
    }
    if methods.is_empty() {
        return fallback.cloned().ok_or_else(|| "browser: no credential method is configured (session.accept or oidc), and no fallbackAuth".to_string());
    }
    Ok(AuthSelector { methods, required: true })
}

/// A browser-facing route's CORS origins: the site's hostnames, then any
/// `extra` not already there. ⇄ TypeScript `browserCorsOrigins`.
pub fn browser_cors_origins(site: &Site, extra: &[String]) -> Vec<String> {
    let mut out = site.hostnames.clone();
    for host in extra {
        if !out.contains(host) {
            out.push(host.clone());
        }
    }
    out
}

/// A route's `mount`: the path prefix under which the site's hosts also
/// reach it (stripped before the route sees the path). A path of one or more
/// segments, no trailing `/`, no glob. ⇄ TypeScript `checkMount`.
pub fn check_mount(mount: &str) -> Result<(), String> {
    let ok = mount.len() > 1
        && mount.starts_with('/')
        && !mount.ends_with('/')
        && !mount.contains(['*', '?', '#', ' '])
        && !mount.contains("//");
    if ok {
        Ok(())
    } else {
        Err(format!("mount: {mount:?} must be a path like /_/apm (no trailing /, no glob)"))
    }
}

/// The rate limit a session mint preset applies per caller address
/// (`sessionMint`): 30 a minute, a burst of 10.
pub const MINT_RATE: &str = "30/min";
pub const MINT_BURST: u32 = 10;

/// What route presets expand against. ⇄ TypeScript `PresetContext`.
pub struct PresetContext<'a> {
    pub site: Option<&'a Site>,
    /// The server's `session` JSON (`{ mint?, accept? }`).
    pub session: Option<&'a serde_json::Value>,
    /// The `signed` method is configured (given, or derived from `session.accept`).
    pub signed: bool,
    /// The `oidc` method is configured.
    pub oidc: bool,
}

/// The server's shared session, as a route's (no host lists).
fn shared_session(which: &str, session: Option<&serde_json::Value>, name: &str) -> Result<serde_json::Value, String> {
    let mut out = serde_json::Map::new();
    for side in ["accept", "mint"] {
        if which != side && which != "both" {
            continue;
        }
        let Some(serde_json::Value::Object(shared)) = session.and_then(|s| s.get(side)) else {
            return Err(format!("route {name:?}: session {which:?} needs the server's session.{side}"));
        };
        let mut shared = shared.clone();
        shared.remove("hosts");
        out.insert(side.to_string(), serde_json::Value::Object(shared));
    }
    Ok(serde_json::Value::Object(out))
}

/// A route's JSON as its ways in, for `mount`: `match` as it is, `host` or
/// `path` as one entry.
fn match_entries(route: &serde_json::Map<String, serde_json::Value>) -> Vec<serde_json::Value> {
    if let Some(serde_json::Value::Array(entries)) = route.get("match") {
        return entries.clone();
    }
    let mut entry = serde_json::Map::new();
    for field in ["host", "path"] {
        if let Some(value) = route.get(field) {
            entry.insert(field.to_string(), value.clone());
        }
    }
    if entry.is_empty() { Vec::new() } else { vec![serde_json::Value::Object(entry)] }
}

/// A route's JSON with its presets (`browser`, `sessionMint`, `mount`, a
/// shared `session` by name) expanded into the plain options they stand for.
/// ⇄ TypeScript `expandRoutePresets`, the same refusals in the same words.
pub fn expand_route_presets(route: &serde_json::Value, context: &PresetContext<'_>) -> Result<serde_json::Value, String> {
    use serde_json::{json, Value};
    let Value::Object(given) = route else { return Ok(route.clone()) };
    let name = given.get("name").and_then(Value::as_str).unwrap_or("route").to_string();
    let where_ = |why: String| format!("route {name:?}: {why}");
    let browser = given.get("browser").cloned();
    let mint = given.get("sessionMint").cloned();
    let mount = given.get("mount").cloned();
    let session_ref = given.get("session").and_then(Value::as_str).map(str::to_string);
    if browser.is_none() && mint.is_none() && mount.is_none() && session_ref.is_none() {
        return Ok(route.clone());
    }
    let mut out = given.clone();
    out.remove("browser");
    out.remove("sessionMint");
    out.remove("mount");
    if let Some(which) = &session_ref {
        if !["accept", "mint", "both"].contains(&which.as_str()) {
            return Err(where_(format!("session {which:?}: 'accept', 'mint', 'both' or an object")));
        }
        out.insert("session".into(), shared_session(which, context.session, &name)?);
    }
    if let Some(browser) = browser {
        let site = context.site.ok_or_else(|| where_("browser needs the server's site (its origins)".into()))?;
        if given.contains_key("auth") || given.contains_key("cors") || given.contains_key("session") {
            return Err(where_("browser sets auth, cors and session; set none of them beside it".into()));
        }
        let (extra, fallback) = match &browser {
            Value::Bool(true) => (Vec::new(), None),
            Value::Object(o) => {
                if let Some(unknown) = o.keys().find(|k| *k != "origins" && *k != "fallbackAuth") {
                    return Err(where_(format!("browser: unknown field {unknown:?}")));
                }
                let extra = match o.get("origins") {
                    None => Vec::new(),
                    Some(Value::Array(list)) => list
                        .iter()
                        .map(|v| v.as_str().map(str::to_string).ok_or_else(|| where_("browser.origins lists hostnames".into())))
                        .collect::<Result<Vec<_>, _>>()?,
                    Some(_) => return Err(where_("browser.origins lists hostnames".into())),
                };
                (extra, o.get("fallbackAuth").cloned())
            }
            _ => return Err(where_("browser must be true or { origins?, fallbackAuth? }".into())),
        };
        let mut methods = Vec::new();
        if context.signed {
            methods.push("signed");
        }
        if context.oidc {
            methods.push("oidc");
        }
        let auth = if !methods.is_empty() {
            json!({ "methods": methods, "required": true })
        } else {
            fallback.ok_or_else(|| where_("browser: no credential method is configured (session.accept or oidc), and no fallbackAuth".into()))?
        };
        out.insert("auth".into(), auth);
        out.insert("cors".into(), json!({ "origins": browser_cors_origins(site, &extra), "credentials": true, "maxAge": 600 }));
        if context.session.and_then(|s| s.get("accept")).is_some() {
            out.insert("session".into(), shared_session("accept", context.session, &name)?);
        }
    }
    if let Some(mint) = mint {
        let site = context.site.ok_or_else(|| where_("sessionMint needs the server's site (its origins)".into()))?;
        if context.session.and_then(|s| s.get("mint")).is_none() {
            return Err(where_("sessionMint needs the server's session.mint".into()));
        }
        for field in ["auth", "session", "allowPaths", "backend"] {
            if given.contains_key(field) {
                return Err(where_(format!("sessionMint sets {field}; do not set it beside it")));
            }
        }
        let (rate, burst) = match &mint {
            Value::Bool(true) => (MINT_RATE.to_string(), u64::from(MINT_BURST)),
            Value::Object(o) => {
                if let Some(unknown) = o.keys().find(|k| *k != "rate" && *k != "burst") {
                    return Err(where_(format!("sessionMint: unknown field {unknown:?}")));
                }
                (
                    o.get("rate").and_then(Value::as_str).unwrap_or(MINT_RATE).to_string(),
                    o.get("burst").and_then(Value::as_u64).unwrap_or(u64::from(MINT_BURST)),
                )
            }
            _ => return Err(where_("sessionMint must be true or { rate?, burst? }".into())),
        };
        if !given.contains_key("host") && !given.contains_key("path") && !given.contains_key("match") {
            out.insert("host".into(), json!(site.hostnames));
        }
        out.insert("auth".into(), Value::Bool(false));
        out.insert("messaging".into(), Value::Bool(false));
        out.insert("session".into(), shared_session("mint", context.session, &name)?);
        out.insert("allowPaths".into(), json!([]));
        let mut limits = match given.get("limits") {
            Some(Value::Object(l)) => l.clone(),
            _ => serde_json::Map::new(),
        };
        let mut rates = match limits.get("rate") {
            Some(Value::Array(r)) => r.clone(),
            _ => Vec::new(),
        };
        rates.push(json!({ "name": "mint", "count": "requests", "key": "ip", "rate": rate, "burst": burst }));
        limits.insert("rate".into(), Value::Array(rates));
        out.insert("limits".into(), Value::Object(limits));
    }
    if let Some(mount) = mount {
        let site = context.site.ok_or_else(|| where_("mount needs the server's site (its origins)".into()))?;
        let mount = mount.as_str().ok_or_else(|| where_("mount must be a path".into()))?.to_string();
        check_mount(&mount).map_err(where_)?;
        let mut entries = match_entries(&out);
        entries.push(json!({ "host": site.hostnames, "path": mount, "stripPrefix": mount }));
        out.remove("host");
        out.remove("path");
        out.insert("match".into(), Value::Array(entries));
    }
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins_are_checked_strictly() {
        let ok = site_origins(&["https://www.example.com".into(), "https://app.example.com:8443".into(), "https://www.example.com:8443".into()], "site").unwrap();
        assert_eq!(ok.hostnames, vec!["www.example.com", "app.example.com"]);
        for bad in ["http://a.com", "https://a.com/", "https://A.com", "https://a.com:443", "https://a.com:0", "https://a.com:08080", "https://u@a.com", "https://", "https://*.a.com"] {
            assert!(site_origins(&[bad.into()], "site").is_err(), "{bad}");
        }
    }
}
