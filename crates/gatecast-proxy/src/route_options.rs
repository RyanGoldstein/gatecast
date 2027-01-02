//! A route's own options (`docs/LIMITS.md`, `docs/SESSION.md`): its rate
//! limits (scoped to it), connection caps and session handoff — from its JSON
//! (`gatecast-server`) or its `RouteHandler` (`start_server`). ⇄ TypeScript
//! `route-options.ts`.

use std::collections::HashMap;
use std::sync::Arc;

use gatecast_core::rate_limit::{ConnectionCaps, RateLimit};
use gatecast_core::route::Route;

use crate::session::SessionConfig;

/// What the routes contribute, compiled.
#[derive(Default)]
pub struct RouteOptions {
    /// Every route's rate limits, named `<route>/<limit>` and scoped to it —
    /// added to the server's limiter.
    pub rate: Vec<RateLimit>,
    pub caps: HashMap<String, Arc<ConnectionCaps>>,
    pub sessions: HashMap<String, Arc<SessionConfig>>,
}

/// Compile the routes' `limits` and `session`. `handler_session` gives a Rust
/// handler's session by route name (they cannot be JSON: a signer is code).
pub fn compile(
    routes: &[Route],
    session_path: &str,
    handler_session: impl Fn(&str) -> Option<SessionConfig>,
) -> Result<RouteOptions, String> {
    compile_with(routes, session_path, handler_session, None)
}

/// [`compile`], with the factory for a session's `mint.kms`
/// ([`crate::session::from_json_with`]).
pub fn compile_with(
    routes: &[Route],
    session_path: &str,
    handler_session: impl Fn(&str) -> Option<SessionConfig>,
    signers: Option<&crate::session::SignerFactory>,
) -> Result<RouteOptions, String> {
    let mut out = RouteOptions::default();
    for route in routes {
        let name = &route.name;
        let fail = |why: String| format!("route {name:?}: {why}");
        if let Some(limits) = &route.limits {
            let object = limits.as_object().ok_or_else(|| fail("limits must be an object".into()))?;
            if let Some(unknown) = object.keys().find(|k| !["rate", "connections", "subscriptionsPerConnection"].contains(&k.as_str())) {
                return Err(fail(format!("limits: unknown field {unknown:?}")));
            }
            for limit in object.get("rate").and_then(|r| r.as_array()).map(Vec::as_slice).unwrap_or_default() {
                let mut limit = limit.clone();
                let fields = limit.as_object_mut().ok_or_else(|| fail("limits.rate: a limit must be an object".into()))?;
                if fields.contains_key("routes") {
                    return Err(fail("limits.rate: a route's limit applies to that route; it takes no `routes`".into()));
                }
                let own = fields.get("name").and_then(|v| v.as_str()).unwrap_or_default().to_string();
                fields.insert("name".into(), serde_json::Value::String(format!("{name}/{own}")));
                fields.insert("routes".into(), serde_json::json!([name]));
                out.rate.push(RateLimit::from_json(&limit).map_err(fail)?);
            }
            if object.contains_key("connections") || object.contains_key("subscriptionsPerConnection") {
                let caps = ConnectionCaps::from_json(object.get("connections"), object.get("subscriptionsPerConnection")).map_err(fail)?;
                out.caps.insert(name.clone(), Arc::new(caps));
            }
        }
        let session = match (&route.session, handler_session(name)) {
            (Some(json), _) => Some(crate::session::from_json_with(json, session_path, true, signers).map_err(fail)?),
            (None, Some(mut session)) => {
                if session.mint.as_ref().is_some_and(|m| !m.hosts.is_empty()) || session.accept.as_ref().is_some_and(|a| !a.hosts.is_empty()) {
                    return Err(fail("session: a route's session takes no hosts (the route's matching decides)".into()));
                }
                session.path = session_path.to_string();
                Some(session)
            }
            (None, None) => None,
        };
        if let Some(session) = session {
            out.sessions.insert(name.clone(), Arc::new(session));
        }
    }
    Ok(out)
}

/// One cookie name for every accepting session (server-wide and routes'):
/// it is the one stripped from what is forwarded. ⇄ TypeScript's start-up check.
pub fn session_cookie(server: Option<&SessionConfig>, routes: &RouteOptions) -> Result<Option<String>, String> {
    let mut names: Vec<&str> = server.into_iter().chain(routes.sessions.values().map(|s| s.as_ref())).filter_map(|s| s.accept.as_ref().map(|a| a.cookie_name.as_str())).collect();
    names.sort_unstable();
    names.dedup();
    match names.as_slice() {
        [] => Ok(None),
        [one] => Ok(Some(one.to_string())),
        many => Err(format!("session: every accepting session must use one cookie name (found {})", many.join(", "))),
    }
}
