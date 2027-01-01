//! Which host each module of a route needs — the engine-compatibility rule.
//! ⇄ TypeScript `module-host.ts`.
//!
//! Every module is [`Host::Portable`] (it reads and writes the context and
//! calls the host through the request handle, so either runtime can run it)
//! or [`Host::Node`] (it uses Node APIs, so it runs only when gatecast is
//! hosted by Node: the TypeScript pipeline, or the native listener inside
//! Node handing the route to it).
//!
//! - **Under Node** a node module is allowed; the TypeScript pipeline, which
//!   is what runs it, prints [`node_module_warning`] once per module per route
//!   when it compiles.
//! - **`gatecast-server`** (standalone) refuses a configuration with one at
//!   startup with [`node_module_refusal`] — never serving the route with the
//!   module silently skipped, which for an `onAuthorize` would be an open door.
//!
//! A route says which of its modules need Node with `"modules"`:
//!
//! ```json
//! { "name": "api", "path": "/api/**", "jsOnly": true,
//!   "modules": [{ "module": "hooks", "host": "node", "why": "onRequest" }] }
//! ```
//!
//! — what the TypeScript side writes for the native listener. A route marked
//! `jsOnly` that names no module is still a route only Node can serve, and is
//! reported as the module `jsOnly`.
//!
//! The messages are pinned against TypeScript by
//! `packages/gatecast/test/fixtures/module-hosts.json`.

use crate::json::Value;

/// What a module needs from the process hosting gatecast.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Host {
    /// The context and host calls only: any runtime.
    Portable,
    /// Node APIs: only when gatecast is hosted by Node.
    Node,
}

impl Host {
    pub fn as_str(self) -> &'static str {
        match self {
            Host::Portable => "portable",
            Host::Node => "node",
        }
    }

    pub fn parse(text: &str) -> Option<Host> {
        match text {
            "portable" => Some(Host::Portable),
            "node" => Some(Host::Node),
            _ => None,
        }
    }
}

/// One module of a route, as a configuration declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModuleDecl {
    /// The module's name in the pipeline (`hooks`, `authorize`, `cors`, …).
    pub module: String,
    pub host: Host,
    /// What makes it need Node — the hooks or option named, for the operator.
    pub why: String,
}

/// A route's `"modules"` list. Absent is empty; anything malformed is an
/// error naming what is wrong — a module list that quietly read as "none"
/// would let a route needing Node be served without it.
pub fn modules_from_json(value: Option<&Value>) -> Result<Vec<ModuleDecl>, String> {
    let Some(value) = value else { return Ok(Vec::new()) };
    let Value::Array(items) = value else {
        return Err("\"modules\" must be a list".into());
    };
    items
        .iter()
        .map(|item| {
            let Some(object) = item.as_object() else {
                return Err("each of \"modules\" must be an object".into());
            };
            let text = |field: &str| match object.get(field) {
                Some(Value::String(s)) if !s.is_empty() => Ok(s.clone()),
                _ => Err(format!("each of \"modules\" needs a \"{field}\" string")),
            };
            let module = text("module")?;
            let host = text("host")?;
            let host = Host::parse(&host).ok_or_else(|| format!("module {module}: \"host\" is \"portable\" or \"node\", not {host:?}"))?;
            let why = match object.get("why") {
                None => String::new(),
                Some(Value::String(s)) => s.clone(),
                Some(_) => return Err(format!("module {module}: \"why\" must be a string")),
            };
            Ok(ModuleDecl { module, host, why })
        })
        .collect()
}

/// The modules of `route` that need Node: those it declares, or — for a route
/// marked `jsOnly` that declares none — the route itself, as `jsOnly`.
pub fn node_modules(route: &crate::route::Route) -> Vec<ModuleDecl> {
    let declared: Vec<ModuleDecl> = route.modules.iter().filter(|m| m.host == Host::Node).cloned().collect();
    if declared.is_empty() && route.js_only {
        return vec![ModuleDecl { module: "jsOnly".into(), host: Host::Node, why: "the route is marked jsOnly".into() }];
    }
    declared
}

/// The compile-time warning under Node. ⇄ TypeScript `nodeModuleWarning`.
pub fn node_module_warning(route: &str, module: &str, why: &str) -> String {
    format!("warning: {module} on route \"{route}\" uses Node APIs ({why}); it runs only when gatecast runs under Node — gatecast-server (Rust) will refuse this route")
}

/// Why `gatecast-server` refuses to start. ⇄ TypeScript `nodeModuleRefusal`.
pub fn node_module_refusal(route: &str, module: &str, why: &str) -> String {
    format!("{module} on route \"{route}\" uses Node APIs ({why}); it runs only when gatecast runs under Node, so gatecast-server (Rust) refuses this route")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Vec<ModuleDecl>, String> {
        modules_from_json(crate::json::parse(text).as_ref())
    }

    #[test]
    fn a_declared_list_parses() {
        assert_eq!(
            parse(r#"[{"module":"hooks","host":"node","why":"onRequest"},{"module":"cors","host":"portable"}]"#).unwrap(),
            vec![
                ModuleDecl { module: "hooks".into(), host: Host::Node, why: "onRequest".into() },
                ModuleDecl { module: "cors".into(), host: Host::Portable, why: String::new() },
            ]
        );
    }

    #[test]
    fn a_malformed_list_is_an_error_never_empty() {
        assert!(parse(r#"{"module":"hooks"}"#).is_err());
        assert!(parse(r#"[{"module":"hooks","host":"deno"}]"#).is_err());
        assert!(parse(r#"[{"host":"node"}]"#).is_err());
        assert!(parse(r#"["hooks"]"#).is_err());
    }

    #[test]
    fn a_js_only_route_with_no_list_is_reported_as_itself() {
        let mut route = crate::route::Route::new("legacy", crate::route::ShouldHandle::path("/x"));
        assert!(node_modules(&route).is_empty());
        route.js_only = true;
        assert_eq!(node_modules(&route)[0].module, "jsOnly");
    }
}
