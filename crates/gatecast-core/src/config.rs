//! Building a policy from configuration.
//!
//! ## Why this refuses rather than defaults
//!
//! Configuration parsing is where a mistake becomes "the rule you wrote does
//! nothing", and that failure is silent by construction: the proxy starts, the
//! dashboard is green, and the only symptom is a path that should have been shut
//! being open. Every function here therefore **returns an error rather than
//! falling back**, and the caller is expected to refuse to start.
//!
//! That is not a style preference. `ALLOW_PATHS` is the standing mitigation for
//! a live production bypass; a malformed one that quietly became "no filter"
//! would remove the mitigation while looking configured.
//!
//! ## What the Rust pipeline can and cannot be told
//!
//! A route here is DATA. A `shouldHandle` predicate, a hook, or a
//! `matchPrincipal` cannot cross into Rust, so a route declaring any of them is
//! marked [`Route::js_only`] and the pipeline will delegate rather than serve
//! it. Configuration says so explicitly with `"jsOnly": true` — inferring it
//! would mean guessing, and guessing wrong in the permissive direction is a
//! routing bypass.

use crate::json::Value;
use crate::paths::{AuthPathPolicy, PathFilter};
use crate::pipeline::PolicySet;
use crate::route::{Route, Router, ShouldHandle};

/// What went wrong, named precisely enough to fix without a debugger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ConfigError {}

fn err<T>(message: impl Into<String>) -> Result<T, ConfigError> {
    Err(ConfigError(message.into()))
}

/// Split a comma-separated list, dropping blanks.
///
/// Matches the TypeScript, where an empty environment variable means "unset"
/// rather than "one empty rule" — a rendered config Secret has a key for every
/// declared knob, so an unconfigured one arrives as `FOO=""`.
pub fn split_list(raw: Option<&str>) -> Vec<String> {
    raw.map(|value| {
        value
            .split(',')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(str::to_string)
            .collect()
    })
    .unwrap_or_default()
}

/// Parse the `ROUTES` declaration.
///
/// ```json
/// [{"name":"apm","host":"apm.*.example.com","backend":"apm","auth":"oidc"},
///  {"name":"api","path":"/api","messaging":true},
///  {"name":"hooked","path":"/","jsOnly":true}]
/// ```
///
/// Exactly one of `host` or `path` is required: a route matching on neither
/// would match everything, and one matching on both would need an ordering rule
/// nobody has had to think about yet. Refusing is better than inventing one.
pub fn parse_routes(raw: &str) -> Result<Vec<Route>, ConfigError> {
    let Some(value) = crate::json::parse(raw) else {
        return err("ROUTES is not valid JSON");
    };
    let Value::Array(items) = value else {
        return err("ROUTES must be a JSON array");
    };

    let mut routes = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        let Some(object) = item.as_object() else {
            return err(format!("ROUTES[{i}] must be an object"));
        };

        let name = match object.get("name") {
            Some(Value::String(s)) if !s.is_empty() => s.clone(),
            // The name is what a scoped path rule refers to. Defaulting it would
            // make `DENY_PATHS=apm:/x` silently match nothing.
            _ => return err(format!("ROUTES[{i}] needs a non-empty \"name\"")),
        };

        // `host` accepts a string OR an array of them, matching if ANY does.
        // ⚠ The array form is what a real host matcher needs: "zero to two
        // labels" has no single-pattern equivalent, and the alternative was
        // widening the pattern — which is how the production host-header bypass
        // happened.
        let hosts: Option<Vec<String>> = match object.get("host") {
            Some(Value::String(one)) => Some(vec![one.clone()]),
            Some(Value::Array(many)) => {
                let mut collected = Vec::with_capacity(many.len());
                for entry in many {
                    match entry {
                        Value::String(pattern) if !pattern.trim().is_empty() => {
                            collected.push(pattern.clone())
                        }
                        // ⚠ Refused, not skipped. A silently dropped pattern
                        // narrows what the route matches, and the symptom —
                        // one environment's hostname no longer routing — names
                        // nothing.
                        _ => {
                            return err(format!(
                                "ROUTES[{i}] ({name}) has a \"host\" entry that is not a \
                                 non-empty string"
                            ))
                        }
                    }
                }
                if collected.is_empty() {
                    return err(format!("ROUTES[{i}] ({name}) has an empty \"host\" array"));
                }
                Some(collected)
            }
            Some(_) => {
                return err(format!(
                    "ROUTES[{i}] ({name}) \"host\" must be a string or an array of strings"
                ))
            }
            None => None,
        };
        let path = string_field(object, "path");
        // `match`: a list of ways in, each `{ host?, path?, stripPrefix? }` —
        // TypeScript's `RouteMatch[]` (a route's `mount` expands to one).
        let should_handle = if let Some(entries) = object.get("match") {
            if hosts.is_some() || path.is_some() {
                return err(format!("ROUTES[{i}] ({name}) sets \"match\" beside \"host\" or \"path\""));
            }
            let Value::Array(entries) = entries else { return err(format!("ROUTES[{i}] ({name}) \"match\" must be a list")) };
            if entries.is_empty() {
                return err(format!("ROUTES[{i}] ({name}) has an empty \"match\""));
            }
            let mut any = Vec::with_capacity(entries.len());
            for entry in entries {
                let Value::Object(entry) = entry else { return err(format!("ROUTES[{i}] ({name}) \"match\" entries must be objects")) };
                if let Some(unknown) = entry.keys().find(|k| !["host", "path", "stripPrefix"].contains(&k.as_str())) {
                    return err(format!("ROUTES[{i}] ({name}) \"match\": unknown field {unknown:?}"));
                }
                let hosts: Vec<String> = match entry.get("host") {
                    None => Vec::new(),
                    Some(Value::String(one)) if !one.trim().is_empty() => vec![one.clone()],
                    Some(Value::Array(many)) if !many.is_empty() && many.iter().all(|h| matches!(h, Value::String(h) if !h.trim().is_empty())) => {
                        many.iter().filter_map(|h| if let Value::String(h) = h { Some(h.clone()) } else { None }).collect()
                    }
                    Some(_) => return err(format!("ROUTES[{i}] ({name}) \"match\".host must be a non-empty string or list of them")),
                };
                let path = string_field(entry, "path");
                if hosts.is_empty() && path.is_none() {
                    return err(format!("ROUTES[{i}] ({name}) a \"match\" entry needs \"host\" or \"path\""));
                }
                let refs: Vec<&str> = hosts.iter().map(String::as_str).collect();
                let mut m = if refs.is_empty() { crate::route::RouteMatch::default() } else { crate::route::RouteMatch::host(&refs) };
                if let Some(path) = &path {
                    m = m.with_path(path);
                }
                if let Some(strip) = string_field(entry, "stripPrefix") {
                    m = m.stripping(&strip);
                }
                any.push(m);
            }
            ShouldHandle::AnyOf(any)
        } else {
            match (hosts, path) {
            (Some(hosts), None) => {
                let refs: Vec<&str> = hosts.iter().map(String::as_str).collect();
                ShouldHandle::host_any(&refs)
            }
            (None, Some(path)) => ShouldHandle::path(&path),
            (Some(_), Some(_)) => {
                return err(format!("ROUTES[{i}] ({name}) sets both \"host\" and \"path\""))
            }
            (None, None) => {
                return err(format!(
                    "ROUTES[{i}] ({name}) needs \"host\" or \"path\" — a route matching on \
                     neither would match every request"
                ))
            }
            }
        };

        let mut route = Route::new(&name, should_handle);
        route.backend = string_field(object, "backend");
        route.auth = crate::auth::AuthSelector::from_json(object.get("auth"))
            .map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        // Default-deny: absent is false, and `true` must be the boolean, not a
        // string. `"messaging": "false"` is truthy in JavaScript and would have
        // opened the capability while reading as closed.
        // An object turns it on with options (`byReference`, docs/BY-REFERENCE.md).
        route.messaging = crate::by_reference::messaging_enabled(object.get("messaging"));
        route.by_reference = crate::by_reference::by_reference_rule(object.get("messaging")).map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        route.js_only = matches!(object.get("jsOnly"), Some(Value::Bool(true)));
        // Which host each module needs (`crate::module_host`). ⚠ A route with
        // a module that needs Node is served only by Node, whatever `jsOnly`
        // says: serving it here would run it WITHOUT that module.
        route.modules = crate::module_host::modules_from_json(object.get("modules"))
            .map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        if route.modules.iter().any(|m| m.host == crate::module_host::Host::Node) {
            route.js_only = true;
        }
        route.replay = object.get("replay").cloned();
        route.leadership = object.get("leadership").cloned();
        crate::leadership::leadership_rules(route.leadership.as_ref()).map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        route.presence = object.get("presence").cloned();
        crate::presence::presence_rules(route.presence.as_ref()).map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        route.protocols = match object.get("protocols") {
            None => None,
            Some(Value::Array(list)) => Some(
                list.iter()
                    .map(|v| match v {
                        Value::String(kind) if kind == "json" || kind == "binary" => Ok(kind.clone()),
                        _ => Err(ConfigError(format!("ROUTES[{i}] ({name}): protocols lists \"json\" and \"binary\" only"))),
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            Some(_) => return Err(ConfigError(format!("ROUTES[{i}] ({name}): protocols must be a list"))),
        };
        // ⚠ A route's IP list, here too: a route served natively that dropped
        // it would be open to every address its TypeScript twin refuses.
        let as_serde: serde_json::Value = serde_json::from_str(&Value::Object(object.clone()).to_string()).unwrap_or_default();
        route.ip = crate::ip_list::IpList::from_json(as_serde.as_object().unwrap_or(&serde_json::Map::new()), &format!("ROUTES[{i}] ({name})"))
            .map_err(ConfigError)?;
        route.limits = as_serde.get("limits").cloned();
        route.session = as_serde.get("session").cloned();
        route.cors = as_serde
            .get("cors")
            .map(crate::cors::CorsPolicy::from_json)
            .transpose()
            .map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        route.log_upstream = as_serde
            .get("logUpstream")
            .map(crate::upstream_log::UpstreamLog::from_json)
            .transpose()
            .map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?
            .map(std::sync::Arc::new);
        let strings = |field: &str| -> Result<Option<Vec<String>>, ConfigError> {
            match as_serde.get(field) {
                None => Ok(None),
                Some(serde_json::Value::Array(list)) => list
                    .iter()
                    .map(|v| v.as_str().map(str::to_string).ok_or_else(|| ConfigError(format!("ROUTES[{i}] ({name}): {field} lists strings"))))
                    .collect::<Result<Vec<_>, _>>()
                    .map(Some),
                Some(_) => Err(ConfigError(format!("ROUTES[{i}] ({name}): {field} must be a list"))),
            }
        };
        route.allow = crate::paths::RouteAllow::new(strings("allowPaths")?.as_deref(), strings("allowMethods")?.as_deref())
            .map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        route.sign_aws = as_serde
            .get("signAws")
            .map(crate::route::SignAws::from_json)
            .transpose()
            .map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        route.registry = crate::registry::RegistryRule::from_json(as_serde.get("connectionRegistry"))
            .map_err(|why| ConfigError(format!("ROUTES[{i}] ({name}): {why}")))?;
        route.priority = match object.get("priority") {
            None => 0,
            Some(Value::Number(n)) => match n.parse::<f64>() {
                Ok(v) if v.fract() == 0.0 && v.abs() < i32::MAX as f64 => v as i32,
                _ => return err(format!("ROUTES[{i}] ({name}) has a non-integer \"priority\"")),
            },
            Some(_) => return err(format!("ROUTES[{i}] ({name}) has a non-numeric \"priority\"")),
        };

        routes.push(route);
    }
    Ok(routes)
}

fn string_field(
    object: &crate::json::Map,
    key: &str,
) -> Option<String> {
    match object.get(key) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

/// Parse `BACKENDS` — a JSON map of name → authority.
pub fn parse_backends(raw: &str) -> Result<Vec<(String, String)>, ConfigError> {
    let Some(value) = crate::json::parse(raw) else {
        return err("BACKENDS is not valid JSON");
    };
    let Some(object) = value.as_object() else {
        return err("BACKENDS must be a JSON object");
    };
    let mut out = Vec::with_capacity(object.len());
    for (name, value) in object {
        match value {
            Value::String(authority) if !authority.is_empty() => {
                out.push((name.clone(), authority.clone()))
            }
            _ => return err(format!("BACKENDS[{name}] must be a non-empty string")),
        }
    }
    Ok(out)
}

/// Everything the policy is built from, as strings.
#[derive(Debug, Default)]
pub struct RawConfig<'a> {
    pub routes: Option<&'a str>,
    pub allow_paths: Option<&'a str>,
    pub deny_paths: Option<&'a str>,
    pub disabled_path_status: Option<&'a str>,
    pub auth_paths: Option<&'a str>,
    pub public_paths: Option<&'a str>,
    pub control_prefix: Option<&'a str>,
    pub control_endpoints: Option<&'a str>,
    pub default_auth: Option<&'a str>,
}

/// Build the policy, or say precisely what is wrong with the configuration.
pub fn build_policy(raw: &RawConfig) -> Result<PolicySet, ConfigError> {
    let routes = match raw.routes {
        Some(text) if !text.trim().is_empty() => parse_routes(text)?,
        // No routes is legitimate — a single-backend forwarder has none — but it
        // means every request is NotFound, which the caller should say out loud.
        _ => Vec::new(),
    };

    let status = match raw.disabled_path_status {
        None => 404,
        Some(text) if text.trim().is_empty() => 404,
        Some(text) => match text.trim().parse::<u16>() {
            // A status outside the HTTP range is a typo, and defaulting it would
            // hide the typo behind a working proxy.
            Ok(code) if (100..=599).contains(&code) => code,
            _ => return err(format!("DISABLED_PATH_STATUS {text:?} is not an HTTP status")),
        },
    };

    let allow = split_list(raw.allow_paths);
    let deny = split_list(raw.deny_paths);
    let require = split_list(raw.auth_paths);
    let public = split_list(raw.public_paths);

    let default_method = raw
        .default_auth
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    // ⚠ The same startup refusal the TypeScript makes: rules that demand
    // authentication with no scheme to satisfy them must not start. Allowing the
    // traffic ignores an explicit instruction to protect it; denying it turns a
    // typo into a production-wide outage.
    if !require.is_empty() && default_method.is_none() {
        let declares_auth = routes.iter().any(|r| r.auth.is_some());
        if !declares_auth {
            return err(format!(
                "AUTH_PATHS requires authentication on [{}] but no route declares a scheme and \
                 no default is set. Set DEFAULT_AUTH, or clear AUTH_PATHS.",
                require.join(", ")
            ));
        }
    }

    // A named fn rather than a closure: a closure's inferred lifetimes tie the
    // borrow to the closure itself, which the compiler rightly refuses here.
    fn as_refs(v: &[String]) -> Vec<&str> {
        v.iter().map(String::as_str).collect()
    }

    Ok(PolicySet {
        filter: PathFilter::new(&as_refs(&allow), &as_refs(&deny), status),
        auth_paths: AuthPathPolicy::new(&as_refs(&require), &as_refs(&public)),
        router: Router::new(routes),
        surfaces: vec![crate::surfaces::ResolvedSurface::main(
            raw.control_prefix
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(crate::surfaces::DEFAULT_PREFIX),
            {
                // Readiness on every listener, whatever CONTROL_ENDPOINTS lists.
                let mut endpoints = split_list(raw.control_endpoints);
                if !endpoints.iter().any(|e| e == "ready") {
                    endpoints.push("ready".into());
                }
                endpoints
            },
        )],
        default_method,
    })
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;
    use crate::route::RequestHead;

    fn head(path: &str) -> RequestHead<'_> {
        RequestHead { path, headers: &[] }
    }

    #[test]
    fn a_minimal_route_parses() {
        let routes = parse_routes(r#"[{"name":"api","path":"/api"}]"#).unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].name, "api");
        // Default-deny on everything not stated.
        assert!(!routes[0].messaging);
        assert!(!routes[0].js_only);
        assert_eq!(routes[0].auth, None);
    }

    #[test]
    fn MALFORMED_json_is_an_error_not_an_empty_router() {
        // The failure this prevents: an unparseable ROUTES becoming "no routes",
        // which starts cleanly and 404s every request — or, with a permissive
        // fallback, forwards everything.
        assert!(parse_routes("not json").is_err());
        assert!(parse_routes("{}").is_err());
        assert!(parse_routes(r#"["string"]"#).is_err());
    }

    #[test]
    fn a_route_with_NEITHER_host_nor_path_is_refused() {
        // It would match every request, which is never what someone meant.
        let e = parse_routes(r#"[{"name":"x"}]"#).unwrap_err();
        assert!(e.0.contains("match every request"), "{}", e.0);
    }

    #[test]
    fn a_route_with_BOTH_host_and_path_is_refused() {
        // Rather than inventing an ordering rule nobody has thought about.
        assert!(parse_routes(r#"[{"name":"x","host":"a.com","path":"/a"}]"#).is_err());
    }

    #[test]
    fn a_route_without_a_name_is_refused() {
        // The name is what a scoped path rule refers to; defaulting it would
        // make `DENY_PATHS=apm:/x` silently match nothing.
        assert!(parse_routes(r#"[{"path":"/a"}]"#).is_err());
        assert!(parse_routes(r#"[{"name":"","path":"/a"}]"#).is_err());
    }

    #[test]
    fn a_STRING_true_does_not_enable_a_capability() {
        // `"messaging": "false"` is truthy in JavaScript. Requiring the boolean
        // means a quoted value cannot open a capability while reading as closed.
        let routes = parse_routes(r#"[{"name":"x","path":"/","messaging":"true"}]"#).unwrap();
        assert!(!routes[0].messaging);
    }

    #[test]
    fn js_only_must_be_declared_not_inferred() {
        let routes = parse_routes(r#"[{"name":"x","path":"/","jsOnly":true}]"#).unwrap();
        assert!(routes[0].js_only);
    }

    #[test]
    fn a_host_route_gets_HOST_semantics() {
        let routes = parse_routes(r#"[{"name":"apm","host":"apm.cloud.example.com"}]"#).unwrap();
        let router = Router::new(routes);
        let ok = vec![("host".to_string(), "apm.cloud.example.com".to_string())];
        let bad = vec![("host".to_string(), "apm.cloud.example.com.evil.com".to_string())];
        assert!(matches!(
            router.resolve(&RequestHead { path: "/", headers: &ok }),
            crate::route::Decision::Route(0)
        ));
        assert!(matches!(
            router.resolve(&RequestHead { path: "/", headers: &bad }),
            crate::route::Decision::NoMatch
        ));
    }

    #[test]
    fn a_non_integer_priority_is_refused() {
        assert!(parse_routes(r#"[{"name":"x","path":"/","priority":1.5}]"#).is_err());
        assert!(parse_routes(r#"[{"name":"x","path":"/","priority":"1"}]"#).is_err());
        assert_eq!(
            parse_routes(r#"[{"name":"x","path":"/","priority":5}]"#).unwrap()[0].priority,
            5
        );
    }

    #[test]
    fn backends_parse_and_reject_junk() {
        let parsed = parse_backends(r#"{"apm":"apm-svc:8200"}"#).unwrap();
        assert_eq!(parsed, vec![("apm".to_string(), "apm-svc:8200".to_string())]);
        assert!(parse_backends("[]").is_err());
        assert!(parse_backends(r#"{"apm":null}"#).is_err());
        assert!(parse_backends(r#"{"apm":""}"#).is_err());
    }

    #[test]
    fn an_empty_list_means_UNSET_not_one_empty_rule() {
        // A rendered config Secret has a key for every declared knob, so an
        // unconfigured one arrives as `FOO=""`.
        assert!(split_list(Some("")).is_empty());
        assert!(split_list(Some("  ")).is_empty());
        assert!(split_list(None).is_empty());
        assert_eq!(split_list(Some("a, b ,, c")), vec!["a", "b", "c"]);
    }

    #[test]
    fn a_nonsense_status_is_refused_rather_than_defaulted() {
        let raw = RawConfig { disabled_path_status: Some("99"), ..Default::default() };
        assert!(build_policy(&raw).is_err());
        let raw = RawConfig { disabled_path_status: Some("abc"), ..Default::default() };
        assert!(build_policy(&raw).is_err());
        let raw = RawConfig { disabled_path_status: Some("403"), ..Default::default() };
        assert_eq!(build_policy(&raw).unwrap().filter.status, 403);
    }

    #[test]
    fn AUTH_PATHS_with_nothing_to_satisfy_it_REFUSES_TO_START() {
        // Allowing the traffic silently ignores an instruction to protect it;
        // denying turns a typo into a production-wide outage. A startup failure
        // is neither, and is visible the moment it happens.
        let raw = RawConfig { auth_paths: Some("/admin"), ..Default::default() };
        let e = build_policy(&raw).unwrap_err();
        assert!(e.0.contains("AUTH_PATHS"), "{}", e.0);

        // …and starts once something can satisfy it.
        let raw = RawConfig {
            auth_paths: Some("/admin"),
            default_auth: Some("oidc"),
            ..Default::default()
        };
        assert!(build_policy(&raw).is_ok());

        // …or when a route declares its own scheme.
        let raw = RawConfig {
            auth_paths: Some("/admin"),
            routes: Some(r#"[{"name":"x","path":"/","auth":"mtls"}]"#),
            ..Default::default()
        };
        assert!(build_policy(&raw).is_ok());
    }

    #[test]
    fn a_built_policy_applies_its_filter_before_routing() {
        let raw = RawConfig {
            routes: Some(r#"[{"name":"api","path":"/"}]"#),
            deny_paths: Some("/admin"),
            ..Default::default()
        };
        let policy = build_policy(&raw).unwrap();
        assert!(matches!(
            policy.decide(&head("/admin")),
            crate::pipeline::Decision::Refused { .. }
        ));
        assert!(matches!(
            policy.decide(&head("/ok")),
            crate::pipeline::Decision::Proceed { .. }
        ));
    }

    #[test]
    fn the_control_prefix_defaults_but_can_be_set() {
        assert_eq!(build_policy(&RawConfig::default()).unwrap().surfaces[0].prefix, "/_");
        let raw = RawConfig { control_prefix: Some("/ctl"), ..Default::default() };
        assert_eq!(build_policy(&raw).unwrap().surfaces[0].prefix, "/ctl");
        // An empty value is UNSET, not a prefix of "".
        let raw = RawConfig { control_prefix: Some(""), ..Default::default() };
        assert_eq!(build_policy(&raw).unwrap().surfaces[0].prefix, "/_");
    }

    #[test]
    fn no_routes_is_legitimate_and_yields_NotFound() {
        let policy = build_policy(&RawConfig::default()).unwrap();
        assert_eq!(policy.decide(&head("/anything")), crate::pipeline::Decision::NotFound);
    }

    #[test]
    fn ROUTES_auth_takes_every_selector_form() {
        let routes = parse_routes(
            r#"[{"name":"a","path":"/a","auth":"oidc"},
                {"name":"b","path":"/b","auth":["mtls","oidc"]},
                {"name":"c","path":"/c","auth":{"methods":["oidc"],"required":false}},
                {"name":"d","path":"/d","auth":false},
                {"name":"e","path":"/e"}]"#,
        )
        .unwrap();
        let auth: Vec<_> = routes.iter().map(|r| r.auth.clone()).collect();
        assert_eq!(auth[0], Some(crate::auth::AuthSelector::required("oidc")));
        assert_eq!(auth[1].as_ref().map(|a| a.methods.len()), Some(2));
        assert_eq!(auth[2], Some(crate::auth::AuthSelector::optional(&["oidc"])));
        assert_eq!(auth[3], Some(crate::auth::AuthSelector::none()));
        assert_eq!(auth[4], None);
    }

    #[test]
    fn ROUTES_an_unreadable_auth_is_an_ERROR_naming_the_route() {
        let error = parse_routes(r#"[{"name":"x","path":"/x","auth":{"methods":"oidc"}}]"#).unwrap_err();
        assert!(error.0.contains("ROUTES[0] (x)"), "{}", error.0);
    }
}
