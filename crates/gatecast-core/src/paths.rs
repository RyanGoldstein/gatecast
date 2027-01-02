//! Path policy — the filter and the auth overrides.
//!
//! ## This runs BEFORE routing, and that is the point
//!
//! Invariant 3 of the port notes. A disabled path is disabled on every surface,
//! on every endpoint, and on routes that do not exist. It is also what let a
//! live production incident be closed by configuration alone, with no deploy:
//! `ALLOW_PATHS` is the standing mitigation for the host-header bypass until
//! 3.0.0 ships.
//!
//! Moving this behind the router would be tidier — the router already knows the
//! route, and scoped rules need it — and it would quietly remove the property
//! that makes it a kill switch. So [`PathFilter`] is deliberately evaluated with
//! no route in hand, and only the *scoped* half of a rule set waits for one.
//!
//! ## Which way each list composes
//!
//! `allow` is permissive and `deny` restrictive, so they compose in opposite
//! directions and `deny` always wins. That asymmetry is not a convention: the
//! restrictive rule is the one somebody adds under pressure, and it must not be
//! cancelled by a broader permissive rule written months earlier.

use crate::glob::Pattern;

/// One parsed rule, optionally scoped to a route.
#[derive(Debug, Clone)]
pub struct PathRule {
    /// `None` when unscoped — applies to every route, and to requests that have
    /// not been routed yet.
    pub route: Option<String>,
    pattern: String,
    compiled: Option<Pattern>,
    /// As written, for the startup summary.
    pub source: String,
}

impl PathRule {
    /// Parse `<pattern>` or `<route>:<pattern>`.
    ///
    /// The route name cannot contain `/` or `*`, which is what distinguishes
    /// `apm:/a` (scoped) from `/a:b` (a path that happens to contain a colon).
    pub fn parse(rule: &str) -> Self {
        let unscoped = |r: &str| PathRule {
            route: None,
            pattern: r.to_string(),
            compiled: compile(r),
            source: rule.to_string(),
        };

        let Some(colon) = rule.find(':') else { return unscoped(rule) };
        if colon == 0 {
            return unscoped(rule);
        }
        let candidate = &rule[..colon];
        if candidate.contains('/') || candidate.contains('*') {
            return unscoped(rule);
        }
        let pattern = &rule[colon + 1..];
        if pattern.is_empty() {
            return unscoped(rule);
        }
        PathRule {
            route: Some(candidate.to_string()),
            pattern: pattern.to_string(),
            compiled: compile(pattern),
            source: rule.to_string(),
        }
    }

    /// Does this rule apply to a request for `route`?
    ///
    /// An unscoped rule applies to everything, INCLUDING a request that has not
    /// been routed — which is how the pre-routing filter works at all.
    pub fn applies_to(&self, route: Option<&str>) -> bool {
        match &self.route {
            None => true,
            Some(scope) => route == Some(scope.as_str()),
        }
    }

    /// Does the rule's pattern cover this path?
    pub fn matches(&self, path: &str) -> bool {
        // `=/path`: exactly that path, nothing beneath it or beside it.
        if let Some(exact) = self.pattern.strip_prefix('=') {
            return path == exact;
        }
        if self.pattern == "*" || self.pattern == "/**" {
            return true;
        }
        if let Some(compiled) = &self.compiled {
            return compiled.matches(path);
        }
        if path == self.pattern {
            return true;
        }
        // A trailing slash only ever means "beneath this".
        if self.pattern.ends_with('/') {
            return path.starts_with(&self.pattern);
        }
        if !path.starts_with(&self.pattern) {
            return false;
        }
        // The next character decides whether this is the same resource or a
        // different one that merely shares a spelling. `/` is obvious; `.`
        // matters because `/_/client` and `/_/client.js` are one
        // endpoint, and a kill switch covering only one of them would look like
        // it worked while leaving the path reachable.
        matches!(path[self.pattern.len()..].chars().next(), Some('/') | Some('.'))
    }
}

fn compile(pattern: &str) -> Option<Pattern> {
    if pattern.contains('*') && !pattern.starts_with('=') {
        Some(Pattern::compile(pattern))
    } else {
        None
    }
}

/// Rules as written, comma-separated, for the startup summary.
fn sources(rules: &[PathRule]) -> String {
    rules.iter().map(|rule| rule.source.as_str()).collect::<Vec<_>>().join(", ")
}

/// Strip the query and fragment. Policy applies to the path, not the arguments.
pub fn path_of(url: &str) -> &str {
    match url.find(['?', '#']) {
        Some(cut) => &url[..cut],
        None => url,
    }
}

/// Which paths are served at all.
#[derive(Debug, Clone, Default)]
pub struct PathFilter {
    allow: Vec<PathRule>,
    deny: Vec<PathRule>,
    /// Answered for a refused path. 404 by default, so a disabled path looks
    /// absent rather than advertising that it exists and is being withheld.
    pub status: u16,
}

impl PathFilter {
    pub fn new(allow: &[&str], deny: &[&str], status: u16) -> Self {
        PathFilter {
            allow: allow.iter().map(|r| PathRule::parse(r)).collect(),
            deny: deny.iter().map(|r| PathRule::parse(r)).collect(),
            status,
        }
    }

    pub fn active(&self) -> bool {
        !self.allow.is_empty() || !self.deny.is_empty()
    }

    /// True when a deny rule is scoped to a route: it applies after routing,
    /// so to proxied traffic only. ⇄ TypeScript `hasScopedRules`.
    pub fn has_scoped_rules(&self) -> bool {
        self.deny.iter().any(|rule| rule.route.is_some())
    }

    /// For the startup summary: `allow=[…] deny=[…]`, or `no path
    /// restrictions`. ⇄ TypeScript `PathFilter.describe()`.
    pub fn describe(&self) -> String {
        let mut parts = Vec::new();
        if !self.allow.is_empty() {
            parts.push(format!("allow=[{}]", sources(&self.allow)));
        }
        if !self.deny.is_empty() {
            parts.push(format!("deny=[{}]", sources(&self.deny)));
        }
        if parts.is_empty() {
            "no path restrictions".to_string()
        } else {
            parts.join(" ")
        }
    }

    /// Is this URL served? `route` is `None` before routing, which is where the
    /// unscoped rules do their work.
    pub fn allows(&self, url: &str, route: Option<&str>) -> bool {
        let path = path_of(url);

        // DENY FIRST, always. See the module docs.
        if self.deny.iter().any(|r| r.applies_to(route) && r.matches(path)) {
            return false;
        }
        // An allow list, once non-empty, is a COMPLETE inventory: anything
        // unlisted is refused, the proxy's own control endpoints included.
        if !self.allow.is_empty() {
            return self.allow.iter().any(|r| r.applies_to(route) && r.matches(path));
        }
        true
    }
}

/// Why a route's own inventory refused a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteRefusal {
    /// The path is not on the route's `allowPaths`.
    Path,
    /// The method is not on the route's `allowMethods`.
    Method,
}

/// A route's own inventory: `allowPaths` and `allowMethods` on a route
/// (`docs/MODULES.md`, the `allow` module). The same rule language as the
/// server-wide `allowPaths` (a boundary-aware prefix, a `*`/`**` glob, or
/// `=/path` for exactly that path), checked against the path the route sees
/// (its `stripPrefix` applied, the query ignored), after authentication.
/// Anything not listed is refused with the path filter's status and never
/// forwarded. ⇄ TypeScript `routeAllow` / `routeAllowRefusal`.
#[derive(Debug, Clone, Default)]
pub struct RouteAllow {
    paths: Option<Vec<PathRule>>,
    methods: Option<Vec<String>>,
}

impl RouteAllow {
    /// `None` when neither list is given. An empty list allows nothing.
    /// A rule scoped to a route (`apm:/x`) is refused: a route's own list
    /// is that route's already.
    pub fn new(paths: Option<&[String]>, methods: Option<&[String]>) -> Result<Option<Self>, String> {
        if paths.is_none() && methods.is_none() {
            return Ok(None);
        }
        let paths = match paths {
            None => None,
            Some(list) => {
                let mut rules = Vec::with_capacity(list.len());
                for raw in list {
                    let rule = raw.trim();
                    if rule.is_empty() {
                        return Err("allowPaths: an empty rule".into());
                    }
                    let parsed = PathRule::parse(rule);
                    if parsed.route.is_some() {
                        return Err(format!("allowPaths: {rule:?} is scoped to a route; a route's own list takes no scope"));
                    }
                    rules.push(parsed);
                }
                Some(rules)
            }
        };
        let methods = match methods {
            None => None,
            Some(list) => {
                let mut out = Vec::with_capacity(list.len());
                for raw in list {
                    let method = raw.trim().to_ascii_uppercase();
                    if method.is_empty() || !method.bytes().all(|b| b.is_ascii_alphabetic()) {
                        return Err(format!("allowMethods: {raw:?} is not an HTTP method"));
                    }
                    if !out.contains(&method) {
                        out.push(method);
                    }
                }
                Some(out)
            }
        };
        Ok(Some(RouteAllow { paths, methods }))
    }

    /// `None` when the request is on the inventory; otherwise which list
    /// refused it (the path is checked first).
    pub fn check(&self, method: &str, url: &str) -> Option<RouteRefusal> {
        let path = path_of(url);
        if let Some(rules) = &self.paths {
            if !rules.iter().any(|rule| rule.matches(path)) {
                return Some(RouteRefusal::Path);
            }
        }
        if let Some(methods) = &self.methods {
            if !methods.iter().any(|m| m.eq_ignore_ascii_case(method)) {
                return Some(RouteRefusal::Method);
            }
        }
        None
    }

    /// For the startup summary: `paths=[…] methods=[…]`.
    pub fn describe(&self) -> String {
        let mut parts = Vec::new();
        if let Some(rules) = &self.paths {
            parts.push(format!("paths=[{}]", sources(rules)));
        }
        if let Some(methods) = &self.methods {
            parts.push(format!("methods=[{}]", methods.join(", ")));
        }
        parts.join(" ")
    }
}

/// What the path policy says about authentication for one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthVerdict {
    /// Must authenticate, overriding the route's own `auth: false`.
    Require,
    /// Exempt from the server-wide default.
    Public,
    /// No opinion; the route decides.
    None,
}

/// Path-based authentication overrides.
#[derive(Debug, Clone, Default)]
pub struct AuthPathPolicy {
    require: Vec<PathRule>,
    public: Vec<PathRule>,
}

impl AuthPathPolicy {
    pub fn new(require: &[&str], public: &[&str]) -> Self {
        AuthPathPolicy {
            require: require.iter().map(|r| PathRule::parse(r)).collect(),
            public: public.iter().map(|r| PathRule::parse(r)).collect(),
        }
    }

    pub fn active(&self) -> bool {
        !self.require.is_empty() || !self.public.is_empty()
    }

    /// True when any `require` rule is configured.
    pub fn has_require(&self) -> bool {
        !self.require.is_empty()
    }

    /// For the startup summary: `require=[…] public=[…]`, or `no path-based
    /// auth rules`. ⇄ TypeScript `AuthPathPolicy.describe()`.
    pub fn describe(&self) -> String {
        let mut parts = Vec::new();
        if !self.require.is_empty() {
            parts.push(format!("require=[{}]", sources(&self.require)));
        }
        if !self.public.is_empty() {
            parts.push(format!("public=[{}]", sources(&self.public)));
        }
        if parts.is_empty() {
            "no path-based auth rules".to_string()
        } else {
            parts.join(" ")
        }
    }

    pub fn decide(&self, url: &str, route: Option<&str>) -> AuthVerdict {
        let path = path_of(url);
        // `require` beats `public`, for the same reason `deny` beats `allow`.
        if self.require.iter().any(|r| r.applies_to(route) && r.matches(path)) {
            return AuthVerdict::Require;
        }
        if self.public.iter().any(|r| r.applies_to(route) && r.matches(path)) {
            return AuthVerdict::Public;
        }
        AuthVerdict::None
    }
}

/// A request target with `prefix` removed, for the backend — TypeScript's
/// `stripPathPrefix`.
///
/// Boundary-aware, as every other path rule here: `/api` strips `/api`,
/// `/api/…` and `/api?…`, never `/apiary`. The result is always a path (`/`
/// when nothing is left). A trailing `/` on the prefix is ignored, so `/api/`
/// and `/api` mean the same; an empty prefix (or `/`) strips nothing.
pub fn strip_path_prefix<'a>(target: &'a str, prefix: &str) -> std::borrow::Cow<'a, str> {
    use std::borrow::Cow;
    let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
    if prefix.is_empty() {
        return Cow::Borrowed(target);
    }
    match target.strip_prefix(prefix) {
        Some("") => Cow::Borrowed("/"),
        Some(rest) if rest.starts_with('/') => Cow::Borrowed(rest),
        Some(rest) if rest.starts_with('?') => Cow::Owned(format!("/{rest}")),
        _ => Cow::Borrowed(target),
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    #[test]
    fn a_prefix_rule_is_segment_aware() {
        let rule = PathRule::parse("/events");
        assert!(rule.matches("/events"));
        assert!(rule.matches("/events/x"));
        // The bug this prevents: a kill switch for /events silently covering an
        // unrelated resource that merely starts with the same letters.
        assert!(!rule.matches("/eventsourcing"));
    }

    #[test]
    fn a_dot_boundary_counts_as_the_same_resource() {
        // `/_/client` and `/_/client.js` are ONE endpoint. A switch
        // that blocked only one would look like it worked.
        let rule = PathRule::parse("/_proxy/client");
        assert!(rule.matches("/_proxy/client"));
        assert!(rule.matches("/_proxy/client.js"));
    }

    #[test]
    fn query_strings_are_not_part_of_the_path() {
        let f = PathFilter::new(&[], &["/admin"], 404);
        assert!(!f.allows("/admin?next=/", None));
        assert!(!f.allows("/admin#x", None));
    }

    #[test]
    fn deny_beats_allow() {
        let f = PathFilter::new(&["/**"], &["/admin"], 404);
        assert!(f.allows("/public", None));
        assert!(!f.allows("/admin", None));
    }

    #[test]
    fn an_allow_list_is_a_complete_inventory() {
        let f = PathFilter::new(&["/api"], &[], 404);
        assert!(f.allows("/api/users", None));
        // Everything unlisted is refused — including the proxy's own endpoints,
        // which is exactly the footgun the option is documented with.
        assert!(!f.allows("/_proxy/client", None));
    }

    #[test]
    fn an_empty_filter_serves_everything() {
        let f = PathFilter::new(&[], &[], 404);
        assert!(!f.active());
        assert!(f.allows("/anything", None));
    }

    #[test]
    fn unscoped_rules_apply_BEFORE_a_route_is_known() {
        // Invariant 3. This is the property that makes it a kill switch.
        let f = PathFilter::new(&[], &["/v1/write"], 404);
        assert!(!f.allows("/v1/write", None));
    }

    #[test]
    fn a_scoped_rule_waits_for_its_route() {
        let f = PathFilter::new(&[], &["elastic:/v1/write"], 404);
        // Not yet routed — a scoped rule cannot fire, and must not.
        assert!(f.allows("/v1/write", None));
        assert!(!f.allows("/v1/write", Some("elastic")));
        // A different route sharing the path is unaffected.
        assert!(f.allows("/v1/write", Some("prometheus")));
    }

    #[test]
    fn a_colon_in_a_path_is_not_a_scope() {
        // `/a:b` is a path containing a colon; `apm:/a` is scoped. The
        // discriminator is that a route name holds no `/` or `*`.
        let rule = PathRule::parse("/a:b");
        assert_eq!(rule.route, None);
        assert!(rule.matches("/a:b"));

        let scoped = PathRule::parse("apm:/a");
        assert_eq!(scoped.route.as_deref(), Some("apm"));
    }

    #[test]
    fn require_beats_public() {
        let p = AuthPathPolicy::new(&["/admin"], &["/admin"]);
        assert_eq!(p.decide("/admin", None), AuthVerdict::Require);
    }

    #[test]
    fn auth_paths_have_no_opinion_off_their_patterns() {
        let p = AuthPathPolicy::new(&["/admin"], &["/health"]);
        assert_eq!(p.decide("/other", None), AuthVerdict::None);
        assert_eq!(p.decide("/health", None), AuthVerdict::Public);
    }

    #[test]
    fn a_star_rule_covers_everything() {
        for r in ["*", "/**"] {
            assert!(PathRule::parse(r).matches("/anything/at/all"));
        }
    }

    #[test]
    fn strip_path_prefix_only_at_a_boundary_and_always_leaves_a_path() {
        for (target, prefix, out) in [
            ("/api/v1?x=1", "/api", "/v1?x=1"),
            ("/api", "/api", "/"),
            ("/api?x=1", "/api", "/?x=1"),
            ("/apiary", "/api", "/apiary"),
            ("/other", "/api", "/other"),
            ("/api/v1", "/api/", "/v1"),
            ("/x", "/", "/x"),
            ("/x", "", "/x"),
        ] {
            assert_eq!(super::strip_path_prefix(target, prefix), out, "{target} - {prefix}");
        }
    }
}
