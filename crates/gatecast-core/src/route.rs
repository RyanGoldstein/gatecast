//! Routing for the Rust pipeline.
//!
//! ## A Rust route is DATA, not code
//!
//! The TypeScript `ShouldHandle` admits a predicate function, and `RouteHandler`
//! carries hooks that are arbitrary JavaScript. Neither can cross into Rust. So
//! the Rust router accepts a declarative subset — path patterns, host patterns
//! and header matchers — and a route that needs JavaScript is not something this
//! router should quietly mismatch. It is marked [`Route::js_only`] and the
//! router **refuses to claim it**, leaving the request to the JavaScript
//! pipeline rather than silently routing it somewhere else.
//!
//! That refusal is the whole safety story for a mixed deployment. A router that
//! guessed would be a routing bypass, which is the same shape as the
//! authentication bypass that prompted this port.
//!
//! ## Default-deny
//!
//! `messaging` defaults to **false** and is compared `== true`. A route
//! assembled from configuration with the field absent lands on deny. This is
//! invariant 1 of the port notes, and it is how a public telemetry route ended
//! up serving an anonymous message bus in 2.x: the capability was implicit.

use crate::glob::Pattern;
use crate::host::HostPattern;

/// How one header is matched.
#[derive(Debug, Clone)]
pub enum HeaderMatch {
    /// Host semantics: anchored, label-aware, port-tolerant. See [`HostPattern`].
    ///
    /// ⚠ SEVERAL patterns, matching if ANY does — not one. A single pattern
    /// cannot express what the host application's real routes need:
    ///
    /// ```text
    /// /^apm\.(?:[a-z0-9-]+\.){0,2}example\.com(?::\d+)?$/i
    /// ```
    ///
    /// "zero to two labels". `apm.*.cloud…` is exactly one; `apm.**.cloud…`
    /// is one or more AND admits arbitrarily deep subdomains the regex refuses.
    /// Expressing it exactly takes three patterns, so the alternative to a list
    /// was rewriting every route as three routes — or widening the match, which
    /// is how the production host-header bypass happened in the first place.
    ///
    /// Each pattern is still anchored and label-aware by construction; this
    /// widens what is EXPRESSIBLE, not what any one pattern matches.
    Host(Vec<HostPattern>),
    /// Any other header: glob over the raw value.
    Glob(Pattern),
}

impl HeaderMatch {
    fn matches(&self, value: &str) -> bool {
        match self {
            HeaderMatch::Host(patterns) => patterns.iter().any(|p| p.matches(value)),
            HeaderMatch::Glob(p) => p.matches(value),
        }
    }
}

/// What a route matches on.
#[derive(Debug, Clone)]
pub enum ShouldHandle {
    /// A path prefix when it contains no `*`, a glob when it does. Mirrors the
    /// TypeScript string form exactly, including that distinction.
    Path { pattern: String, compiled: Option<Pattern> },
    /// Every named header must match. `host` is compiled with host semantics.
    Headers(Vec<(String, HeaderMatch)>),
    /// Any entry admits the request — TypeScript's `RouteMatch[]`. An entry may
    /// combine a path and headers (host among them) and strip its own prefix.
    AnyOf(Vec<RouteMatch>),
}

/// One way into a route, in [`ShouldHandle::AnyOf`]: everything it names must
/// match. ⇄ TypeScript's `RouteMatch`.
#[derive(Debug, Clone, Default)]
pub struct RouteMatch {
    /// A path prefix, or a glob with `*` — [`ShouldHandle::path`]'s rules.
    pub path: Option<ShouldHandle>,
    /// Headers, `host` with host semantics; all must match.
    pub headers: Vec<(String, HeaderMatch)>,
    /// Taken off the path when this entry is the one that matched.
    pub strip_prefix: Option<String>,
}

impl RouteMatch {
    /// An entry matching hosts (any of `patterns`).
    pub fn host(patterns: &[&str]) -> Self {
        RouteMatch {
            headers: vec![("host".to_string(), HeaderMatch::Host(patterns.iter().map(|p| HostPattern::compile(p)).collect()))],
            ..RouteMatch::default()
        }
    }

    /// Also require this path (a prefix, or a glob with `*`).
    pub fn with_path(mut self, pattern: &str) -> Self {
        self.path = Some(ShouldHandle::path(pattern));
        self
    }

    /// Also require this header (a glob; `host` gets host semantics).
    pub fn with_header(mut self, name: &str, pattern: &str) -> Self {
        let lower = name.to_ascii_lowercase();
        let matcher = if lower == "host" { HeaderMatch::Host(vec![HostPattern::compile(pattern)]) } else { HeaderMatch::Glob(Pattern::compile(pattern)) };
        self.headers.push((lower, matcher));
        self
    }

    /// Strip `prefix` from the path when this entry matched.
    pub fn stripping(mut self, prefix: &str) -> Self {
        self.strip_prefix = Some(prefix.to_string());
        self
    }

    /// An entry naming nothing matches nothing. ⇄ TypeScript `matchEntry`.
    fn matches(&self, request: &RequestHead) -> bool {
        if self.path.is_none() && self.headers.is_empty() {
            return false;
        }
        if let Some(path) = &self.path {
            if !path.matches(request) {
                return false;
            }
        }
        ShouldHandle::headers_match(&self.headers, request)
    }
}

/// Take `prefix` off `path_and_query` at a segment boundary only: `/_/m`
/// strips from `/_/m/x` and `/_/m?q` (to `/x`, `/?q`) and from `/_/m` (to
/// `/`), never from `/_/mx`. `None` when it does not apply. ⇄ TypeScript
/// `stripRoutePrefix`.
pub fn strip_route_prefix(path_and_query: &str, prefix: &str) -> Option<String> {
    let rest = path_and_query.strip_prefix(prefix)?;
    if !(rest.is_empty() || rest.starts_with('/') || rest.starts_with('?')) {
        return None;
    }
    Some(if rest.starts_with('/') { rest.to_string() } else { format!("/{rest}") })
}

impl ShouldHandle {
    /// A path prefix or glob.
    pub fn path(pattern: &str) -> Self {
        // A pattern with no `*` is a PREFIX test in TypeScript, not a whole
        // match. Compiling it as a glob would anchor it and silently narrow
        // every plain-string route to an exact match.
        let compiled = if pattern.contains('*') {
            Some(Pattern::compile(pattern))
        } else {
            None
        };
        ShouldHandle::Path { pattern: pattern.to_string(), compiled }
    }

    /// A header matcher. `host` (in any casing) gets [`HostPattern`] semantics.
    ///
    /// One pattern per header. Use [`ShouldHandle::host_any`] for a host that
    /// needs several.
    pub fn headers(entries: &[(&str, &str)]) -> Self {
        ShouldHandle::Headers(
            entries
                .iter()
                .map(|(name, value)| {
                    let lower = name.to_ascii_lowercase();
                    let matcher = if lower == "host" {
                        HeaderMatch::Host(vec![HostPattern::compile(value)])
                    } else {
                        HeaderMatch::Glob(Pattern::compile(value))
                    };
                    (lower, matcher)
                })
                .collect(),
        )
    }

    /// A host matched by ANY of several patterns.
    ///
    /// ⚠ The form real routes need. A host regex admitting "zero to two labels"
    /// has no single equivalent — `*` is exactly one label and `**` is one or
    /// more AND unbounded — so the honest translation is the three patterns that
    /// say precisely that:
    ///
    /// ```
    /// # use gatecast_core::route::ShouldHandle;
    /// ShouldHandle::host_any(&[
    ///     "apm.example.com",
    ///     "apm.*.example.com",
    ///     "apm.*.*.example.com",
    /// ]);
    /// ```
    ///
    /// Each stays anchored and label-aware, so this widens what can be
    /// EXPRESSED without widening what any pattern matches. `apm.a.b.c.cloud…`
    /// is still refused, as the regex refuses it.
    pub fn host_any(patterns: &[&str]) -> Self {
        ShouldHandle::Headers(vec![(
            "host".to_string(),
            HeaderMatch::Host(patterns.iter().map(|p| HostPattern::compile(p)).collect()),
        )])
    }

    /// Any of several entries. ⇄ TypeScript's `shouldHandle: RouteMatch[]`.
    pub fn any_of(entries: Vec<RouteMatch>) -> Self {
        ShouldHandle::AnyOf(entries)
    }

    /// The prefix to strip for this request: the `strip_prefix` of the first
    /// [`ShouldHandle::AnyOf`] entry that matches it. ⇄ TypeScript
    /// `matchRequestDetail`.
    pub fn strip_for(&self, request: &RequestHead) -> Option<&str> {
        match self {
            ShouldHandle::AnyOf(entries) => entries.iter().find(|e| e.matches(request)).and_then(|e| e.strip_prefix.as_deref()),
            _ => None,
        }
    }

    fn headers_match(entries: &[(String, HeaderMatch)], request: &RequestHead) -> bool {
        entries.iter().all(|(name, matcher)| {
            match request.header(name) {
                // An ABSENT header is a mismatch, never a pass. A matcher
                // that ignored absence would make `{ host: … }` match a
                // request carrying no Host at all.
                None => false,
                Some(value) => matcher.matches(value),
            }
        })
    }

    fn matches(&self, request: &RequestHead) -> bool {
        match self {
            ShouldHandle::Path { pattern, compiled } => match compiled {
                Some(p) => p.matches(request.path),
                None => request.path.starts_with(pattern.as_str()),
            },
            ShouldHandle::Headers(entries) => ShouldHandle::headers_match(entries, request),
            ShouldHandle::AnyOf(entries) => entries.iter().any(|e| e.matches(request)),
        }
    }
}

/// The part of a request routing needs. Borrowed, so matching allocates nothing.
pub struct RequestHead<'a> {
    pub path: &'a str,
    /// Lowercased header names paired with their values.
    pub headers: &'a [(String, String)],
}

impl<'a> RequestHead<'a> {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

/// A declarative route.
#[derive(Debug, Clone)]
pub struct Route {
    /// Defaults to the filename on the TypeScript side; what a scoped path rule
    /// names. Never derived from the backend — several routes may share one.
    pub name: String,
    pub should_handle: ShouldHandle,
    /// Higher wins. Equal priorities keep declaration order.
    pub priority: i32,
    /// WebSocket and SSE. **Default-deny**; see the module docs.
    pub messaging: bool,
    /// `messaging.byReference` (docs/BY-REFERENCE.md): frames larger than
    /// `min_bytes` go by reference. `None`: every frame goes as it is.
    pub by_reference: Option<crate::by_reference::ByReferenceRule>,
    /// How the route authenticates — any [`AuthSelector`](crate::auth::AuthSelector)
    /// form (one method, several, optional). `None` is unauthenticated, as before.
    pub auth: Option<crate::auth::AuthSelector>,
    /// Named backend, or `None` for a route that answers directly.
    pub backend: Option<String>,
    /// True when this route needs JavaScript — a predicate `shouldHandle`, a
    /// hook, or a `matchPrincipal`. The Rust router will not claim it.
    pub js_only: bool,
    /// The route's `replay` setting as written (JSON) — see [`crate::replay`].
    pub replay: Option<crate::json::Value>,
    /// The route's `leadership` setting as written (JSON) — see [`crate::leadership`];
    /// checked when the routes are parsed.
    pub leadership: Option<crate::json::Value>,
    /// The route's `presence` setting as written (JSON) — see [`crate::presence`];
    /// checked when the routes are parsed.
    pub presence: Option<crate::json::Value>,
    /// The WebSocket protocols a messaging route serves (`"json"`,
    /// `"binary"`; docs/TYPED-STREAMS.md). `None`: `["json"]`.
    pub protocols: Option<Vec<String>>,
    /// `allowCidrs` / `denyCidrs` (`docs/LIMITS.md` §6), before auth.
    pub ip: Option<crate::ip_list::IpList>,
    /// The route's own `limits` and `session` options, as configured — compiled
    /// by `gatecast_proxy::route_options` (they need the proxy's types).
    pub limits: Option<serde_json::Value>,
    pub session: Option<serde_json::Value>,
    /// `cors` (`docs/CORS.md`): hostname lists only.
    pub cors: Option<crate::cors::CorsPolicy>,
    /// `logUpstream`: backend answers to log (`crate::upstream_log`).
    pub log_upstream: Option<std::sync::Arc<crate::upstream_log::UpstreamLog>>,
    /// The route's modules as its configuration declares them — which host
    /// each needs (`crate::module_host`). A route with a `node` module is
    /// `js_only`: only Node can serve it.
    pub modules: Vec<crate::module_host::ModuleDecl>,
    /// `allowPaths` / `allowMethods`: the route's own inventory
    /// ([`crate::paths::RouteAllow`]), checked after authentication.
    pub allow: Option<crate::paths::RouteAllow>,
    /// `signAws`: sign what is forwarded with AWS SigV4 (`docs/AWS.md`).
    pub sign_aws: Option<SignAws>,
    /// `connectionRegistry`: keep each principal's live callback URLs in
    /// Redis ([`crate::registry`]).
    pub registry: Option<crate::registry::RegistryRule>,
}

/// A route's `signAws`: the service and region forwarded requests are
/// signed for (`docs/AWS.md`). `region: None` is the backend host's
/// ([`crate::aws::region_of_host`] with the `aws` feature).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignAws {
    pub service: String,
    pub region: Option<String>,
}

impl SignAws {
    /// `{ "service": "execute-api", "region"?: "us-west-2" }`.
    pub fn from_json(value: &serde_json::Value) -> Result<Self, String> {
        let object = value.as_object().ok_or("signAws must be an object { service, region? }")?;
        if let Some(unknown) = object.keys().find(|k| !["service", "region"].contains(&k.as_str())) {
            return Err(format!("signAws: unknown field {unknown:?}"));
        }
        let token = |name: &str| -> Result<Option<String>, String> {
            match object.get(name) {
                None => Ok(None),
                Some(serde_json::Value::String(s)) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') => Ok(Some(s.clone())),
                Some(_) => Err(format!("signAws.{name} must be lowercase letters, digits and hyphens")),
            }
        };
        Ok(SignAws { service: token("service")?.ok_or("signAws.service is required (e.g. execute-api, lambda)")?, region: token("region")? })
    }
}

impl Route {
    /// A minimal route. Everything not named here is default-deny.
    pub fn new(name: &str, should_handle: ShouldHandle) -> Self {
        Route {
            name: name.to_string(),
            should_handle,
            priority: 0,
            messaging: false,
            by_reference: None,
            auth: None,
            backend: None,
            js_only: false,
            replay: None,
            leadership: None,
            presence: None,
            protocols: None,
            ip: None,
            limits: None,
            session: None,
            cors: None,
            log_upstream: None,
            modules: Vec::new(),
            allow: None,
            sign_aws: None,
            registry: None,
        }
    }
}

/// What the router decided.
#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    /// This route handles it, by index into the router's route list.
    Route(usize),
    /// A route matched but needs JavaScript. The Rust pipeline must hand the
    /// request over rather than serve it.
    Delegate(usize),
    /// Nothing matched. The caller applies its fallback — 404 by default.
    NoMatch,
}

/// Routes in evaluation order.
#[derive(Debug)]
pub struct Router {
    routes: Vec<Route>,
    /// Evaluation order as indices into `routes`, sorted by priority.
    order: Vec<usize>,
}

impl Router {
    pub fn new(routes: Vec<Route>) -> Self {
        let mut order: Vec<usize> = (0..routes.len()).collect();
        // STABLE, so equal priorities keep declaration order — which is the
        // documented tie-break and the one a filename-ordered handlers directory
        // relies on.
        order.sort_by_key(|&i| std::cmp::Reverse(routes[i].priority));
        Router { routes, order }
    }

    pub fn routes(&self) -> &[Route] {
        &self.routes
    }

    /// First match wins.
    pub fn resolve(&self, request: &RequestHead) -> Decision {
        for &i in &self.order {
            let route = &self.routes[i];
            if route.should_handle.matches(request) {
                return if route.js_only {
                    Decision::Delegate(i)
                } else {
                    Decision::Route(i)
                };
            }
        }
        Decision::NoMatch
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod any_of_tests {
    use super::*;

    fn messages() -> Router {
        Router::new(vec![
            Route::new(
                "messages",
                ShouldHandle::any_of(vec![
                    RouteMatch::host(&["messages.example.com"]),
                    RouteMatch::host(&["example.com"]).with_path("/_/messages").stripping("/_/messages"),
                ]),
            ),
            Route::new("site", ShouldHandle::host_any(&["example.com"])),
        ])
    }

    fn decide(router: &Router, host: &str, path: &str) -> (Decision, Option<String>) {
        let headers = vec![("host".to_string(), host.to_string())];
        let head = RequestHead { path, headers: &headers };
        let decision = router.resolve(&head);
        let strip = match decision {
            Decision::Route(i) => router.routes()[i].should_handle.strip_for(&head).map(str::to_string),
            _ => None,
        };
        (decision, strip)
    }

    #[test]
    fn its_own_host_or_a_path_on_another_and_only_the_second_strips() {
        let router = messages();
        assert_eq!(decide(&router, "messages.example.com", "/socket"), (Decision::Route(0), None));
        assert_eq!(decide(&router, "example.com:443", "/_/messages/socket"), (Decision::Route(0), Some("/_/messages".into())));
        assert_eq!(decide(&router, "example.com", "/docs"), (Decision::Route(1), None));
    }

    #[test]
    fn the_strip_is_at_a_segment_boundary_as_TypeScript_does() {
        assert_eq!(strip_route_prefix("/_/messages/socket?x=1", "/_/messages").as_deref(), Some("/socket?x=1"));
        assert_eq!(strip_route_prefix("/_/messages", "/_/messages").as_deref(), Some("/"));
        assert_eq!(strip_route_prefix("/_/messages?x=1", "/_/messages").as_deref(), Some("/?x=1"));
        assert_eq!(strip_route_prefix("/_/messagesx", "/_/messages"), None);
        assert_eq!(strip_route_prefix("/other", "/_/messages"), None);
    }

    #[test]
    fn an_entry_naming_nothing_matches_nothing_and_headers_all_must_match() {
        let headers = vec![("host".to_string(), "h".to_string()), ("x-tenant".to_string(), "acme".to_string())];
        let head = RequestHead { path: "/api/1", headers: &headers };
        assert!(!ShouldHandle::any_of(vec![RouteMatch::default()]).matches(&head));
        let tenant = |p: &str| ShouldHandle::any_of(vec![RouteMatch { path: Some(ShouldHandle::path("/api")), ..RouteMatch::default() }.with_header("x-tenant", p)]);
        assert!(tenant("a*").matches(&head));
        assert!(!tenant("z*").matches(&head));
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod host_any_tests {
    use super::*;

    /// the host application's real matcher, as three patterns.
    ///
    /// The regex it replaces:
    /// `^apm\.(?:[a-z0-9-]+\.){0,2}example\.com(?::\d+)?$`
    fn apm() -> Router {
        Router::new(vec![Route::new(
            "apm",
            ShouldHandle::host_any(&[
                "apm.example.com",
                "apm.*.example.com",
                "apm.*.*.example.com",
            ]),
        )])
    }

    fn routes(router: &Router, host: &str) -> bool {
        let headers = vec![("host".to_string(), host.to_string())];
        router.resolve(&RequestHead { path: "/", headers: &headers }) == Decision::Route(0)
    }

    #[test]
    fn it_matches_EXACTLY_what_the_regex_did() {
        let router = apm();
        // Zero, one and two labels — everything the regex admitted.
        assert!(routes(&router, "apm.example.com"));
        assert!(routes(&router, "apm.dev.example.com"));
        assert!(routes(&router, "apm.us-west-2.dev.example.com"));
        // ...including the hyphen `\w` excluded, which only ever matched
        // because the regex was unanchored.
        assert!(routes(&router, "apm.us-west-2.example.com"));
        // ...and a port, which a client chooses to send.
        assert!(routes(&router, "apm.example.com:443"));
    }

    #[test]
    fn it_still_refuses_the_strings_used_against_production() {
        let router = apm();
        assert!(!routes(&router, "apm.example.com.evil.com"));
        assert!(!routes(&router, "evilapm.example.com"));
    }

    #[test]
    fn a_list_does_not_widen_what_any_PATTERN_matches() {
        // The worry a list raises: that admitting several is a step back toward
        // the permissive regex. It is not — three anchored patterns still refuse
        // a third label, which `**` would have admitted.
        let router = apm();
        assert!(!routes(&router, "apm.a.b.c.example.com"));

        let wildcard = Router::new(vec![Route::new(
            "wide",
            ShouldHandle::host_any(&["apm.**.example.com"]),
        )]);
        assert!(routes(&wildcard, "apm.a.b.c.example.com"), "`**` is the wide one");
    }

    #[test]
    fn an_absent_host_never_matches() {
        let router = apm();
        let headers: Vec<(String, String)> = vec![];
        assert_eq!(router.resolve(&RequestHead { path: "/", headers: &headers }), Decision::NoMatch);
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn head<'a>(path: &'a str, headers: &'a [(String, String)]) -> RequestHead<'a> {
        RequestHead { path, headers }
    }

    fn hdrs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
    }

    #[test]
    fn a_plain_string_is_a_prefix_not_an_exact_match() {
        let r = Router::new(vec![Route::new("api", ShouldHandle::path("/api"))]);
        assert_eq!(r.resolve(&head("/api/users", &[])), Decision::Route(0));
        assert_eq!(r.resolve(&head("/api", &[])), Decision::Route(0));
        assert_eq!(r.resolve(&head("/other", &[])), Decision::NoMatch);
    }

    #[test]
    fn a_star_makes_it_a_whole_match() {
        let r = Router::new(vec![Route::new("v1", ShouldHandle::path("/v1/*"))]);
        assert_eq!(r.resolve(&head("/v1/write", &[])), Decision::Route(0));
        // Anchored: `*` stops at `/`, so a deeper path is not this route.
        assert_eq!(r.resolve(&head("/v1/a/b", &[])), Decision::NoMatch);
    }

    #[test]
    fn host_routes_use_host_semantics_and_reject_the_bypass() {
        let r = Router::new(vec![Route::new(
            "apm",
            ShouldHandle::headers(&[("host", "apm.example.com")]),
        )]);
        let ok = hdrs(&[("host", "apm.example.com")]);
        assert_eq!(r.resolve(&head("/", &ok)), Decision::Route(0));

        for bad in ["apm.example.com.evil.com", "evilapm.example.com"] {
            let h = hdrs(&[("host", bad)]);
            assert_eq!(r.resolve(&head("/", &h)), Decision::NoMatch, "{bad}");
        }
        // …and a port is still the same host.
        let port = hdrs(&[("host", "apm.example.com:443")]);
        assert_eq!(r.resolve(&head("/", &port)), Decision::Route(0));
    }

    #[test]
    fn an_absent_header_is_a_mismatch_not_a_pass() {
        let r = Router::new(vec![Route::new(
            "apm",
            ShouldHandle::headers(&[("host", "apm.example.com")]),
        )]);
        assert_eq!(r.resolve(&head("/", &[])), Decision::NoMatch);
    }

    #[test]
    fn every_named_header_must_match() {
        let r = Router::new(vec![Route::new(
            "both",
            ShouldHandle::headers(&[("host", "a.example.com"), ("x-tier", "gold")]),
        )]);
        assert_eq!(
            r.resolve(&head("/", &hdrs(&[("host", "a.example.com"), ("x-tier", "gold")]))),
            Decision::Route(0)
        );
        assert_eq!(
            r.resolve(&head("/", &hdrs(&[("host", "a.example.com"), ("x-tier", "silver")]))),
            Decision::NoMatch
        );
    }

    #[test]
    fn a_js_only_route_is_DELEGATED_never_served() {
        // The safety property for a mixed pipeline: Rust must not serve a route
        // whose behaviour lives in JavaScript, and must not skip past it to a
        // later route either — that would be a routing bypass.
        let mut js = Route::new("hooked", ShouldHandle::path("/"));
        js.js_only = true;
        let r = Router::new(vec![js, Route::new("catch", ShouldHandle::path("/"))]);
        assert_eq!(r.resolve(&head("/anything", &[])), Decision::Delegate(0));
    }

    #[test]
    fn priority_beats_declaration_order_and_ties_keep_it() {
        let mut low = Route::new("low", ShouldHandle::path("/"));
        low.priority = 0;
        let mut high = Route::new("high", ShouldHandle::path("/"));
        high.priority = 10;
        // `high` is declared SECOND but must win.
        let r = Router::new(vec![low, high]);
        assert_eq!(r.resolve(&head("/x", &[])), Decision::Route(1));

        // Equal priority: the first declared wins.
        let r2 = Router::new(vec![
            Route::new("first", ShouldHandle::path("/")),
            Route::new("second", ShouldHandle::path("/")),
        ]);
        assert_eq!(r2.resolve(&head("/x", &[])), Decision::Route(0));
    }

    #[test]
    fn messaging_defaults_to_deny() {
        // Invariant 1. A route built without naming the capability must not have
        // it — this is the field that turned a telemetry route into a message bus.
        assert!(!Route::new("r", ShouldHandle::path("/")).messaging);
    }

    #[test]
    fn nothing_matches_when_no_route_does() {
        let r = Router::new(vec![Route::new("api", ShouldHandle::path("/api"))]);
        assert_eq!(r.resolve(&head("/nope", &[])), Decision::NoMatch);
    }
}
