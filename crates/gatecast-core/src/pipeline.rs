//! The request pipeline — what happens in which order.
//!
//! Every module this composes is already tested on its own. What is NOT tested
//! by any of them is the **sequence**, and the sequence is where the security
//! properties actually live: a pipeline that ran the path filter after routing
//! would pass every other test in this crate while losing the property that
//! makes the filter a kill switch.
//!
//! So the order is expressed once, here, as a pure function over a decision —
//! no sockets, no I/O — which is what makes it assertable.
//!
//! ## The order, and why each step is where it is
//!
//! 1. **Unscoped path filter.** Before routing, before control endpoints,
//!    before authentication. A disabled path is disabled on every surface, on
//!    every endpoint, and on routes that do not exist — which is what let a live
//!    production incident be closed by configuration alone, with no deploy.
//! 2. **Control endpoints.** They belong to the proxy, not to a route, and are
//!    matched before the router so a route cannot shadow one.
//! 3. **Routing.** Produces a route, a delegation to JavaScript, or nothing.
//! 4. **Scoped path filter.** Only now, because a scoped rule names a ROUTE and
//!    there was no route to name until step 3.
//! 5. **Path auth verdict → selector.** `require` forces authentication;
//!    `public` removes it; neither changes which METHODS may prove identity.
//! 6. **Authentication.** Last, because everything above can refuse a request
//!    without ever touching a credential — and refusing earlier is both cheaper
//!    and less surface.
//!
//! ⚠ Steps 1 and 4 are the same filter asked two different questions. Collapsing
//! them into one call after routing would be tidier and would silently move the
//! kill switch behind the router.

use crate::auth::{apply_path_verdict, AuthSelector};
use crate::paths::{AuthPathPolicy, PathFilter};
use crate::route::{Decision as RouteDecision, RequestHead, Router};

/// What the pipeline decided, before any credential was checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Refused by path policy. Carries the configured status — 404 by default,
    /// so a disabled path looks absent rather than advertising that it exists
    /// and is being withheld.
    Refused { status: u16, stage: Stage },
    /// A control endpoint owned by the proxy, on `surface` (an index into the
    /// policy's surfaces).
    Control { endpoint: String, surface: usize },
    /// Matched a route that needs JavaScript. The Rust pipeline must hand the
    /// request over, NOT serve it and NOT skip to a later route.
    Delegate { route: usize },
    /// Proceed, authenticating with this selector.
    Proceed { route: usize, selector: AuthSelector },
    /// Nothing matched. 404 by default — a route-less request is not a gateway
    /// error, and answering 502 would blame a healthy upstream.
    NotFound,
}

/// Which step refused a request. Reported so a log names the reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    /// Unscoped rules, before routing.
    PathFilterPreRouting,
    /// Scoped rules, after a route is known.
    PathFilterScoped,
}

/// Everything the pipeline needs that does not come from a socket.
pub struct Policy<'a> {
    pub filter: &'a PathFilter,
    pub auth_paths: &'a AuthPathPolicy,
    pub router: &'a Router,
    /// The surfaces served on this listener, LONGEST prefix first
    /// (`gatecast_core::surfaces::surfaces_on`) — each with its own prefix and
    /// endpoints.
    pub surfaces: &'a [crate::surfaces::ResolvedSurface],
    /// Server-wide scheme for routes naming none.
    pub default_method: Option<&'a str>,
}

/// An OWNED policy, for callers that cannot hold borrows across a connection.
///
/// `Policy` borrows so the hot path allocates nothing, but a server holds its
/// configuration in an `Arc` for the process lifetime and has nowhere to borrow
/// from. This owns the parts and lends them per request.
#[derive(Debug)]
pub struct PolicySet {
    pub filter: PathFilter,
    pub auth_paths: AuthPathPolicy,
    pub router: Router,
    /// Surfaces on this listener, longest prefix first.
    pub surfaces: Vec<crate::surfaces::ResolvedSurface>,
    pub default_method: Option<String>,
}

impl PolicySet {
    pub fn decide(&self, request: &RequestHead) -> Decision {
        decide(
            &Policy {
                filter: &self.filter,
                auth_paths: &self.auth_paths,
                router: &self.router,
                surfaces: &self.surfaces,
                default_method: self.default_method.as_deref(),
            },
            request,
        )
    }

    /// The route a decision named, when it named one.
    pub fn route(&self, index: usize) -> Option<&crate::route::Route> {
        self.router.routes().get(index)
    }
}

/// Run the pipeline over one request head.
pub fn decide(policy: &Policy, request: &RequestHead) -> Decision {
    // ── 1. Unscoped path filter ───────────────────────────────────────
    // `None` for the route: there is no route yet, and that is the point.
    if !policy.filter.allows(request.path, None) {
        return Decision::Refused {
            status: policy.filter.status,
            stage: Stage::PathFilterPreRouting,
        };
    }

    // ── 2. Control endpoints ──────────────────────────────────────────
    // Before the router, so a route cannot shadow one. A route that could
    // capture `/_/callback` would be able to intercept another
    // connection's messages.
    // The surface's own matcher (`gatecast_core::surfaces::control_endpoint_at`),
    // the one TypeScript's dispatcher and `isControlPathElsewhere` share.
    for (index, surface) in policy.surfaces.iter().enumerate() {
        if let Some(endpoint) = crate::surfaces::control_endpoint_at(request.path, surface) {
            return Decision::Control { endpoint: endpoint.to_string(), surface: index };
        }
    }

    // ── 3. Routing ────────────────────────────────────────────────────
    let (index, route) = match policy.router.resolve(request) {
        RouteDecision::NoMatch => return Decision::NotFound,
        RouteDecision::Delegate(i) => return Decision::Delegate { route: i },
        RouteDecision::Route(i) => (i, &policy.router.routes()[i]),
    };

    // ── 4. Scoped path filter ─────────────────────────────────────────
    // Only reachable now: a scoped rule names a route, and there was none.
    if !policy.filter.allows(request.path, Some(&route.name)) {
        return Decision::Refused {
            status: policy.filter.status,
            stage: Stage::PathFilterScoped,
        };
    }

    // ── 5. Path verdict → selector ────────────────────────────────────
    // A route naming no method uses the server-wide default — TypeScript's
    // `normaliseAuth(undefined, default)`. ⚠ It used to become "none" here, so
    // a default applied only where `authPaths` required it, and a route naming
    // nothing was served unauthenticated where TypeScript asked for a credential.
    let declared = route.auth.clone().unwrap_or_else(|| match policy.default_method {
        Some(method) => AuthSelector::required(method),
        None => AuthSelector::none(),
    });
    let verdict = policy.auth_paths.decide(request.path, Some(&route.name));
    let selector = apply_path_verdict(&declared, verdict, policy.default_method);

    // ── 6. Authentication happens to the CALLER's side of this ────────
    // Deliberately not here: verifying a credential needs I/O, and keeping it
    // out is what lets the whole ordering be tested without a network.
    Decision::Proceed { route: index, selector }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;
    use crate::route::{Route, ShouldHandle};

    fn policy<'a>(
        filter: &'a PathFilter,
        auth_paths: &'a AuthPathPolicy,
        router: &'a Router,
        control: &'a [crate::surfaces::ResolvedSurface],
    ) -> Policy<'a> {
        Policy {
            filter,
            auth_paths,
            router,
            surfaces: control,
            default_method: Some("oidc"),
        }
    }

    /// One surface on `/_` hosting `endpoints`.
    fn surfaces(endpoints: &[&str]) -> Vec<crate::surfaces::ResolvedSurface> {
        vec![crate::surfaces::ResolvedSurface::main("/_proxy", endpoints.iter().map(|e| e.to_string()).collect())]
    }

    fn head(path: &str) -> RequestHead<'_> {
        RequestHead { path, headers: &[] }
    }

    fn routes(list: Vec<Route>) -> Router {
        Router::new(list)
    }

    #[test]
    fn a_disabled_path_is_refused_BEFORE_routing() {
        // The property that makes the filter a kill switch: it does not matter
        // whether a route exists, what it is called, or what it can do.
        let filter = PathFilter::new(&[], &["/admin"], 404);
        let paths = AuthPathPolicy::default();
        let router = routes(vec![Route::new("api", ShouldHandle::path("/"))]);
        let p = policy(&filter, &paths, &router, &[]);

        assert_eq!(
            decide(&p, &head("/admin")),
            Decision::Refused { status: 404, stage: Stage::PathFilterPreRouting }
        );
    }

    #[test]
    fn a_disabled_path_is_refused_even_when_the_route_needs_JAVASCRIPT() {
        // The ordering bug this catches: running the filter after routing would
        // return Delegate here, handing a disabled path to the JS pipeline —
        // which would then serve it, because the filter already "passed".
        let filter = PathFilter::new(&[], &["/admin"], 404);
        let paths = AuthPathPolicy::default();
        let mut js = Route::new("hooked", ShouldHandle::path("/"));
        js.js_only = true;
        let router = routes(vec![js]);
        let p = policy(&filter, &paths, &router, &[]);

        let decision = decide(&p, &head("/admin"));
        assert!(
            matches!(decision, Decision::Refused { .. }),
            "expected a refusal, got {decision:?}"
        );
    }

    #[test]
    fn a_disabled_path_is_refused_even_when_it_names_a_CONTROL_endpoint() {
        // Same ordering property, the other direction: the filter must beat the
        // control endpoints too, or `/_/publish` could not be switched off.
        let filter = PathFilter::new(&[], &["/_proxy/publish"], 404);
        let paths = AuthPathPolicy::default();
        let router = routes(vec![]);
        let control = surfaces(&["publish"]);
        let p = policy(&filter, &paths, &router, &control);

        assert!(matches!(
            decide(&p, &head("/_proxy/publish/topic")),
            Decision::Refused { .. }
        ));
    }

    #[test]
    fn a_control_endpoint_is_matched_BEFORE_the_router() {
        // A route that could capture `/_/callback` would be able to
        // intercept another connection's messages.
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::default();
        let router = routes(vec![Route::new("catchall", ShouldHandle::path("/"))]);
        let control = surfaces(&["callback"]);
        let p = policy(&filter, &paths, &router, &control);

        assert_eq!(
            decide(&p, &head("/_proxy/callback/c1/sig")),
            Decision::Control { endpoint: "callback".into(), surface: 0 }
        );
    }

    #[test]
    fn a_control_endpoint_wins_even_when_NO_route_matches() {
        // ⚠ Added after mutation testing: moving the control check after routing
        // passed every other test, because with a catch-all route present the
        // check still beat `Proceed`. It only breaks where the router returns
        // early — no match, or a delegation — which is exactly where a control
        // endpoint would become a 404 or get handed to the JS pipeline.
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::default();
        let router = routes(vec![]); // nothing matches
        let control = surfaces(&["callback"]);
        let p = policy(&filter, &paths, &router, &control);

        assert_eq!(
            decide(&p, &head("/_proxy/callback/c1/sig")),
            Decision::Control { endpoint: "callback".into(), surface: 0 },
            "a control endpoint must not become a 404 for want of a route"
        );
    }

    #[test]
    fn a_control_endpoint_wins_over_a_js_only_route() {
        // The other early return. Delegating a control path would hand the
        // proxy's own endpoint to consumer JavaScript.
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::default();
        let mut js = Route::new("hooked", ShouldHandle::path("/"));
        js.js_only = true;
        let router = routes(vec![js]);
        let control = surfaces(&["callback"]);
        let p = policy(&filter, &paths, &router, &control);

        assert_eq!(
            decide(&p, &head("/_proxy/callback/c1/sig")),
            Decision::Control { endpoint: "callback".into(), surface: 0 }
        );
    }

    #[test]
    fn an_unhosted_control_endpoint_falls_through_to_routing() {
        // Endpoints are derived per surface; one not hosted here is not special.
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::default();
        let router = routes(vec![Route::new("catchall", ShouldHandle::path("/"))]);
        let p = policy(&filter, &paths, &router, &[]);

        assert!(matches!(
            decide(&p, &head("/_proxy/callback/c1/sig")),
            Decision::Proceed { .. }
        ));
    }

    #[test]
    fn a_SCOPED_rule_only_applies_once_the_route_is_known() {
        let filter = PathFilter::new(&[], &["elastic:/v1/write"], 404);
        let paths = AuthPathPolicy::default();
        let p_elastic = routes(vec![Route::new("elastic", ShouldHandle::path("/"))]);
        let p_other = routes(vec![Route::new("prometheus", ShouldHandle::path("/"))]);

        assert_eq!(
            decide(&policy(&filter, &paths, &p_elastic, &[]), &head("/v1/write")),
            Decision::Refused { status: 404, stage: Stage::PathFilterScoped },
            "refused for the named route"
        );
        assert!(
            matches!(
                decide(&policy(&filter, &paths, &p_other, &[]), &head("/v1/write")),
                Decision::Proceed { .. }
            ),
            "a different route sharing the path is unaffected"
        );
    }

    #[test]
    fn a_js_only_route_is_delegated_not_served() {
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::default();
        let mut js = Route::new("hooked", ShouldHandle::path("/"));
        js.js_only = true;
        let router = routes(vec![js, Route::new("later", ShouldHandle::path("/"))]);
        let p = policy(&filter, &paths, &router, &[]);

        // NOT Proceed{route:1} — skipping past it would be a routing bypass.
        assert_eq!(decide(&p, &head("/x")), Decision::Delegate { route: 0 });
    }

    #[test]
    fn nothing_matching_is_NOT_FOUND_not_a_gateway_error() {
        // 2.x forwarded unmatched traffic to a backend literally named
        // `default`, or answered 502 — blaming a healthy upstream for a request
        // that simply had no route.
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::default();
        let router = routes(vec![Route::new("api", ShouldHandle::path("/api"))]);
        let p = policy(&filter, &paths, &router, &[]);

        assert_eq!(decide(&p, &head("/nowhere")), Decision::NotFound);
    }

    #[test]
    fn auth_paths_force_a_route_that_declared_none() {
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::new(&["/admin"], &[]);
        let router = routes(vec![Route::new("open", ShouldHandle::path("/"))]);
        let p = policy(&filter, &paths, &router, &[]);

        match decide(&p, &head("/admin")) {
            Decision::Proceed { selector, .. } => {
                assert!(selector.required);
                assert_eq!(selector.methods, vec!["oidc".to_string()]);
            }
            other => panic!("expected Proceed, got {other:?}"),
        }
    }

    #[test]
    fn a_route_naming_no_method_uses_the_default_as_typescript_does() {
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::default();
        let mut explicit_none = Route::new("open", ShouldHandle::path("/open"));
        explicit_none.auth = Some(AuthSelector::none());
        let router = routes(vec![explicit_none, Route::new("named-none", ShouldHandle::path("/"))]);
        let p = policy(&filter, &paths, &router, &[]);

        match decide(&p, &head("/x")) {
            Decision::Proceed { selector, .. } => {
                assert!(selector.required);
                assert_eq!(selector.methods, vec!["oidc".to_string()]);
            }
            other => panic!("expected Proceed, got {other:?}"),
        }
        // `auth: false` is a decision, not an omission: the default never applies.
        match decide(&p, &head("/open")) {
            Decision::Proceed { selector, .. } => assert!(selector.is_unauthenticated()),
            other => panic!("expected Proceed, got {other:?}"),
        }
        let mut no_default = policy(&filter, &paths, &router, &[]);
        no_default.default_method = None;
        match decide(&no_default, &head("/x")) {
            Decision::Proceed { selector, .. } => assert!(selector.is_unauthenticated()),
            other => panic!("expected Proceed, got {other:?}"),
        }
    }

    #[test]
    fn public_paths_remove_authentication_a_route_declared() {
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::new(&[], &["/health"]);
        let mut route = Route::new("api", ShouldHandle::path("/"));
        route.auth = Some(AuthSelector::required("oidc"));
        let router = routes(vec![route]);
        let p = policy(&filter, &paths, &router, &[]);

        match decide(&p, &head("/health")) {
            Decision::Proceed { selector, .. } => assert!(selector.is_unauthenticated()),
            other => panic!("expected Proceed, got {other:?}"),
        }
    }

    #[test]
    fn a_routes_own_scheme_survives_when_the_path_has_no_opinion() {
        let filter = PathFilter::default();
        let paths = AuthPathPolicy::default();
        let mut route = Route::new("api", ShouldHandle::path("/"));
        route.auth = Some(AuthSelector::required("mtls"));
        let router = routes(vec![route]);
        let p = policy(&filter, &paths, &router, &[]);

        match decide(&p, &head("/x")) {
            Decision::Proceed { selector, .. } => {
                assert_eq!(selector.methods, vec!["mtls".to_string()]);
                assert!(selector.required);
            }
            other => panic!("expected Proceed, got {other:?}"),
        }
    }

    #[test]
    fn the_refusal_stage_is_reported_so_a_log_names_the_reason() {
        // Pre-routing and scoped refusals look identical to a client; they are
        // very different to whoever is deciding whether a rule did what they
        // intended.
        let filter = PathFilter::new(&[], &["/a", "r:/b"], 404);
        let paths = AuthPathPolicy::default();
        let router = routes(vec![Route::new("r", ShouldHandle::path("/"))]);
        let p = policy(&filter, &paths, &router, &[]);

        assert!(matches!(
            decide(&p, &head("/a")),
            Decision::Refused { stage: Stage::PathFilterPreRouting, .. }
        ));
        assert!(matches!(
            decide(&p, &head("/b")),
            Decision::Refused { stage: Stage::PathFilterScoped, .. }
        ));
    }

    #[test]
    fn the_configured_refusal_status_is_used() {
        let filter = PathFilter::new(&[], &["/x"], 403);
        let paths = AuthPathPolicy::default();
        let router = routes(vec![]);
        let p = policy(&filter, &paths, &router, &[]);

        assert_eq!(
            decide(&p, &head("/x")),
            Decision::Refused { status: 403, stage: Stage::PathFilterPreRouting }
        );
    }
}
