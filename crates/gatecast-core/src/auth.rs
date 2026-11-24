//! Authentication decisions — selector resolution, the memo key, and provenance.
//!
//! This module holds the parts of the auth layer that are pure logic, which is
//! also where its security bugs have actually lived. Credential *verification*
//! (fetching JWKS, checking a signature, reading a client certificate off a TLS
//! socket) is deliberately not here: those need I/O and a TLS stack, and mixing
//! them in would make the decisions untestable without a network.
//!
//! Two invariants from the port notes are implemented here, and both are the
//! kind that fail silently:
//!
//! **5. The memo key must carry `authConfig`, surface, trust and kind.** Keying
//! on the scheme alone is an authentication bypass — see [`AuthKey`].
//!
//! **6. Speculative authentication must not record a principal.** Expressed in
//! the type system rather than by convention: [`Speculative`] has no way to
//! reach a principal, so a losing candidate's identity cannot leak into the
//! request. See [`AuthOutcome::into_principal`].

use std::fmt::Write as _;

/// How a route or surface wants callers authenticated.
///
/// The two questions are separate on purpose. `auth: 'oidc'` used to mean both
/// *use oidc* and *reject anyone oidc cannot identify*, which made two useful
/// things inexpressible: several ways to prove identity on one route, and
/// wanting an identity without demanding one.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthSelector {
    /// Tried in order; the first success wins. Empty means unauthenticated
    /// whatever `required` says, since nothing to try means nothing can succeed.
    pub methods: Vec<String>,
    /// Defaults to **true** for a non-empty method list: forgetting the flag
    /// must not quietly open a route.
    pub required: bool,
}

impl AuthSelector {
    /// One method, required — the `auth: 'oidc'` spelling.
    pub fn required(method: &str) -> Self {
        AuthSelector { methods: vec![method.to_string()], required: true }
    }

    /// Verify if offered, admit either way — `{ methods, required: false }`.
    pub fn optional(methods: &[&str]) -> Self {
        AuthSelector {
            methods: methods.iter().map(|m| m.to_string()).collect(),
            required: false,
        }
    }

    /// `auth: false` — no authentication at all.
    pub fn none() -> Self {
        AuthSelector { methods: Vec::new(), required: false }
    }

    /// A route's or surface's `auth` as configuration writes it — TypeScript's
    /// `normaliseAuth` forms: `"oidc"` (that method, required), `["mtls",
    /// "oidc"]` (each in order, required), `false` (none), or `{ "methods": […],
    /// "required": false }` (`required` defaults to true). Absent or `null` is
    /// `Ok(None)`: the caller's default applies. Anything else is an error, never
    /// a silent "unauthenticated".
    pub fn from_json(value: Option<&crate::json::Value>) -> Result<Option<Self>, String> {
        use crate::json::Value;
        let list = |items: &[Value]| -> Result<Vec<String>, String> {
            items
                .iter()
                .map(|v| match v {
                    Value::String(s) if !s.is_empty() => Ok(s.clone()),
                    _ => Err("auth methods must be non-empty strings".to_string()),
                })
                .collect()
        };
        match value {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Bool(false)) => Ok(Some(AuthSelector::none())),
            Some(Value::String(s)) if !s.is_empty() => Ok(Some(AuthSelector::required(s))),
            Some(Value::Array(items)) => Ok(Some(AuthSelector { methods: list(items)?, required: true })),
            Some(Value::Object(spec)) => {
                let methods = match spec.get("methods") {
                    Some(Value::Array(items)) => list(items)?,
                    _ => return Err("auth { methods } must be an array of method names".to_string()),
                };
                let required = match spec.get("required") {
                    None => true,
                    Some(Value::Bool(b)) => *b,
                    Some(_) => return Err("auth { required } must be a boolean".to_string()),
                };
                Ok(Some(AuthSelector { methods, required }))
            }
            Some(_) => Err("auth must be a method name, a list of names, false, or { methods, required }".to_string()),
        }
    }

    /// For logs: `oidc`, `mtls|oidc`, `oidc?` (optional), `NONE`.
    pub fn describe(&self) -> String {
        if self.methods.is_empty() {
            return "NONE".to_string();
        }
        format!("{}{}", self.methods.join("|"), if self.required { "" } else { "?" })
    }

    /// Nothing to try, so nothing can succeed.
    pub fn is_unauthenticated(&self) -> bool {
        self.methods.is_empty()
    }
}

/// What kind of request is being authenticated. Provenance plugins care.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestKind {
    Http,
    WebSocket,
    Sse,
    Publish,
}

impl RequestKind {
    fn as_str(self) -> &'static str {
        match self {
            RequestKind::Http => "http",
            RequestKind::WebSocket => "ws",
            RequestKind::Sse => "sse",
            RequestKind::Publish => "publish",
        }
    }
}

/// Where a request arrived and what that says about it.
#[derive(Debug, Clone)]
pub struct ConnectionMetadata {
    pub surface: String,
    /// The surface is declared unreachable from the public internet.
    pub trusted: bool,
    pub kind: RequestKind,
    pub remote_address: Option<String>,
}

/// The identity of an authentication question, used to answer it once.
///
/// ⚠ **Every field here is load-bearing.** Keying on the scheme alone is an
/// authentication bypass, in two distinct ways:
///
///   * two routes may both name `oidc` and demand **different audiences**, so
///     sharing a result between them accepts a token the second route was
///     configured to reject — hence `config_fingerprint`;
///   * provenance plugins authenticate *on* surface and trust. The `internal`
///     plugin admits a caller **because** the surface is trusted, so a result
///     computed for an untrusted surface must never be reused for a trusted one.
///
/// Everything else about a request — peer address, TLS state, headers — is fixed
/// for its lifetime and so cannot differ between two lookups on the same request.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AuthKey(String);

impl AuthKey {
    pub fn new(
        selector: &AuthSelector,
        config_fingerprint: Option<&str>,
        connection: &ConnectionMetadata,
    ) -> Self {
        let mut key = String::new();
        // Length-prefixed rather than delimited: a method literally named
        // `a|b` must not collide with the two methods `a` and `b`.
        let _ = write!(key, "m{}", selector.methods.len());
        for method in &selector.methods {
            let _ = write!(key, ":{}:{}", method.len(), method);
        }
        let _ = write!(key, "|r{}", selector.required);
        match config_fingerprint {
            Some(f) => {
                let _ = write!(key, "|c{}:{}", f.len(), f);
            }
            None => key.push_str("|c-"),
        }
        let _ = write!(
            key,
            "|s{}:{}|t{}|k{}",
            connection.surface.len(),
            connection.surface,
            connection.trusted,
            connection.kind.as_str()
        );
        AuthKey(key)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// An authenticated caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub id: String,
    /// Marks a caller trusted by provenance rather than credential. The flag
    /// connectionless publish gates on.
    pub internal: bool,
}

/// The result of asking a selector about a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthOutcome {
    /// A method produced an identity.
    Authenticated(Principal),
    /// Nothing produced one, and none was required.
    PassThrough,
    /// Nothing produced one and one was required.
    Denied,
}

impl AuthOutcome {
    pub fn is_allowed(&self) -> bool {
        !matches!(self, AuthOutcome::Denied)
    }

    /// Take the principal, consuming the outcome.
    ///
    /// Consuming is the point: the caller that records a principal on the
    /// request must be the one holding the winning outcome, which makes
    /// invariant 6 a compile-time property rather than a review note.
    pub fn into_principal(self) -> Option<Principal> {
        match self {
            AuthOutcome::Authenticated(p) => Some(p),
            _ => None,
        }
    }
}

/// A speculative authentication, performed while ROUTING.
///
/// The router authenticates candidates to evaluate `matchPrincipal`, and a
/// candidate that loses must leave no trace: its identity belongs to a route
/// that is not handling this request. Invariant 6.
///
/// This wrapper exposes only the question the router is allowed to ask — "did
/// this succeed?" — and no way to reach the principal. The winning route's gate
/// authenticates again (from the memo, so at no extra cost) and *that* outcome
/// is the one that can be consumed.
#[derive(Debug, Clone)]
pub struct Speculative(AuthOutcome);

impl Speculative {
    pub fn new(outcome: AuthOutcome) -> Self {
        Speculative(outcome)
    }

    /// All a routing condition may know.
    pub fn matched(&self) -> bool {
        matches!(self.0, AuthOutcome::Authenticated(_))
    }

    /// Whether this candidate is admissible at all.
    pub fn allowed(&self) -> bool {
        self.0.is_allowed()
    }
}

/// Apply a path policy verdict to a route's selector.
///
/// ⚠ `Require` **keeps the route's methods and forces only the requirement.**
/// A path rule overrides *whether* an identity is demanded, not *how* one is
/// proved: a surface configured `{ methods: ['mtls','oidc'], required: false }`
/// must still accept either method on a required path. Replacing the selector
/// outright would narrow it to the server default and reject the very client
/// certificate the surface exists to accept.
///
/// Forcing `required` is the other half. Without it an optional selector passes
/// through `AUTH_PATHS` untouched and the path admits anonymous callers **while
/// appearing in the policy summary to be protected** — which is exactly the bug
/// this had in TypeScript until 2026-09-12.
pub fn apply_path_verdict(
    selector: &AuthSelector,
    verdict: crate::paths::AuthVerdict,
    default_method: Option<&str>,
) -> AuthSelector {
    use crate::paths::AuthVerdict;
    match verdict {
        AuthVerdict::None => selector.clone(),
        AuthVerdict::Public => AuthSelector::none(),
        AuthVerdict::Require => {
            if !selector.methods.is_empty() {
                AuthSelector { methods: selector.methods.clone(), required: true }
            } else {
                match default_method {
                    Some(m) => AuthSelector::required(m),
                    // UNREACHABLE by configuration: `assert_auth_paths_resolvable`
                    // refuses to start a server whose `require` rules have no
                    // scheme to satisfy them, exactly as TypeScript does.
                    //
                    // The runtime answer here therefore only matters for PARITY,
                    // and parity is what decides it: TypeScript resolves the
                    // absent default to an unauthenticated selector, so a path
                    // reachable in one pipeline must not be refused in the other.
                    // Diverging "to be safe" would mean the two pipelines
                    // disagreed about who may reach a path, which is worse than
                    // either answer on its own.
                    None => AuthSelector::none(),
                }
            }
        }
    }
}

/// Refuse to start when `require` rules name paths nothing can authenticate.
///
/// The alternatives are both bad: allowing the traffic silently ignores an
/// explicit instruction to protect it, and denying it turns a typo into a
/// production-wide outage. A startup failure is neither, and it is visible the
/// moment it happens.
///
/// This is what makes the unreachable branch in [`apply_path_verdict`] actually
/// unreachable.
pub fn assert_auth_paths_resolvable(
    require_rules: &[&str],
    default_method: Option<&str>,
    discovered: &[&str],
) -> Result<(), String> {
    if require_rules.is_empty() || default_method.is_some() {
        return Ok(());
    }
    if discovered.is_empty() {
        return Err(format!(
            "auth paths require authentication on [{}] but no auth plugins were \
             discovered. Add an auth plugin, or clear the rules.",
            require_rules.join(", ")
        ));
    }
    Err(format!(
        "auth paths require authentication on [{}] but no server-wide auth scheme is \
         set, so a matching route that names none has nothing to authenticate with. \
         Set a default (available: {}), or clear the rules.",
        require_rules.join(", "),
        discovered.join(", ")
    ))
}

/// Decide the outcome once every method has been tried.
///
/// `produced` is the first principal any method returned. A method that ERRORS
/// is not a denial: with several configured, an unreachable JWKS must not block
/// a client certificate that would have worked. The caller logs and moves on,
/// and only the absence of any principal reaches here.
pub fn conclude(selector: &AuthSelector, produced: Option<Principal>) -> AuthOutcome {
    match produced {
        Some(principal) => AuthOutcome::Authenticated(principal),
        None if selector.required && !selector.is_unauthenticated() => AuthOutcome::Denied,
        None => AuthOutcome::PassThrough,
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;
    use crate::paths::AuthVerdict;

    fn conn(surface: &str, trusted: bool, kind: RequestKind) -> ConnectionMetadata {
        ConnectionMetadata {
            surface: surface.to_string(),
            trusted,
            kind,
            remote_address: None,
        }
    }

    #[test]
    fn the_memo_key_separates_trusted_from_untrusted() {
        // The bypass this prevents: `internal` admits a caller BECAUSE the
        // surface is trusted. Reusing that answer on an untrusted surface would
        // authenticate the public internet as an internal service.
        let s = AuthSelector::required("internal");
        let untrusted = AuthKey::new(&s, None, &conn("main", false, RequestKind::Http));
        let trusted = AuthKey::new(&s, None, &conn("main", true, RequestKind::Http));
        assert_ne!(untrusted, trusted);
    }

    #[test]
    fn the_memo_key_separates_different_configs_for_one_scheme() {
        // Two routes both naming `oidc` with different audiences. Sharing would
        // accept a token the second was configured to reject.
        let s = AuthSelector::required("oidc");
        let a = AuthKey::new(&s, Some("aud=a"), &conn("main", false, RequestKind::Http));
        let b = AuthKey::new(&s, Some("aud=b"), &conn("main", false, RequestKind::Http));
        assert_ne!(a, b);
    }

    #[test]
    fn the_memo_key_separates_surface_and_kind() {
        let s = AuthSelector::required("internal");
        let base = AuthKey::new(&s, None, &conn("main", false, RequestKind::Http));
        assert_ne!(base, AuthKey::new(&s, None, &conn("internal", false, RequestKind::Http)));
        assert_ne!(base, AuthKey::new(&s, None, &conn("main", false, RequestKind::Publish)));
    }

    #[test]
    fn the_memo_key_is_unambiguous_across_method_boundaries() {
        // Length-prefixed, so a method named `a|b` cannot collide with `a`+`b`.
        let one = AuthSelector { methods: vec!["a|b".into()], required: true };
        let two = AuthSelector { methods: vec!["a".into(), "b".into()], required: true };
        let c = conn("main", false, RequestKind::Http);
        assert_ne!(AuthKey::new(&one, None, &c), AuthKey::new(&two, None, &c));
    }

    #[test]
    fn the_memo_key_is_stable_for_the_same_question() {
        let s = AuthSelector::required("oidc");
        let c = conn("main", true, RequestKind::Http);
        assert_eq!(AuthKey::new(&s, Some("x"), &c), AuthKey::new(&s, Some("x"), &c));
    }

    #[test]
    fn a_speculative_result_cannot_yield_a_principal() {
        // Invariant 6, enforced by the type: there is no accessor to call.
        let spec = Speculative::new(AuthOutcome::Authenticated(Principal {
            id: "alice".into(),
            internal: false,
        }));
        assert!(spec.matched());
        assert!(spec.allowed());
        // `into_principal` exists only on AuthOutcome, which Speculative owns
        // privately — a losing candidate's identity has no route into the request.
    }

    #[test]
    fn require_keeps_the_methods_and_forces_only_the_requirement() {
        // The regression: an optional selector used to pass through AUTH_PATHS
        // untouched, so the path admitted anonymous callers while the policy
        // summary showed it as protected.
        let optional = AuthSelector::optional(&["mtls", "oidc"]);
        let forced = apply_path_verdict(&optional, AuthVerdict::Require, Some("oidc"));
        assert!(forced.required);
        // …and still accepts EITHER method, rather than narrowing to the default.
        assert_eq!(forced.methods, vec!["mtls".to_string(), "oidc".to_string()]);
    }

    #[test]
    fn require_falls_back_to_the_default_when_a_route_names_none() {
        let none = AuthSelector::none();
        let forced = apply_path_verdict(&none, AuthVerdict::Require, Some("oidc"));
        assert_eq!(forced.methods, vec!["oidc".to_string()]);
        assert!(forced.required);
    }

    #[test]
    fn require_with_no_default_is_refused_at_STARTUP_not_at_runtime() {
        // Caught by this test during the port: the code claimed to deny while
        // `conclude` passed through, because an empty method list is
        // unauthenticated whatever `required` says. Both readings are defensible
        // in isolation; what settles it is that TypeScript passes through AND
        // refuses to start, so the Rust pipeline must do both too — otherwise
        // the two disagree about who may reach a path.
        let forced = apply_path_verdict(&AuthSelector::none(), AuthVerdict::Require, None);
        assert_eq!(conclude(&forced, None), AuthOutcome::PassThrough);

        // …and the configuration that would reach it never starts.
        assert!(assert_auth_paths_resolvable(&["/admin"], None, &[]).is_err());
        assert!(assert_auth_paths_resolvable(&["/admin"], None, &["oidc"]).is_err());
        assert!(assert_auth_paths_resolvable(&["/admin"], Some("oidc"), &["oidc"]).is_ok());
        // No `require` rules: nothing to satisfy, so nothing to refuse.
        assert!(assert_auth_paths_resolvable(&[], None, &[]).is_ok());
    }

    #[test]
    fn public_turns_authentication_off_entirely() {
        let required = AuthSelector::required("oidc");
        let public = apply_path_verdict(&required, AuthVerdict::Public, Some("oidc"));
        assert!(public.is_unauthenticated());
        assert_eq!(conclude(&public, None), AuthOutcome::PassThrough);
    }

    #[test]
    fn an_optional_selector_admits_an_anonymous_caller() {
        let optional = AuthSelector::optional(&["mtls"]);
        assert_eq!(conclude(&optional, None), AuthOutcome::PassThrough);
    }

    #[test]
    fn a_required_selector_denies_one() {
        let required = AuthSelector::required("oidc");
        assert_eq!(conclude(&required, None), AuthOutcome::Denied);
    }

    #[test]
    fn an_empty_method_list_is_unauthenticated_whatever_required_says() {
        // Nothing to try means nothing can succeed, so demanding it would deny
        // every request rather than protect anything.
        let contradictory = AuthSelector { methods: Vec::new(), required: true };
        assert!(contradictory.is_unauthenticated());
        assert_eq!(conclude(&contradictory, None), AuthOutcome::PassThrough);
    }

    fn parsed(json: &str) -> Result<Option<AuthSelector>, String> {
        AuthSelector::from_json(crate::json::parse(json).as_ref())
    }

    #[test]
    fn from_json_reads_every_form_typescript_accepts() {
        assert_eq!(parsed(r#""oidc""#), Ok(Some(AuthSelector::required("oidc"))));
        assert_eq!(
            parsed(r#"["mtls","oidc"]"#),
            Ok(Some(AuthSelector { methods: vec!["mtls".into(), "oidc".into()], required: true }))
        );
        assert_eq!(parsed("false"), Ok(Some(AuthSelector::none())));
        assert_eq!(
            parsed(r#"{"methods":["oidc"],"required":false}"#),
            Ok(Some(AuthSelector::optional(&["oidc"])))
        );
        assert_eq!(parsed("null"), Ok(None));
        assert_eq!(AuthSelector::from_json(None), Ok(None));
    }

    #[test]
    fn from_json_REQUIRED_defaults_to_true_forgetting_it_must_not_open_a_route() {
        assert_eq!(parsed(r#"{"methods":["oidc"]}"#), Ok(Some(AuthSelector::required("oidc"))));
    }

    #[test]
    fn from_json_REFUSES_what_it_cannot_read_never_unauthenticated() {
        for bad in [r#""""#, "true", "5", r#"[""]"#, r#"["oidc",5]"#, r#"{"required":false}"#,
                    r#"{"methods":"oidc"}"#, r#"{"methods":["oidc"],"required":"no"}"#] {
            assert!(parsed(bad).is_err(), "{bad} must be refused");
        }
    }

    #[test]
    fn describe_names_methods_and_marks_optional() {
        assert_eq!(AuthSelector::none().describe(), "NONE");
        assert_eq!(AuthSelector::required("oidc").describe(), "oidc");
        assert_eq!(AuthSelector::optional(&["mtls", "oidc"]).describe(), "mtls|oidc?");
    }
}
