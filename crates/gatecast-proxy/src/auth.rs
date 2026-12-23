//! Authenticating a request: extract, fetch keys, verify.
//!
//! Joins the three pieces that already existed separately — token extraction
//! (`gatecast_core::token`), the key supply (`crate::jwks`) and verification
//! (`gatecast_core::oidc`) — into the step that lets a route requiring a credential
//! finally be SERVED rather than refused with 501.
//!
//! ## ⚠ Three outcomes, not two
//!
//! "The credential failed" and "we could not check the credential" are
//! different facts and must produce different responses:
//!
//! - **401** — a credential was absent or did not verify. The caller's problem.
//! - **503** — the key supply is unavailable, so nothing could be checked. OUR
//!   problem. Answering 401 here would tell a caller their valid token is
//!   invalid, and would hide an outage inside what looks like a wave of failed
//!   logins. Answering 200 would be the bypass this port exists to avoid.
//! - **501** — the route asks for a method this pipeline cannot perform.
//!
//! ## ⚠ The response must not explain itself
//!
//! `gatecast_core::oidc::Rejection` distinguishes expired from wrong-issuer from
//! bad-signature because an OPERATOR needs that. A caller must not get it: a
//! verifier that says which check failed is an oracle for tuning a forgery one
//! field at a time. Every rejection returns the same body; the reason goes to
//! the log.

use std::sync::Arc;

use gatecast_core::auth::AuthSelector;
use gatecast_core::oidc::{self, OidcPolicy};
use gatecast_core::rejection_log::{Refusal, Reason};
use gatecast_core::token::{self, TokenOptions, TokenRequest, TokenSource};

use crate::jwks::{JwksCache, JwksError};

/// The one method this pipeline can perform.
pub const OIDC_METHOD: &str = "oidc";

/// ⚠ Stripped from every inbound request, and set only for a verified caller.
///
/// The backend trusts it, so a client that could send its own would be choosing
/// its identity. Removing it unconditionally — including on routes that do no
/// authentication at all — is the only version of this that cannot be got wrong
/// by adding a route later.
/// The header carrying the verified principal to a backend.
///
/// ⚠ No `X-` prefix: RFC 6648 deprecated that convention in 2012. Namespaced
/// rather than a bare `principal-id`, which would collide with whatever the
/// IETF registers later — silently, and remotely.
///
/// ⚠ MUST match `DEFAULT_PRINCIPAL_HEADER` in the TypeScript
/// `principal-header.ts`. A backend cannot tell which engine forwarded a
/// request, so two names means a backend that reads identity correctly on one
/// engine and sees nothing on the other.
pub const PRINCIPAL_HEADER: &str = "proxy-principal-id";

/// How to find and check a credential.
#[derive(Debug, Clone)]
pub struct OidcSettings {
    pub jwks_uri: String,
    pub policy: OidcPolicy,
    pub token_sources: Vec<TokenSource>,
    pub cookie_name: String,
    pub query_param: String,
    pub header_name: String,
    pub subprotocol_prefix: String,
}

impl OidcSettings {
    pub fn new(jwks_uri: impl Into<String>) -> Self {
        OidcSettings {
            jwks_uri: jwks_uri.into(),
            policy: OidcPolicy::default(),
            // ⚠ `query` is excluded by default: a token in a URL reaches access
            // logs, browser history and `Referer` headers. Matches
            // DEFAULT_TOKEN_SOURCES.
            token_sources: token::DEFAULT_TOKEN_SOURCES.to_vec(),
            cookie_name: token::DEFAULT_COOKIE_NAME.to_string(),
            query_param: token::DEFAULT_QUERY_PARAM.to_string(),
            header_name: token::DEFAULT_HEADER_NAME.to_string(),
            subprotocol_prefix: token::DEFAULT_SUBPROTOCOL_PREFIX.to_string(),
        }
    }
}

/// What authentication concluded.
/// TypeScript's `OidcConfig`, field for field — what the host application
/// (the host application) builds from ITS environment. This library reads none.
///
/// `leeway_secs` is the one Rust-only knob (clock-skew allowance).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OidcConfig {
    /// **Activates OIDC.** Absent: no OIDC, and a route requiring it is refused.
    pub jwks_uri: Option<String>,
    pub issuer: Option<String>,
    pub audience: Option<String>,
    pub user_claim: Option<String>,
    /// Where a credential may come from (`header`, `cookie`, `subprotocol`,
    /// `query`). Unknown names are dropped, never accepted.
    pub token_sources: Option<Vec<String>>,
    pub cookie_name: Option<String>,
    pub query_param: Option<String>,
    pub header_name: Option<String>,
    pub subprotocol_prefix: Option<String>,
    pub leeway_secs: Option<u64>,
}

impl OidcSettings {
    /// Validated settings from a typed configuration. `Ok(None)` is "no OIDC"
    /// (no `jwks_uri`); `Err` is a configuration that must stop the process —
    /// an `http://` JWKS (substitutable keys mean forged tokens verify), or
    /// token sources that name no usable transport.
    pub fn from_config(config: &OidcConfig) -> Result<Option<OidcSettings>, String> {
        let Some(jwks_uri) = config.jwks_uri.clone().filter(|u| !u.is_empty()) else {
            return Ok(None);
        };
        if !crate::jwks::is_trustworthy_uri(&jwks_uri) {
            return Err(format!(
                "the JWKS URI must be https (or loopback): {jwks_uri} — keys fetched over plain HTTP can be \
                 substituted by anyone on the path, and substituted keys mean forged tokens verify"
            ));
        }
        let mut settings = OidcSettings::new(jwks_uri);
        settings.policy.issuer = config.issuer.clone();
        settings.policy.audience = config.audience.clone();
        if let Some(claim) = &config.user_claim {
            settings.policy.user_claim = claim.clone();
        }
        if let Some(leeway) = config.leeway_secs {
            settings.policy.leeway_secs = leeway;
        }
        if let Some(names) = &config.token_sources {
            let refs: Vec<&str> = names.iter().map(String::as_str).collect();
            // ⚠ Unknown names are DROPPED, never accepted: a typo must not
            // silently widen what is trusted.
            let parsed = token::parse_token_sources(&refs);
            if parsed.is_empty() {
                return Err("the token sources name no usable transport, so no credential could ever be found".into());
            }
            settings.token_sources = parsed;
        }
        if let Some(name) = &config.cookie_name {
            settings.cookie_name = name.clone();
        }
        if let Some(name) = &config.query_param {
            settings.query_param = name.clone();
        }
        if let Some(name) = &config.header_name {
            settings.header_name = name.clone();
        }
        if let Some(prefix) = &config.subprotocol_prefix {
            settings.subprotocol_prefix = prefix.clone();
        }
        Ok(Some(settings))
    }
}

/// The `mtls` method — TypeScript's `MtlsConfig`.
#[derive(Debug, Clone, Default)]
pub struct MtlsSettings {
    /// Header carrying a certificate forwarded by a TLS-terminating hop (an
    /// ALB's `x-amzn-mtls-clientcert`). ⚠ Honoured ONLY on a trusted surface;
    /// unset (the default) reads no header at all.
    pub header: Option<String>,
    /// Allowed subjects / issuers and which field is the principal.
    pub accept: gatecast_core::mtls::MtlsConfig,
}

impl MtlsSettings {
    pub const DEFAULT: MtlsSettings = MtlsSettings {
        header: None,
        accept: gatecast_core::mtls::MtlsConfig {
            principal_from: gatecast_core::mtls::PrincipalFrom::Cn,
            allowed_subjects: Vec::new(),
            allowed_issuers: Vec::new(),
        },
    };
}

/// The method that reads a client certificate.
pub const MTLS_METHOD: &str = "mtls";

/// TypeScript's `InternalAuthConfig` header names (its `cidrs` is
/// `ProxyConfig.internal_cidrs` here, which provenance for publish shares).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InternalAuthConfig {
    /// Header naming the user an internal caller acts for. Default `x-internal-principal`.
    pub principal_header: Option<String>,
    /// Header carrying JSON claims. Default `x-internal-claims`.
    pub claims_header: Option<String>,
}

impl InternalAuthConfig {
    pub const DEFAULT: InternalAuthConfig = InternalAuthConfig { principal_header: None, claims_header: None };

    fn principal(&self) -> &str {
        self.principal_header.as_deref().filter(|h| !h.is_empty()).unwrap_or(gatecast_core::net::DEFAULT_INTERNAL_PRINCIPAL_HEADER)
    }

    fn claims(&self) -> &str {
        self.claims_header.as_deref().filter(|h| !h.is_empty()).unwrap_or(gatecast_core::net::DEFAULT_INTERNAL_CLAIMS_HEADER)
    }
}

/// What is worth saying about a configuration that starts but is weaker than
/// it looks — the token sources in use, an unchecked issuer, no audience.
pub fn oidc_warnings(settings: &OidcSettings) -> Vec<String> {
    let mut out = vec![format!(
        "token sources: {}",
        settings
            .token_sources
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    )];
    if let Err(why) = oidc::assert_issuer_configured(&settings.policy) {
        out.push(format!("WARNING: {why}"));
    }
    if settings.policy.audience.is_none() {
        out.push(
            "WARNING: no audience configured — a token minted for a different service by the same issuer will be accepted here"
                .into(),
        );
    }
    out
}

/// Why a credential was refused: the reason code the rejection line names
/// (`gatecast_core::rejection_log`) and a sentence for an operator. Both are
/// for the LOG, never the response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub refusal: Refusal,
    pub detail: String,
}

impl Refused {
    pub fn new(reason: Reason, detail: impl Into<String>) -> Self {
        Refused { refusal: Refusal::new(reason), detail: detail.into() }
    }

    pub fn reason(&self) -> Reason {
        self.refusal.reason
    }

    pub fn contains(&self, text: &str) -> bool {
        self.detail.contains(text)
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.refusal.reason, self.detail)
    }
}

#[derive(Debug)]
pub enum Outcome {
    Authenticated(Box<crate::module::Principal>),
    /// No credential, or one that did not verify. 401.
    ///
    /// For the LOG, never the response.
    Rejected(Refused),
    /// Nothing could be checked. 503.
    Unavailable(String),
    /// A method this pipeline does not implement. 501.
    Unsupported(String),
}

impl Outcome {
    /// Why a refused request was refused, as the rejection line names it:
    /// the method's own reason, `auth_unavailable` when nothing could be
    /// checked, `credential_rejected` for a method this pipeline cannot run.
    pub fn refusal(&self) -> Refusal {
        match self {
            Outcome::Rejected(why) => why.refusal,
            Outcome::Unavailable(_) => Refusal::new(Reason::AuthUnavailable),
            Outcome::Authenticated(_) | Outcome::Unsupported(_) => Refusal::new(Reason::CredentialRejected),
        }
    }
}

/// The provenance method — TypeScript's `internal` plugin.
pub const INTERNAL_METHOD: &str = "internal";

/// The `signed` method: short-lived EdDSA tokens minted by the application —
/// TypeScript's `signed` plugin. See `gatecast_core::oidc::verify_signed`.
pub const SIGNED_METHOD: &str = "signed";

/// The `signed` method's keys (an Ed25519 JWKS, public keys only) and rules.
#[derive(Debug, Clone)]
pub struct SignedSettings {
    pub jwks_json: String,
    pub policy: gatecast_core::oidc::SignedPolicy,
    /// Also read the token from this cookie (a session handoff's), beside
    /// `Authorization: Signed …`.
    pub cookie_name: Option<String>,
}

/// Where a request arrived — TypeScript's `ConnectionMetadata`, the part the
/// `internal` method decides on.
#[derive(Debug, Clone, Copy)]
pub struct Connection<'a> {
    /// The surface (listener) name, recorded in an internal principal's claims.
    pub surface: &'a str,
    /// The listener is declared unreachable from the public internet.
    pub trusted: bool,
    /// The socket's peer address — never a header.
    pub remote_address: Option<&'a str>,
    /// Peer ranges treated as internal.
    pub internal_cidrs: &'a [String],
    /// Which headers an internal caller names a user and claims in.
    pub internal: &'a InternalAuthConfig,
    /// The `mtls` method's settings.
    pub mtls: &'a MtlsSettings,
    /// The `signed` method, when configured.
    pub signed: Option<&'a SignedSettings>,
}

impl Connection<'static> {
    /// No request behind it (a credential refresh): untrusted, no peer, so the
    /// `internal` method never matches — TypeScript's `LIFECYCLE_CONNECTION`.
    pub const LIFECYCLE: Connection<'static> = Connection {
        surface: "main",
        trusted: false,
        remote_address: None,
        internal_cidrs: &[],
        internal: &InternalAuthConfig::DEFAULT,
        mtls: &MtlsSettings::DEFAULT,
        signed: None,
    };
}

/// Authenticate one request that has no connection to speak of.
pub async fn authenticate(
    selector: &AuthSelector,
    settings: Option<&OidcSettings>,
    jwks: &JwksCache,
    url: &str,
    headers: &[(String, String)],
    now: u64,
) -> Outcome {
    authenticate_at(
        selector,
        &Connection::LIFECYCLE,
        settings,
        jwks,
        url,
        headers,
        now,
    )
    .await
}

/// Authenticate one request: the selector's methods IN ORDER, the first
/// principal wins — TypeScript's registry loop. A method that cannot decide
/// does not block the next; when none produced a principal the strongest
/// failure is returned (unavailable over rejected), and the CALLER applies
/// `required`.
pub async fn authenticate_at(
    selector: &AuthSelector,
    connection: &Connection<'_>,
    settings: Option<&OidcSettings>,
    jwks: &JwksCache,
    url: &str,
    headers: &[(String, String)],
    now: u64,
) -> Outcome {
    // ⚠ A route asking for `mtls` must not be satisfied by checking a JWT.
    // Serving it with a different scheme than it asked for is a silent
    // downgrade — the route's author believes one thing is being verified while
    // another is.
    if let Some(other) = selector
        .methods
        .iter()
        .find(|m| ![OIDC_METHOD, INTERNAL_METHOD, MTLS_METHOD, SIGNED_METHOD].contains(&m.as_str()))
    {
        return Outcome::Unsupported(format!(
            "auth method {other:?} needs the JavaScript pipeline"
        ));
    }

    let header = |name: &str| {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    };
    let mut failure: Option<Outcome> = None;
    for method in &selector.methods {
        let outcome = if method == INTERNAL_METHOD {
            match gatecast_core::net::internal_principal(
                connection.surface,
                connection.trusted,
                connection.remote_address,
                connection.internal_cidrs,
                header(connection.internal.principal()),
                header(connection.internal.claims()),
            ) {
                Some(found) => {
                    if found.ignored_claims {
                        gatecast_core::dp_warn!("gatecast-proxy [internal]: ignoring a claims header that is not a JSON object");
                    }
                    return Outcome::Authenticated(Box::new(crate::module::Principal {
                        id: found.id,
                        claims: found.claims,
                        token: None,
                        internal: true,
                    }));
                }
                None => Outcome::Rejected(Refused::new(Reason::NotInternal, "no internal provenance")),
            }
        } else if method == MTLS_METHOD {
            authenticate_mtls(connection, header)
        } else if method == SIGNED_METHOD {
            authenticate_signed(connection, header("authorization"), header("cookie"), now)
        } else {
            authenticate_oidc(settings, jwks, url, headers, now).await
        };
        if matches!(outcome, Outcome::Rejected(_)) {
            gatecast_core::dp_debug!("[auth] {method} did not authenticate {url}");
        }
        // The strongest failure wins (unavailable over rejected); between two
        // rejections, `rejection_log::prefer` picks the one the line names.
        failure = Some(match (failure, outcome) {
            (_, Outcome::Authenticated(principal)) => return Outcome::Authenticated(principal),
            (Some(Outcome::Rejected(current)), Outcome::Rejected(next)) => {
                let refusal = gatecast_core::rejection_log::prefer(Some(current.refusal), next.refusal);
                Outcome::Rejected(if refusal == current.refusal { current } else { next })
            }
            (Some(current @ (Outcome::Unavailable(_) | Outcome::Unsupported(_))), Outcome::Rejected(_)) => current,
            (_, next) => next,
        });
    }
    // Nothing produced a principal: an optional selector admits anonymously
    // (the caller applies `required`).
    if !selector.required {
        gatecast_core::dp_debug!("[auth] no principal for {url}; admitted (auth not required)");
    }
    failure.unwrap_or_else(|| Outcome::Rejected(Refused::new(Reason::CredentialRejected, "no method authenticated")))
}

/// TypeScript's `mtls` plugin: the socket's VERIFIED certificate first; else,
/// when a header is configured, a forwarded one — on a trusted surface only.
fn authenticate_mtls<'h>(connection: &Connection<'_>, header: impl Fn(&str) -> Option<&'h str>) -> Outcome {
    use gatecast_core::json::Value;
    let mut identity = crate::tls::peer_cert().map(|c| (*c).clone());
    if identity.is_none() {
        if let Some(name) = connection.mtls.header.as_deref() {
            if !connection.trusted {
                gatecast_core::dp_warn!(
                    "gatecast-proxy [mtls]: ignoring {name} on untrusted surface \"{}\" — a forwarded client certificate is only trustworthy when the client cannot set the header itself",
                    connection.surface
                );
                return Outcome::Rejected(Refused::new(Reason::CertificateUntrusted, "forwarded certificate on an untrusted surface"));
            }
            identity = header(name).and_then(crate::mtls::identity_from_header);
        }
    }
    let Some(identity) = identity else { return Outcome::Rejected(Refused::new(Reason::CertificateMissing, "no client certificate")) };
    match gatecast_core::mtls::accept(&identity, &connection.mtls.accept, connection.trusted) {
        Err(why) => {
            gatecast_core::dp_error!("gatecast-proxy [mtls]: {why:?}");
            Outcome::Rejected(Refused::new(Reason::CertificateDenied, format!("{why:?}")))
        }
        Ok(p) => {
            // TypeScript's claims; an absent field is absent, as JSON.stringify drops undefined.
            let mut claims = gatecast_core::json::Map::new();
            let mut put = |k: &str, v: Option<String>| {
                if let Some(v) = v {
                    claims.insert(k.to_string(), Value::String(v));
                }
            };
            put("cn", p.cn);
            put("issuer", p.issuer);
            put("fingerprint", Some(p.fingerprint));
            put("subjectAltName", p.subject_alt_name);
            put("certificateSource", Some(p.certificate_source.as_str().to_string()));
            Outcome::Authenticated(Box::new(crate::module::Principal {
                id: p.id,
                claims: Value::Object(claims).to_string(),
                token: None,
                internal: false,
            }))
        }
    }
}

/// `Authorization: Signed <token>` — or the configured cookie (a session
/// handoff's) — against the configured keys and rules.
fn authenticate_signed(connection: &Connection<'_>, authorization: Option<&str>, cookie: Option<&str>, now: u64) -> Outcome {
    let Some(settings) = connection.signed else {
        return Outcome::Unsupported("signed is required but no keys are configured".into());
    };
    let from_cookie = settings
        .cookie_name
        .as_deref()
        .and_then(|name| cookie.and_then(|c| gatecast_core::session::cookie_value(c, name)));
    let token = authorization
        .and_then(|h| h.get(..7).filter(|s| s.eq_ignore_ascii_case("signed ")).map(|_| h[7..].trim().to_string()))
        .or(from_cookie);
    let Some(token) = token.filter(|t| !t.is_empty()) else {
        return Outcome::Rejected(Refused::new(Reason::TokenMissing, "no credential presented"));
    };
    match oidc::verify_signed_any(&token, &settings.jwks_json, &settings.policy, now) {
        Ok(principal) => Outcome::Authenticated(Box::new(crate::module::Principal {
            id: principal.id,
            claims: principal.claims,
            token: None,
            internal: false,
        })),
        Err(rejection) => Outcome::Rejected(refused(&rejection, &token, now)),
    }
}

async fn authenticate_oidc(
    settings: Option<&OidcSettings>,
    jwks: &JwksCache,
    url: &str,
    headers: &[(String, String)],
    now: u64,
) -> Outcome {
    let Some(settings) = settings else {
        // Configured to require authentication with nothing to authenticate
        // against. Refusing beats guessing.
        return Outcome::Unsupported("oidc is required but no JWKS is configured".into());
    };

    let request = TokenRequest { url, headers };
    let options = TokenOptions {
        allow: &settings.token_sources,
        cookie_name: &settings.cookie_name,
        query_param: &settings.query_param,
        header_name: &settings.header_name,
        subprotocol_prefix: &settings.subprotocol_prefix,
    };
    let Some(extracted) = token::extract_token(&request, &options) else {
        return Outcome::Rejected(Refused::new(Reason::TokenMissing, "no credential presented"));
    };

    // Unverified, and used ONLY to pick a candidate key — the signature check
    // below binds the token to whatever it selects.
    let kid = oidc::unverified_kid(&extracted.token);

    let keys = match jwks.keys_for(&settings.jwks_uri, kid.as_deref(), now).await {
        Ok(keys) => keys,
        // ⚠ 503, not 401. Nothing was checked, so nothing failed.
        Err(err @ (JwksError::InsecureUri(_) | JwksError::Unreachable(_))) => {
            return Outcome::Unavailable(err.to_string())
        }
        Err(err) => return Outcome::Unavailable(err.to_string()),
    };

    match oidc::verify(&extracted.token, &keys, &settings.policy, now) {
        Ok(principal) => Outcome::Authenticated(Box::new(crate::module::Principal {
            id: principal.id,
            claims: principal.claims,
            token: principal.token,
            internal: false,
        })),
        Err(rejection) => Outcome::Rejected(refused(&rejection, &extracted.token, now)),
    }
}

/// A verifier's refusal as the rejection line names it; for an expired token,
/// how long ago it expired.
fn refused(rejection: &oidc::Rejection, token: &str, now: u64) -> Refused {
    let reason = rejection.reason();
    let expired_seconds_ago = (reason == Reason::TokenExpired).then(|| oidc::seconds_since_exp(token, now)).flatten();
    Refused { refusal: Refusal { reason, expired_seconds_ago }, detail: rejection.to_string() }
}

/// Seconds since the Unix epoch.
///
/// Clamped at zero rather than panicking: a host whose clock is before 1970 has
/// problems this function cannot fix, and taking the process down for it would
/// turn a clock fault into an outage.
pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Shared state the request path needs.
pub struct AuthContext {
    pub settings: Option<OidcSettings>,
    pub jwks: Arc<JwksCache>,
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;
    use gatecast_core::jwks::CachePolicy;

    fn cache() -> JwksCache {
        JwksCache::new(CachePolicy::default())
    }

    fn headers(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn an_MTLS_route_is_not_satisfied_by_a_bearer_token() {
        let outcome = authenticate(
            &AuthSelector::required("mtls"),
            Some(&OidcSettings::new("https://idp.example.com/jwks")),
            &cache(),
            "/v1/thing",
            &headers(&[("authorization", "Bearer x")]),
            1_700_000_000,
        )
        .await;
        assert!(matches!(outcome, Outcome::Rejected(_)), "got {outcome:?}");
    }

    #[tokio::test]
    async fn a_method_this_pipeline_cannot_perform_is_REFUSED_not_substituted() {
        // ⚠ A route asking for a method this pipeline lacks must not be
        // satisfied by checking a JWT instead.
        let outcome = authenticate(
            &AuthSelector::required("saml"),
            Some(&OidcSettings::new("https://idp.example.com/jwks")),
            &cache(),
            "/v1/thing",
            &headers(&[("authorization", "Bearer x")]),
            1_700_000_000,
        )
        .await;
        assert!(
            matches!(outcome, Outcome::Unsupported(_)),
            "got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn requiring_oidc_with_NO_JWKS_configured_is_refused() {
        let outcome = authenticate(
            &AuthSelector::required("oidc"),
            None,
            &cache(),
            "/v1/thing",
            &headers(&[("authorization", "Bearer x")]),
            1_700_000_000,
        )
        .await;
        assert!(
            matches!(outcome, Outcome::Unsupported(_)),
            "got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn NO_credential_is_rejected_without_touching_the_key_supply() {
        // The JWKS URI is unroutable; reaching it would mean a fetch happened
        // before the cheap check.
        let outcome = authenticate(
            &AuthSelector::required("oidc"),
            Some(&OidcSettings::new("https://idp.invalid./jwks")),
            &cache(),
            "/v1/thing",
            &headers(&[]),
            1_700_000_000,
        )
        .await;
        match outcome {
            Outcome::Rejected(why) => assert!(why.contains("no credential"), "{why}"),
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_UNREACHABLE_key_supply_is_UNAVAILABLE_not_rejected() {
        // ⚠ 503, not 401. Answering "your credential is bad" when nothing was
        // checked tells a caller their valid token is invalid, and buries an
        // outage inside what looks like a wave of failed logins.
        let outcome = authenticate(
            &AuthSelector::required("oidc"),
            Some(&OidcSettings::new("https://idp.invalid./jwks")),
            &cache(),
            "/v1/thing",
            &headers(&[("authorization", "Bearer abc.def.ghi")]),
            1_700_000_000,
        )
        .await;
        assert!(
            matches!(outcome, Outcome::Unavailable(_)),
            "got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn an_INSECURE_jwks_uri_is_UNAVAILABLE_rather_than_silently_trusted() {
        let outcome = authenticate(
            &AuthSelector::required("oidc"),
            Some(&OidcSettings::new("http://idp.example.com/jwks")),
            &cache(),
            "/v1/thing",
            &headers(&[("authorization", "Bearer abc.def.ghi")]),
            1_700_000_000,
        )
        .await;
        match outcome {
            Outcome::Unavailable(why) => assert!(why.contains("untrusted transport"), "{why}"),
            other => panic!("expected unavailable, got {other:?}"),
        }
    }

    #[test]
    fn the_DEFAULT_token_sources_exclude_the_query_string() {
        // ⚠ A token in a URL reaches access logs, browser history and Referer
        // headers. Asserting the default itself.
        let settings = OidcSettings::new("https://idp.example.com/jwks");
        assert!(!settings.token_sources.contains(&TokenSource::Query));
        assert!(!settings.token_sources.is_empty());
    }
}
