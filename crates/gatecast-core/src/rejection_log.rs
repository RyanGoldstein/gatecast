//! One log line for every request the gateway refuses on its own account —
//! a credential that did not verify, an origin, path or address that is not
//! allowed, a limit — naming why with a short, stable reason code
//! (`docs/REJECTIONS.md`). ⇄ TypeScript `rejection-log.ts`; both are held to
//! `packages/gatecast/test/fixtures/rejection-log.json`.
//!
//! ⚠ What a line never carries: the credential (token, cookie,
//! `Authorization`), the query string, any claim value. The response a caller
//! gets does not change: one body for every refusal, so the reason is not an
//! oracle for tuning a forgery one field at a time.

use crate::json::Value;

/// Why a request was refused. `as_str` is the code in the line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reason {
    /// No credential where the method looks for one.
    TokenMissing,
    /// The token verified but its `exp` has passed.
    TokenExpired,
    /// `nbf` (or a `signed` token's `iat`) is in the future.
    TokenNotYetValid,
    /// Not a JWT: wrong segment count, not base64url JSON, no `alg`.
    TokenMalformed,
    /// The signature did not verify against the selected key.
    BadSignature,
    /// No key in the key set matches the token (`kid`), or more than one does.
    UnknownKey,
    /// The header's algorithm is not one the key (or the method) allows.
    AlgorithmNotAllowed,
    IssuerMismatch,
    AudienceMismatch,
    /// Verified, but the claim naming the principal (or a `signed` token's
    /// `exp`/`iat`) is absent or empty.
    ClaimMissing,
    /// A registered claim is present but unusable (jose's claim validation:
    /// a non-numeric `exp`, say). TypeScript only: the Rust verifier ignores
    /// what it cannot read.
    ClaimInvalid,
    /// A `signed` token's declared lifetime (`exp − iat`) exceeds the policy.
    LifetimeTooLong,
    /// `mtls`: no client certificate, on the socket or forwarded.
    CertificateMissing,
    /// `mtls`: a forwarded certificate header on a surface not declared trusted.
    CertificateUntrusted,
    /// `mtls`: a certificate whose subject or issuer is not allowed.
    CertificateDenied,
    /// `internal`: the caller has no internal provenance.
    NotInternal,
    /// A method refused without saying why (a custom TypeScript plugin).
    CredentialRejected,
    /// Authenticated, but the route's own `onAuthorize` said no (403).
    AuthorizeDenied,
    /// The credential could not be checked (key set unreachable): 503.
    AuthUnavailable,
    /// The `Origin` is not on the allowlist.
    OriginDenied,
    /// `ALLOW_PATHS` / `DENY_PATHS` (server-wide or route-scoped).
    PathDenied,
    /// A route's `allowMethods` does not list the request's method.
    MethodDenied,
    /// An IP list refused the client's address.
    IpDenied,
    /// A request or connection rate limit.
    RateLimited,
    /// A cap on open connections.
    ConnectionCap,
}

impl Reason {
    /// Every code, in the order `docs/REJECTIONS.md` lists them.
    pub const ALL: [Reason; 25] = [
        Reason::TokenMissing,
        Reason::TokenExpired,
        Reason::TokenNotYetValid,
        Reason::TokenMalformed,
        Reason::BadSignature,
        Reason::UnknownKey,
        Reason::AlgorithmNotAllowed,
        Reason::IssuerMismatch,
        Reason::AudienceMismatch,
        Reason::ClaimMissing,
        Reason::ClaimInvalid,
        Reason::LifetimeTooLong,
        Reason::CertificateMissing,
        Reason::CertificateUntrusted,
        Reason::CertificateDenied,
        Reason::NotInternal,
        Reason::CredentialRejected,
        Reason::AuthorizeDenied,
        Reason::AuthUnavailable,
        Reason::OriginDenied,
        Reason::PathDenied,
        Reason::MethodDenied,
        Reason::IpDenied,
        Reason::RateLimited,
        Reason::ConnectionCap,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Reason::TokenMissing => "token_missing",
            Reason::TokenExpired => "token_expired",
            Reason::TokenNotYetValid => "token_not_yet_valid",
            Reason::TokenMalformed => "token_malformed",
            Reason::BadSignature => "bad_signature",
            Reason::UnknownKey => "unknown_key",
            Reason::AlgorithmNotAllowed => "algorithm_not_allowed",
            Reason::IssuerMismatch => "issuer_mismatch",
            Reason::AudienceMismatch => "audience_mismatch",
            Reason::ClaimMissing => "claim_missing",
            Reason::ClaimInvalid => "claim_invalid",
            Reason::LifetimeTooLong => "lifetime_too_long",
            Reason::CertificateMissing => "certificate_missing",
            Reason::CertificateUntrusted => "certificate_untrusted",
            Reason::CertificateDenied => "certificate_denied",
            Reason::NotInternal => "not_internal",
            Reason::CredentialRejected => "credential_rejected",
            Reason::AuthorizeDenied => "authorize_denied",
            Reason::AuthUnavailable => "auth_unavailable",
            Reason::OriginDenied => "origin_denied",
            Reason::PathDenied => "path_denied",
            Reason::MethodDenied => "method_denied",
            Reason::IpDenied => "ip_denied",
            Reason::RateLimited => "rate_limited",
            Reason::ConnectionCap => "connection_cap",
        }
    }

    /// The code's reason, for a code read back (fixtures, config).
    pub fn parse(code: &str) -> Option<Reason> {
        Reason::ALL.into_iter().find(|r| r.as_str() == code)
    }

    /// Nothing was presented to the method: a refusal that says less than
    /// one about a credential that WAS presented.
    pub fn is_absence(self) -> bool {
        matches!(self, Reason::TokenMissing | Reason::CertificateMissing | Reason::NotInternal)
    }
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why one authentication method refused, with what is cheaply known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refusal {
    pub reason: Reason,
    /// For [`Reason::TokenExpired`]: how long ago `exp` passed, in seconds.
    pub expired_seconds_ago: Option<u64>,
}

impl Refusal {
    pub const fn new(reason: Reason) -> Self {
        Refusal { reason, expired_seconds_ago: None }
    }
}

/// Several methods refused: which refusal the line names. The later method's,
/// unless it only found nothing to check while an earlier one was handed a
/// credential and refused it — "expired" says more than "no certificate".
/// ⇄ TypeScript `preferRefusal`.
pub fn prefer(current: Option<Refusal>, next: Refusal) -> Refusal {
    match current {
        Some(current) if next.reason.is_absence() && !current.reason.is_absence() => current,
        _ => next,
    }
}

/// What the refused request was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A request routed through the pipeline.
    Http,
    /// An SSE connection.
    Sse,
    /// A WebSocket upgrade.
    Ws,
    /// An SSE client's `POST <prefix>/message/<id>`.
    Message,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Http => "http",
            Kind::Sse => "sse",
            Kind::Ws => "ws",
            Kind::Message => "message",
        }
    }
}

/// One refused request.
#[derive(Debug, Clone, Copy)]
pub struct Rejection<'a> {
    pub prefix: &'a str,
    pub status: u16,
    pub reason: Reason,
    pub kind: Kind,
    pub method: &'a str,
    /// The request target as received; the query is left out of the line.
    pub path: &'a str,
    /// The route's name, once one was resolved.
    pub route: Option<&'a str>,
    pub expired_seconds_ago: Option<u64>,
}

/// A value as it appears after `name=`: bare when it is printable ASCII with
/// no space or quote, else a JSON string.
fn field(value: &str) -> String {
    if !value.is_empty() && value.bytes().all(|b| (b'!'..=b'~').contains(&b) && b != b'"') {
        value.to_string()
    } else {
        Value::String(value.to_string()).to_string()
    }
}

/// The line, byte for byte as TypeScript's `rejectionLine`:
///
/// `<prefix>: rejected <status> reason=<code> kind=<kind> method=<m> path=<p>[ route=<r>][ expiredSecondsAgo=<n>]`
pub fn line(r: &Rejection<'_>) -> String {
    let path = r.path.split_once('?').map_or(r.path, |(p, _)| p);
    let mut out = format!(
        "{}: rejected {} reason={} kind={} method={} path={}",
        r.prefix,
        r.status,
        r.reason.as_str(),
        r.kind.as_str(),
        field(r.method),
        field(path),
    );
    if let Some(route) = r.route {
        out.push_str(" route=");
        out.push_str(&field(route));
    }
    if let Some(ago) = r.expired_seconds_ago {
        out.push_str(&format!(" expiredSecondsAgo={ago}"));
    }
    out
}

/// Print the line as a warning (`dp_warn!`): on by default, no configuration.
pub fn emit(r: &Rejection<'_>) {
    crate::log::emit(crate::log::Level::Warn, &line(r));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_code_parses_back() {
        for reason in Reason::ALL {
            assert_eq!(Reason::parse(reason.as_str()), Some(reason));
        }
        assert_eq!(Reason::parse("nope"), None);
    }

    #[test]
    fn a_presented_credential_outranks_an_absent_one() {
        let expired = Refusal::new(Reason::TokenExpired);
        let missing = Refusal::new(Reason::CertificateMissing);
        assert_eq!(prefer(Some(expired), missing), expired);
        assert_eq!(prefer(Some(missing), expired), expired);
        assert_eq!(prefer(None, missing), missing);
    }
}
