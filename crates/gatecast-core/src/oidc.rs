//! OIDC / JWT bearer verification — the decision, not the fetch.
//!
//! Pure: a token, a JWKS that somebody else fetched, a policy, and a clock
//! reading. No network, no ambient time. The JWKS cache lives in `gatecast-proxy`
//! because it is I/O; what makes a token ACCEPTABLE lives here, because that is
//! the part where being wrong is an authentication bypass rather than a bug.
//!
//! ## What is delegated and what is owned
//!
//! **Cryptography is delegated.** Signature verification and key import come
//! from `jsonwebtoken`, which is what the TypeScript side does with `jose`.
//! Hand-rolling RSA or ECDSA verification to save a crate would be the single
//! worst trade available.
//!
//! **Policy is owned**, and deliberately:
//!
//! - `jsonwebtoken` reads the wall clock internally, which would make every
//!   expiry test depend on the time it ran. `now_secs` is injected instead, so
//!   "this token expired one second ago" is a test rather than a race.
//! - The claim rules are exactly what differential testing and mutation testing
//!   can bite on. Delegating them would move them somewhere neither applies.
//!
//! ⚠ The cost of owning them is that a check left unimplemented is a check that
//! silently never runs — a token that never expires looks identical to a token
//! that has not expired. Every rule below has a test that fails without it.
//!
//! ## ⚠ The algorithm comes from the KEY, never from the token
//!
//! This is the classic JWT bypass. A verifier that takes `alg` from the token
//! header lets an attacker choose it: sign with `HS256` using the RSA public
//! key — which is public — as the HMAC secret, and a verifier that trusts the
//! header validates it happily. [`algorithms_for`] derives the permitted set
//! from the JWK, and a header naming anything else is refused before any
//! signature check happens.

use base64::Engine as _;
use jsonwebtoken::jwk::{AlgorithmParameters, Jwk, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey};

/// What the deployment requires of a token.
#[derive(Debug, Clone)]
pub struct OidcPolicy {
    /// Required `iss`. `None` means unchecked.
    ///
    /// ⚠ Unchecked means ANY issuer whose key is in this JWKS is accepted. That
    /// matches the TypeScript plugin, where `issuer` is likewise optional — see
    /// `assert_issuer_configured` for making it a startup error instead.
    pub issuer: Option<String>,
    /// Required `aud`. `None` means unchecked.
    pub audience: Option<String>,
    /// Claim carrying the principal id.
    pub user_claim: String,
    /// Clock skew allowance, in seconds, for `exp` and `nbf`.
    pub leeway_secs: u64,
}

impl Default for OidcPolicy {
    fn default() -> Self {
        OidcPolicy {
            issuer: None,
            audience: None,
            // Matches DEFAULT_USER_CLAIM in `auth/plugins/oidc.ts`.
            user_claim: "uid".to_string(),
            // 60s is the usual allowance for NTP drift between an identity
            // provider and a fleet. Zero would reject valid tokens on a host
            // whose clock is a second slow.
            leeway_secs: 60,
        }
    }
}

/// Why a token was refused.
///
/// Distinguished so an operator can tell a misconfiguration from an attack —
/// `UnknownKey` on every request means key rotation was missed, while
/// `BadSignature` means something is forging. ⚠ The distinction is for LOGS: the
/// response must not vary, or it becomes an oracle for tuning a forgery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejection {
    /// Not three base64url segments, or the segments are not JSON.
    Malformed,
    /// No key in the JWKS matches, or more than one does.
    UnknownKey,
    /// The header names an algorithm this key cannot perform.
    ///
    /// ⚠ This is the algorithm-confusion refusal.
    UnsupportedAlgorithm,
    /// A symmetric key in a JWKS — a shared secret that is no longer secret.
    /// See [`algorithms_for`].
    SymmetricKeyInJwks,
    BadSignature,
    Expired,
    NotYetValid,
    WrongIssuer,
    WrongAudience,
    /// Verified, but carrying no usable principal.
    NoUsableClaim,
    /// A `signed` token without numeric `exp` and `iat`.
    MissingTimeClaims,
    /// A `signed` token whose own lifetime (`exp − iat`) exceeds the policy's.
    LifetimeTooLong,
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Rejection::Malformed => "malformed token",
            Rejection::UnknownKey => "no unique key in the JWKS matches this token",
            Rejection::UnsupportedAlgorithm => "the header's algorithm is not this key's",
            Rejection::SymmetricKeyInJwks => "symmetric key in a JWKS",
            Rejection::BadSignature => "signature did not verify",
            Rejection::Expired => "token has expired",
            Rejection::NotYetValid => "token is not valid yet",
            Rejection::WrongIssuer => "unexpected issuer",
            Rejection::WrongAudience => "unexpected audience",
            Rejection::NoUsableClaim => "no usable principal claim",
            Rejection::MissingTimeClaims => "token has no numeric exp and iat",
            Rejection::LifetimeTooLong => "token lifetime exceeds the policy",
        };
        f.write_str(text)
    }
}

impl Rejection {
    /// The reason code a refusal is logged under (`docs/REJECTIONS.md`).
    /// ⇄ TypeScript `joseRefusal`.
    pub fn reason(&self) -> crate::rejection_log::Reason {
        use crate::rejection_log::Reason;
        match self {
            Rejection::Malformed => Reason::TokenMalformed,
            Rejection::UnknownKey => Reason::UnknownKey,
            Rejection::UnsupportedAlgorithm | Rejection::SymmetricKeyInJwks => Reason::AlgorithmNotAllowed,
            Rejection::BadSignature => Reason::BadSignature,
            Rejection::Expired => Reason::TokenExpired,
            Rejection::NotYetValid => Reason::TokenNotYetValid,
            Rejection::WrongIssuer => Reason::IssuerMismatch,
            Rejection::WrongAudience => Reason::AudienceMismatch,
            Rejection::NoUsableClaim | Rejection::MissingTimeClaims => Reason::ClaimMissing,
            Rejection::LifetimeTooLong => Reason::LifetimeTooLong,
        }
    }
}

/// How many seconds ago a token's `exp` passed, for the log line of a token
/// refused as [`Rejection::Expired`].
///
/// Reads the payload without verifying it, which is safe ONLY because both
/// verifiers return `Expired` after the signature has verified: the `exp` read
/// here is the one that was checked. The value is a duration, never a claim
/// value, and it is all that reaches the log.
pub fn seconds_since_exp(token: &str, now_secs: u64) -> Option<u64> {
    let (_, payload_b64, _) = split(token).ok()?;
    let claims = decode_json(payload_b64).ok()?;
    let exp = claims.get("exp").and_then(serde_json::Value::as_u64)?;
    Some(now_secs.saturating_sub(exp))
}

/// A verified caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub id: String,
    /// The verified claims, as JSON.
    pub claims: String,
    /// The credential that was verified — TypeScript's `Principal.token`, for a
    /// consumer that must call an API AS the user (the host application's legacy
    /// document lookup).
    pub token: Option<String>,
}

/// The `kid` a token CLAIMS, read without verifying anything.
///
/// ⚠ Reading an unverified header is safe here for exactly one reason: the
/// value is used only to SELECT a candidate key, and the signature check then
/// binds the token to that key. A forged `kid` selects a key the token was not
/// signed with, and the signature fails.
///
/// It must not be used for anything else — not a routing decision, not a log
/// field treated as trustworthy, not a cache key that outlives the request.
/// Every one of those would be trusting a string an attacker chose.
pub fn unverified_kid(token: &str) -> Option<String> {
    let (header_b64, _, _) = split(token).ok()?;
    let header = decode_json(header_b64).ok()?;
    header.get("kid").and_then(|v| v.as_str()).map(str::to_string)
}

/// Verify a token against a JWKS.
///
/// `now_secs` is Unix seconds, supplied by the caller. The ordering below is
/// deliberate: **nothing about the claims is read as truth before the signature
/// verifies.** Checking `iss` first would be checking an attacker's string.
pub fn verify(
    token: &str,
    jwks_json: &str,
    policy: &OidcPolicy,
    now_secs: u64,
) -> Result<Principal, Rejection> {
    let (header_b64, payload_b64, signature_b64) = split(token)?;
    let header: serde_json::Value = decode_json(header_b64)?;

    // ⚠ `alg: none` arrives here as a header naming an algorithm no key can
    // perform, and is refused below rather than being special-cased — the
    // key-derived allow-list has no "none" in it by construction.
    let header_alg = header.get("alg").and_then(|v| v.as_str()).ok_or(Rejection::Malformed)?;
    let kid = header.get("kid").and_then(|v| v.as_str());

    let jwk = select_key(jwks_json, kid, header_alg)?;
    let permitted = algorithms_for(&jwk)?;
    let algorithm = parse_algorithm(header_alg).ok_or(Rejection::UnsupportedAlgorithm)?;
    if !permitted.contains(&algorithm) {
        // ⚠ THE algorithm-confusion refusal: the header asked for something
        // this key does not do.
        return Err(Rejection::UnsupportedAlgorithm);
    }

    let key = DecodingKey::from_jwk(&jwk).map_err(|_| Rejection::UnknownKey)?;
    let message = format!("{header_b64}.{payload_b64}");
    match jsonwebtoken::crypto::verify(signature_b64, message.as_bytes(), &key, algorithm) {
        Ok(true) => {}
        _ => return Err(Rejection::BadSignature),
    }

    // ── Only now are the claims worth reading ─────────────────────────
    let claims: serde_json::Value = decode_json(payload_b64)?;

    // jose's order — issuer, audience, `nbf`, `exp` — so a token wrong in
    // two ways is refused for the same reason by both runtimes (the reason is
    // logged: `docs/REJECTIONS.md`). Every check still has to pass.
    if let Some(expected) = policy.issuer.as_deref() {
        if claims.get("iss").and_then(|v| v.as_str()) != Some(expected) {
            return Err(Rejection::WrongIssuer);
        }
    }
    if let Some(expected) = policy.audience.as_deref() {
        if !audience_contains(claims.get("aud"), expected) {
            return Err(Rejection::WrongAudience);
        }
    }
    if let Some(nbf) = claims.get("nbf").and_then(serde_json::Value::as_u64) {
        if now_secs.saturating_add(policy.leeway_secs) < nbf {
            return Err(Rejection::NotYetValid);
        }
    }
    if let Some(exp) = claims.get("exp").and_then(serde_json::Value::as_u64) {
        if now_secs.saturating_sub(policy.leeway_secs) >= exp {
            return Err(Rejection::Expired);
        }
    }

    let id = claims.get(&policy.user_claim).and_then(|v| v.as_str()).unwrap_or_default();
    if id.is_empty() {
        return Err(Rejection::NoUsableClaim);
    }

    Ok(Principal { id: id.to_string(), claims: claims.to_string(), token: Some(token.to_string()) })
}

// ── `signed`: short-lived tokens from the application, no user ───────────

/// The `signed` method's rules — TypeScript's `signed` plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedPolicy {
    /// Required `aud`: the gateway this token is for.
    pub audience: String,
    /// The longest lifetime (`exp − iat`) a token may declare.
    pub max_lifetime_secs: u64,
    pub leeway_secs: u64,
    /// The principal is this claim's value (a session handoff's `uid`),
    /// instead of `anonymous:<audience>`. A token without it, as a non-empty
    /// string, is refused — never made anonymous.
    pub user_claim: Option<String>,
}

/// Default `max_lifetime_secs`: five minutes, with the page refreshing.
pub const SIGNED_DEFAULT_LIFETIME_SECS: u64 = 300;

/// Verify a `signed` token: an EdDSA (Ed25519) JWT minted by the application
/// for a page with no signed-in user. It proves "came from our page", not who —
/// so the principal is `anonymous:<audience>`, never a user. Replay within the
/// token's lifetime is accepted by design (no shared state between instances).
///
/// ⚠ EdDSA only, against public keys only: the gateway can verify but never
/// mint, so a leaked gateway configuration cannot forge provenance. The rules
/// beyond the signature: `exp` and `iat` required, the declared lifetime
/// `exp − iat` at most `max_lifetime_secs`, not expired, not issued in the
/// future, `nbf` honoured, `aud` must name the policy's audience.
pub fn verify_signed(
    token: &str,
    jwks_json: &str,
    policy: &SignedPolicy,
    now_secs: u64,
) -> Result<Principal, Rejection> {
    let (header_b64, payload_b64, signature_b64) = split(token)?;
    let header: serde_json::Value = decode_json(header_b64)?;
    let header_alg = header.get("alg").and_then(|v| v.as_str()).ok_or(Rejection::Malformed)?;
    if header_alg != "EdDSA" {
        return Err(Rejection::UnsupportedAlgorithm);
    }
    let kid = header.get("kid").and_then(|v| v.as_str());
    let jwk = select_key(jwks_json, kid, header_alg)?;
    if !algorithms_for(&jwk)?.contains(&Algorithm::EdDSA) {
        return Err(Rejection::UnsupportedAlgorithm);
    }
    let key = DecodingKey::from_jwk(&jwk).map_err(|_| Rejection::UnknownKey)?;
    let message = format!("{header_b64}.{payload_b64}");
    match jsonwebtoken::crypto::verify(signature_b64, message.as_bytes(), &key, Algorithm::EdDSA) {
        Ok(true) => {}
        _ => return Err(Rejection::BadSignature),
    }

    let claims: serde_json::Value = decode_json(payload_b64)?;
    let exp = claims.get("exp").and_then(serde_json::Value::as_u64);
    let iat = claims.get("iat").and_then(serde_json::Value::as_u64);
    let (Some(exp), Some(iat)) = (exp, iat) else { return Err(Rejection::MissingTimeClaims) };
    if exp <= iat || exp - iat > policy.max_lifetime_secs {
        return Err(Rejection::LifetimeTooLong);
    }
    if now_secs.saturating_sub(policy.leeway_secs) >= exp {
        return Err(Rejection::Expired);
    }
    if now_secs.saturating_add(policy.leeway_secs) < iat {
        return Err(Rejection::NotYetValid);
    }
    if let Some(nbf) = claims.get("nbf").and_then(serde_json::Value::as_u64) {
        if now_secs.saturating_add(policy.leeway_secs) < nbf {
            return Err(Rejection::NotYetValid);
        }
    }
    if !audience_contains(claims.get("aud"), &policy.audience) {
        return Err(Rejection::WrongAudience);
    }

    let id = match &policy.user_claim {
        Some(claim) => match claims.get(claim).and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            Some(user) => user.to_string(),
            None => return Err(Rejection::NoUsableClaim),
        },
        None => format!("anonymous:{}", policy.audience),
    };
    // Every claim but the token's audience and times — a session token's
    // copied claims (`session.mint.claims`) reach the route this way — and a
    // `sub` only when it is a string. ⇄ TypeScript `verifySignedAny`.
    let mut principal_claims = serde_json::Map::new();
    if let Some(all) = claims.as_object() {
        for (name, value) in all {
            if !matches!(name.as_str(), "aud" | "exp" | "iat" | "nbf") && !(name == "sub" && !value.is_string()) {
                principal_claims.insert(name.clone(), value.clone());
            }
        }
    }
    principal_claims.insert("via".into(), serde_json::Value::String("signed".into()));
    Ok(Principal {
        id,
        claims: serde_json::Value::Object(principal_claims).to_string(),
        token: None,
    })
}

/// [`verify_signed`] against each key on its own, so a set of raw keys (no
/// `kid`, as a rotation list of public keys arrives) verifies a token whatever
/// `kid` it names. A key with a DIFFERENT `kid` is skipped; one without is
/// tried. The signature is still required. The first key that verifies the
/// signature decides; otherwise the last refusal. ⇄ TypeScript `verifySignedAny`.
pub fn verify_signed_any(token: &str, jwks_json: &str, policy: &SignedPolicy, now_secs: u64) -> Result<Principal, Rejection> {
    let kid = unverified_kid(token);
    let set: serde_json::Value = serde_json::from_str(jwks_json).map_err(|_| Rejection::UnknownKey)?;
    let keys = set.get("keys").and_then(|k| k.as_array()).ok_or(Rejection::UnknownKey)?;
    let mut last = Rejection::UnknownKey;
    for key in keys {
        let key_kid = key.get("kid").and_then(|k| k.as_str());
        if let (Some(wanted), Some(have)) = (kid.as_deref(), key_kid) {
            if wanted != have {
                continue;
            }
        }
        let mut attempt = key.clone();
        if let (Some(wanted), None, Some(object)) = (kid.as_deref(), key_kid, attempt.as_object_mut()) {
            object.insert("kid".into(), serde_json::Value::String(wanted.into()));
        }
        match verify_signed(token, &serde_json::json!({ "keys": [attempt] }).to_string(), policy, now_secs) {
            Err(miss @ (Rejection::BadSignature | Rejection::UnknownKey)) => last = miss,
            verdict => return verdict,
        }
    }
    Err(last)
}

/// `aud` is a string OR an array of strings (RFC 7519 §4.1.3).
///
/// ⚠ Handling only the string form would reject every token from a provider
/// that issues multi-audience tokens — and handling only the array form would
/// accept nothing. Both shapes mean the same thing.
fn audience_contains(aud: Option<&serde_json::Value>, expected: &str) -> bool {
    match aud {
        Some(serde_json::Value::String(single)) => single == expected,
        Some(serde_json::Value::Array(many)) => {
            many.iter().any(|v| v.as_str() == Some(expected))
        }
        _ => false,
    }
}

/// Split a compact JWS into its three segments.
fn split(token: &str) -> Result<(&str, &str, &str), Rejection> {
    let mut parts = token.split('.');
    let header = parts.next().ok_or(Rejection::Malformed)?;
    let payload = parts.next().ok_or(Rejection::Malformed)?;
    let signature = parts.next().ok_or(Rejection::Malformed)?;
    // ⚠ A fourth segment means this is JWE, not JWS — refused rather than
    // silently verified as though the extra part were not there.
    if parts.next().is_some() || header.is_empty() || payload.is_empty() {
        return Err(Rejection::Malformed);
    }
    Ok((header, payload, signature))
}

fn decode_json(segment: &str) -> Result<serde_json::Value, Rejection> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(segment)
        .map_err(|_| Rejection::Malformed)?;
    serde_json::from_slice(&bytes).map_err(|_| Rejection::Malformed)
}

/// Pick the one key this token could have been signed with.
///
/// ⚠ Exactly one. Zero is an unknown key; MORE than one is also refused, because
/// picking arbitrarily among ambiguous keys means the choice depends on JWKS
/// ordering — and a provider that publishes two keys with one `kid` has a
/// problem an authenticator should surface, not paper over.
fn select_key(jwks_json: &str, kid: Option<&str>, header_alg: &str) -> Result<Jwk, Rejection> {
    let set: JwkSet = serde_json::from_str(jwks_json).map_err(|_| Rejection::UnknownKey)?;

    let mut candidates: Vec<&Jwk> = set
        .keys
        .iter()
        .filter(|jwk| match (kid, jwk.common.key_id.as_deref()) {
            // A token naming a kid may only use that kid.
            (Some(wanted), Some(have)) => wanted == have,
            (Some(_), None) => false,
            // No kid in the token: every key stays a candidate for now.
            (None, _) => true,
        })
        .collect();

    // Narrow by what the key can actually do, so a JWKS holding one RSA and one
    // EC key still resolves for a token that named no kid.
    if candidates.len() > 1 {
        candidates.retain(|jwk| {
            algorithms_for(jwk)
                .map(|set| parse_algorithm(header_alg).is_some_and(|a| set.contains(&a)))
                .unwrap_or(false)
        });
    }

    match candidates.len() {
        1 => Ok(candidates[0].clone()),
        _ => Err(Rejection::UnknownKey),
    }
}

/// The algorithms a JWK may be used with.
///
/// ⚠ Derived from the KEY. If the JWK declares `alg`, that is the only one
/// permitted — a provider saying "this key is for RS256" is the strongest
/// statement available, and widening it would discard their intent.
///
/// ⚠ A symmetric (`oct`) key is REFUSED outright. A JWKS is a PUBLIC document,
/// so a symmetric key in one is a shared secret that is no longer secret:
/// anyone who can read it can mint tokens. Accepting it would make the endpoint
/// an open door that looks like authentication.
///
/// `jose` refuses these too (`ERR_JOSE_NOT_SUPPORTED`) — checked, because this
/// was first written up here as a deliberate DIVERGENCE and it is not one. Two
/// implementations arriving at the same refusal independently is a better
/// argument for it than either one alone.
pub fn algorithms_for(jwk: &Jwk) -> Result<Vec<Algorithm>, Rejection> {
    if let AlgorithmParameters::OctetKey(_) = jwk.algorithm {
        return Err(Rejection::SymmetricKeyInJwks);
    }

    if let Some(declared) = jwk.common.key_algorithm {
        let named = parse_algorithm(&declared.to_string()).ok_or(Rejection::UnsupportedAlgorithm)?;
        return Ok(vec![named]);
    }

    // No declared `alg`: the key type bounds what is possible.
    let algorithms: &[Algorithm] = match &jwk.algorithm {
        AlgorithmParameters::RSA(_) => &[
            Algorithm::RS256,
            Algorithm::RS384,
            Algorithm::RS512,
            Algorithm::PS256,
            Algorithm::PS384,
            Algorithm::PS512,
        ],
        AlgorithmParameters::EllipticCurve(ec) => match ec.curve {
            jsonwebtoken::jwk::EllipticCurve::P256 => &[Algorithm::ES256],
            jsonwebtoken::jwk::EllipticCurve::P384 => &[Algorithm::ES384],
            _ => return Err(Rejection::UnsupportedAlgorithm),
        },
        AlgorithmParameters::OctetKeyPair(_) => &[Algorithm::EdDSA],
        AlgorithmParameters::OctetKey(_) => unreachable!("refused above"),
    };
    Ok(algorithms.to_vec())
}

/// ⚠ No `none`, by construction. There is no `Algorithm::None` to map to, so a
/// token claiming `alg: none` cannot be matched to any key's permitted set.
fn parse_algorithm(name: &str) -> Option<Algorithm> {
    Some(match name {
        "HS256" => Algorithm::HS256,
        "HS384" => Algorithm::HS384,
        "HS512" => Algorithm::HS512,
        "RS256" => Algorithm::RS256,
        "RS384" => Algorithm::RS384,
        "RS512" => Algorithm::RS512,
        "PS256" => Algorithm::PS256,
        "PS384" => Algorithm::PS384,
        "PS512" => Algorithm::PS512,
        "ES256" => Algorithm::ES256,
        "ES384" => Algorithm::ES384,
        "EdDSA" => Algorithm::EdDSA,
        _ => return None,
    })
}

/// Startup guard: refuse to run with an issuer-less policy.
///
/// ⚠ Not called by [`verify`], on purpose. An unchecked issuer is a legitimate
/// configuration when the JWKS belongs to exactly one provider, and a dangerous
/// one when it does not — that is a DEPLOYMENT question, and answering it per
/// request would mean failing requests at runtime for a mistake made at boot.
pub fn assert_issuer_configured(policy: &OidcPolicy) -> Result<(), String> {
    if policy.issuer.is_none() {
        return Err("no issuer configured: any token signed by a key in this JWKS \
                    will be accepted, whoever issued it"
            .to_string());
    }
    Ok(())
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    /// ⚠ Minted by `jose` — the implementation the TypeScript pipeline uses —
    /// not by this crate. Fixtures produced by our own encoder would agree with
    /// our own decoder about anything we got wrong, which is precisely the class
    /// of error a JWT verifier must not have.
    const FIXTURES: &str = include_str!("../tests/fixtures/oidc.json");

    fn fixtures() -> serde_json::Value {
        serde_json::from_str(FIXTURES).expect("fixtures parse")
    }

    fn now() -> u64 {
        fixtures()["now"].as_u64().unwrap()
    }

    fn token(name: &str) -> String {
        fixtures()["tokens"][name]
            .as_str()
            .unwrap_or_else(|| panic!("no fixture token {name}"))
            .to_string()
    }

    /// A JWKS holding the RSA key, the EC key, or both.
    fn jwks(which: &[&str]) -> String {
        let f = fixtures();
        let keys: Vec<serde_json::Value> =
            which.iter().map(|k| f[*k].clone()).collect();
        serde_json::json!({ "keys": keys }).to_string()
    }

    fn rsa() -> String {
        jwks(&["rs256Jwk"])
    }

    fn check(name: &str) -> Result<Principal, Rejection> {
        verify(&token(name), &rsa(), &OidcPolicy::default(), now())
    }

    // ── it works at all ───────────────────────────────────────────────

    #[test]
    fn a_valid_token_verifies_and_yields_its_principal() {
        let principal = check("valid").expect("the happy path");
        assert_eq!(principal.id, "user-42");
        assert!(principal.claims.contains("user-42"));
    }

    #[test]
    fn an_EC_token_verifies_against_an_EC_key() {
        let principal = verify(
            &token("valid_es256"),
            &jwks(&["es256Jwk"]),
            &OidcPolicy::default(),
            now(),
        )
        .expect("ES256 is not a special case");
        assert_eq!(principal.id, "user-42");
    }

    #[test]
    fn the_right_key_is_chosen_from_a_JWKS_holding_SEVERAL() {
        // Rotation means two keys are live at once; picking the wrong one would
        // reject every token signed by the other.
        let both = jwks(&["rs256Jwk", "es256Jwk"]);
        assert!(verify(&token("valid"), &both, &OidcPolicy::default(), now()).is_ok());
        assert!(verify(&token("valid_es256"), &both, &OidcPolicy::default(), now()).is_ok());
    }

    // ── ⚠ forgery ─────────────────────────────────────────────────────

    #[test]
    fn ALGORITHM_CONFUSION_is_refused() {
        // ⚠ THE classic JWT bypass. The token is signed with HS256 using the
        // RSA public key — a PUBLIC document — as the HMAC secret. A verifier
        // that takes `alg` from the header verifies it happily and hands back
        // whatever principal the attacker wrote.
        assert_eq!(check("alg_confusion_hs256"), Err(Rejection::UnsupportedAlgorithm));
    }

    #[test]
    fn ALG_NONE_is_refused() {
        // An unsigned token asserting whatever it likes.
        assert_eq!(check("alg_none"), Err(Rejection::UnsupportedAlgorithm));
    }

    #[test]
    fn a_TAMPERED_payload_is_refused() {
        // A real token with `uid` rewritten to "escalated": the signature no
        // longer covers the payload.
        assert_eq!(check("tampered_payload"), Err(Rejection::BadSignature));
    }

    #[test]
    fn a_token_signed_with_a_PUBLISHED_SECRET_is_refused() {
        // A JWKS is a PUBLIC document, so a symmetric key in one is a shared
        // secret that is no longer secret: anyone who can FETCH the JWKS can
        // mint tokens with it. (`jose` refuses these as well — verified, after
        // this was first written up as a divergence.) This fixture is
        // exactly that attack — an HS256 token signed with the key the JWKS
        // publishes, naming that key's `kid`, so selection succeeds and only the
        // symmetric refusal stands between it and an accepted principal.
        //
        // ⚠ The first version of this test asserted
        // `SymmetricKeyInJwks | UnknownKey` against a token whose kid did NOT
        // match, and mutation testing showed it passed with the refusal deleted:
        // selection failed first, so the refusal was never reached. The `|` was
        // hedging about which error would come out, and the hedge cost the test
        // all of its power.
        let f = fixtures();
        let jwks = serde_json::json!({ "keys": [f["octJwk"].clone()] }).to_string();
        assert_eq!(
            verify(&token("signed_with_published_secret"), &jwks, &OidcPolicy::default(), now()),
            Err(Rejection::SymmetricKeyInJwks),
            "a published secret must never authenticate anybody"
        );
    }

    #[test]
    fn a_symmetric_key_ALONGSIDE_real_ones_does_not_poison_the_set() {
        // The realistic shape: a JWKS that is mostly fine with one bad entry.
        // Legitimate tokens keep working; the oct key stays unusable.
        let f = fixtures();
        let mixed =
            serde_json::json!({ "keys": [f["rs256Jwk"].clone(), f["octJwk"].clone()] }).to_string();
        assert!(verify(&token("valid"), &mixed, &OidcPolicy::default(), now()).is_ok());
        assert_eq!(
            verify(&token("signed_with_published_secret"), &mixed, &OidcPolicy::default(), now()),
            Err(Rejection::SymmetricKeyInJwks)
        );
    }

    #[test]
    fn a_token_naming_a_KID_may_not_fall_back_to_a_key_that_has_NONE() {
        // ⚠ Found by mutation: nothing covered a JWKS entry without a `kid`,
        // because every fixture key has one. With the fallback, this token —
        // which names `no-such-key` but IS signed by the key below — would be
        // ACCEPTED, turning "must be signed by key X" into "may be signed by
        // anything in the set". During rotation, or in a JWKS carrying more than
        // one issuer's keys, that is the whole point of `kid`.
        let f = fixtures();
        let mut anonymous = f["rs256Jwk"].clone();
        anonymous.as_object_mut().unwrap().remove("kid");
        let jwks = serde_json::json!({ "keys": [anonymous] }).to_string();
        assert_eq!(
            verify(&token("unknown_kid"), &jwks, &OidcPolicy::default(), now()),
            Err(Rejection::UnknownKey)
        );
    }

    #[test]
    fn a_token_naming_NO_kid_still_matches_a_key_that_has_none() {
        // The legitimate side of the same rule — a JWKS with one anonymous key
        // is ordinary, and must keep working.
        let f = fixtures();
        let mut anonymous = f["rs256Jwk"].clone();
        anonymous.as_object_mut().unwrap().remove("kid");
        let jwks = serde_json::json!({ "keys": [anonymous] }).to_string();

        let valid = token("valid");
        let (_, rest) = valid.split_once('.').unwrap();
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"alg":"RS256"}"#);
        // Same signature, header rewritten to drop the kid — so this must FAIL
        // on the signature, proving selection got far enough to check it.
        let kidless = format!("{header}.{rest}");
        assert_eq!(
            verify(&kidless, &jwks, &OidcPolicy::default(), now()),
            Err(Rejection::BadSignature),
            "the key was selected; the rewritten header is what the signature no longer covers"
        );
    }

    #[test]
    fn an_UNKNOWN_kid_is_refused() {
        assert_eq!(check("unknown_kid"), Err(Rejection::UnknownKey));
    }

    #[test]
    fn an_AMBIGUOUS_kid_is_refused_rather_than_guessed() {
        // ⚠ Two keys, one kid. Picking either makes the outcome depend on JWKS
        // ordering, and a provider publishing this has a problem an
        // authenticator should surface rather than paper over.
        let f = fixtures();
        let mut duplicate = f["rs256Jwk"].clone();
        duplicate["n"] = serde_json::json!("dGFtcGVyZWQ");
        let ambiguous =
            serde_json::json!({ "keys": [f["rs256Jwk"].clone(), duplicate] }).to_string();
        assert_eq!(
            verify(&token("valid"), &ambiguous, &OidcPolicy::default(), now()),
            Err(Rejection::UnknownKey)
        );
    }

    // ── time ──────────────────────────────────────────────────────────

    #[test]
    fn an_EXPIRED_token_is_refused() {
        assert_eq!(check("expired"), Err(Rejection::Expired));
    }

    #[test]
    fn a_token_that_is_NOT_YET_VALID_is_refused() {
        assert_eq!(check("not_yet_valid"), Err(Rejection::NotYetValid));
    }

    #[test]
    fn expiry_is_judged_against_the_SUPPLIED_clock() {
        // The reason `now` is a parameter: this is a test rather than a race.
        let policy = OidcPolicy { leeway_secs: 0, ..OidcPolicy::default() };
        assert!(verify(&token("valid"), &rsa(), &policy, now()).is_ok());
        assert_eq!(
            verify(&token("valid"), &rsa(), &policy, now() + 7200),
            Err(Rejection::Expired),
            "the same token, later"
        );
    }

    #[test]
    fn LEEWAY_absorbs_clock_skew_in_both_directions() {
        // A host whose clock is a second fast must not reject a token an
        // identity provider considers live.
        let generous = OidcPolicy { leeway_secs: 7200, ..OidcPolicy::default() };
        assert!(verify(&token("expired"), &rsa(), &generous, now()).is_ok());
        assert!(verify(&token("not_yet_valid"), &rsa(), &generous, now()).is_ok());

        let strict = OidcPolicy { leeway_secs: 0, ..OidcPolicy::default() };
        assert_eq!(verify(&token("expired"), &rsa(), &strict, now()), Err(Rejection::Expired));
    }

    #[test]
    fn a_token_with_NO_EXPIRY_never_expires() {
        // ⚠ Recorded rather than fixed: `jose` does not require `exp` either, so
        // refusing here would reject tokens the TypeScript pipeline accepts. It
        // means a provider that omits `exp` issues eternal credentials — an
        // issuer-side problem this notes rather than silently diverging over.
        assert!(verify(&token("no_exp"), &rsa(), &OidcPolicy::default(), now()).is_ok());
        assert!(verify(&token("no_exp"), &rsa(), &OidcPolicy::default(), now() + 86_400_000).is_ok());
    }

    // ── issuer and audience ───────────────────────────────────────────

    #[test]
    fn a_WRONG_ISSUER_is_refused_when_one_is_required() {
        let policy = OidcPolicy {
            issuer: Some("https://okta.example.com".into()),
            ..OidcPolicy::default()
        };
        assert!(verify(&token("issued_by_okta"), &rsa(), &policy, now()).is_ok());
        assert_eq!(
            verify(&token("valid"), &rsa(), &policy, now()),
            Err(Rejection::WrongIssuer),
            "a token with no `iss` does not satisfy a required issuer"
        );
    }

    #[test]
    fn an_UNSET_issuer_checks_nothing() {
        // ⚠ The documented hazard: any token signed by a key in this JWKS is
        // accepted, whoever issued it. Matches the TypeScript plugin, and is
        // why `assert_issuer_configured` exists as a startup guard.
        assert!(check("issued_by_okta").is_ok());
        assert!(assert_issuer_configured(&OidcPolicy::default()).is_err());
        assert!(assert_issuer_configured(&OidcPolicy {
            issuer: Some("https://okta.example.com".into()),
            ..OidcPolicy::default()
        })
        .is_ok());
    }

    #[test]
    fn AUDIENCE_matches_both_the_string_and_the_ARRAY_form() {
        // ⚠ RFC 7519 §4.1.3 allows either. Handling only one shape rejects
        // every token from a provider that uses the other.
        let policy = OidcPolicy { audience: Some("app".into()), ..OidcPolicy::default() };
        assert!(verify(&token("audience_string"), &rsa(), &policy, now()).is_ok());
        assert!(verify(&token("audience_array"), &rsa(), &policy, now()).is_ok());
        assert_eq!(
            verify(&token("valid"), &rsa(), &policy, now()),
            Err(Rejection::WrongAudience),
            "no `aud` does not satisfy a required audience"
        );
    }

    #[test]
    fn a_WRONG_audience_is_refused() {
        let policy = OidcPolicy { audience: Some("someone-else".into()), ..OidcPolicy::default() };
        assert_eq!(
            verify(&token("audience_string"), &rsa(), &policy, now()),
            Err(Rejection::WrongAudience)
        );
    }

    // ── the principal ─────────────────────────────────────────────────

    #[test]
    fn a_verified_token_with_NO_usable_claim_is_refused() {
        // Verified is not the same as usable: without a principal there is
        // nothing to attribute the request to.
        assert_eq!(check("no_uid"), Err(Rejection::NoUsableClaim));
        assert_eq!(check("empty_uid"), Err(Rejection::NoUsableClaim));
    }

    #[test]
    fn the_principal_claim_is_CONFIGURABLE() {
        let policy = OidcPolicy { user_claim: "sub".into(), ..OidcPolicy::default() };
        assert_eq!(verify(&token("no_uid"), &rsa(), &policy, now()).unwrap().id, "x");
    }

    #[test]
    fn the_DEFAULT_user_claim_matches_the_TypeScript_default() {
        // Asserting the default itself — a default no test reads is untested.
        assert_eq!(OidcPolicy::default().user_claim, "uid");
        assert!(OidcPolicy::default().issuer.is_none());
        assert!(OidcPolicy::default().audience.is_none());
    }

    // ── shape ─────────────────────────────────────────────────────────

    #[test]
    fn the_unverified_kid_is_readable_and_clearly_UNTRUSTED() {
        // Used only to select a candidate key; the signature then binds the
        // token to that key, so a forged kid selects a key it was not signed
        // with and fails.
        assert_eq!(
            unverified_kid(&token("valid")).as_deref(),
            fixtures()["rs256Jwk"]["kid"].as_str()
        );
        assert_eq!(unverified_kid(&token("unknown_kid")).as_deref(), Some("no-such-key"));
        // A token with no kid, and garbage, yield None rather than panicking.
        assert_eq!(unverified_kid("not.a.jwt"), None);
        assert_eq!(unverified_kid(""), None);
    }

    #[test]
    fn a_FORGED_kid_selects_a_key_the_token_was_not_signed_with_and_FAILS() {
        // ⚠ The property that makes reading an unverified header safe. The
        // token below is genuinely signed by the RSA key but claims the EC
        // key's kid; selection honours the claim, and the signature check then
        // refuses it.
        let f = fixtures();
        let valid = token("valid");
        let (_, rest) = valid.split_once('.').unwrap();
        let ec_kid = f["es256Jwk"]["kid"].as_str().unwrap();
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!(r#"{{"alg":"RS256","kid":"{ec_kid}"}}"#).as_bytes());
        let forged = format!("{header}.{rest}");

        // Against a JWKS holding BOTH keys, so the claimed kid resolves.
        let both = jwks(&["rs256Jwk", "es256Jwk"]);
        assert_eq!(unverified_kid(&forged).as_deref(), Some(ec_kid));
        assert!(matches!(
            verify(&forged, &both, &OidcPolicy::default(), now()),
            Err(Rejection::UnsupportedAlgorithm | Rejection::BadSignature)
        ));
    }

    #[test]
    fn a_malformed_token_is_refused_without_panicking() {
        for name in ["garbage", "two_segments", "four_segments"] {
            assert!(
                matches!(check(name), Err(Rejection::Malformed | Rejection::UnknownKey)),
                "{name} produced {:?}",
                check(name)
            );
        }
        for raw in ["", ".", "..", "a.b", "a.b.c.d", "....", "\u{0}.\u{0}.\u{0}"] {
            let result = verify(raw, &rsa(), &OidcPolicy::default(), now());
            assert!(result.is_err(), "{raw:?} was accepted");
        }
    }

    #[test]
    fn claims_are_never_read_as_truth_BEFORE_the_signature_verifies() {
        // ⚠ Ordering, as a property: a tampered token carries `uid=escalated`
        // and a valid-looking `exp`, and must be refused for its SIGNATURE —
        // not for anything its claims say, which would mean they had been
        // trusted enough to judge.
        assert_eq!(check("tampered_payload"), Err(Rejection::BadSignature));

        // Even with a policy every claim in it would fail, the answer is still
        // the signature.
        let policy = OidcPolicy {
            issuer: Some("nobody".into()),
            audience: Some("nobody".into()),
            ..OidcPolicy::default()
        };
        assert_eq!(
            verify(&token("tampered_payload"), &rsa(), &policy, now()),
            Err(Rejection::BadSignature)
        );
    }

    // ── signed ───────────────────────────────────────────────────────────
    const SIGNED: &str = include_str!("../tests/fixtures/signed.json");

    fn signed_verdict(name: &str) -> Result<Principal, Rejection> {
        let f: serde_json::Value = serde_json::from_str(SIGNED).unwrap();
        let policy = SignedPolicy {
            audience: f["policy"]["audience"].as_str().unwrap().into(),
            max_lifetime_secs: f["policy"]["maxLifetimeSec"].as_u64().unwrap(),
            leeway_secs: f["policy"]["leewaySec"].as_u64().unwrap(),
            user_claim: None,
        };
        verify_signed(f["tokens"][name].as_str().unwrap(), &f["jwks"].to_string(), &policy, f["now"].as_u64().unwrap())
    }

    #[test]
    fn SIGNED_valid_tokens_are_anonymous_never_a_user() {
        for name in ["valid", "aud_array", "no_sub", "lifetime_exactly_max"] {
            let p = signed_verdict(name).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(p.id, "anonymous:gateway", "{name}");
            assert!(p.token.is_none());
            assert!(p.claims.contains("\"via\":\"signed\""), "{name}");
        }
        assert!(signed_verdict("valid").unwrap().claims.contains("page:/pricing"));
    }

    #[test]
    fn SIGNED_every_other_fixture_is_refused_for_ITS_reason() {
        let cases = [
            ("expired", Rejection::Expired),
            ("lifetime_too_long", Rejection::LifetimeTooLong),
            ("lifetime_one_over", Rejection::LifetimeTooLong),
            ("exp_before_iat", Rejection::LifetimeTooLong),
            ("missing_iat", Rejection::MissingTimeClaims),
            ("missing_exp", Rejection::MissingTimeClaims),
            ("future_iat", Rejection::NotYetValid),
            ("nbf_future", Rejection::NotYetValid),
            ("wrong_aud", Rejection::WrongAudience),
            ("no_aud", Rejection::WrongAudience),
            ("signed_by_stranger", Rejection::BadSignature),
            ("unknown_kid", Rejection::UnknownKey),
            ("es256", Rejection::UnsupportedAlgorithm),
            ("hs256_confusion", Rejection::UnsupportedAlgorithm),
            ("alg_none", Rejection::UnsupportedAlgorithm),
            ("tampered_payload", Rejection::BadSignature),
            ("garbage", Rejection::Malformed),
            ("two_segments", Rejection::Malformed),
            ("four_segments", Rejection::Malformed),
        ];
        for (name, expected) in cases {
            assert_eq!(signed_verdict(name).err(), Some(expected.clone()), "{name}");
        }
    }
}
